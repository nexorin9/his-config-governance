"""APScheduler 调度器封装 —— 周期触发监督器。

## 设计要点

- **APScheduler 3.x AsyncIOScheduler**:支持 asyncio 事件循环;周期到即调
  `ConfigChangeAuditor.scan_targets()`。
- **手动驱动**:测试场景不需要真正起调度器;提供 `run_once()` 手动跑一轮,
  便于断言。
- **shutdown 幂等**:多次 `stop()` 不报错;`start()` 后必须 `stop()` 才能再
  `start()`(与 APScheduler 行为对齐)。
- **事件总线接入**:调度器不直接耦合 EventBus;监督器已订阅;此处只跑周期
  扫描。

## 使用

```python
auditor = ConfigChangeAuditor(registry, pipeline)
scheduler = GovernanceScheduler(auditor, interval_seconds=60)
scheduler.start()  # 起后台调度
# ...
scheduler.stop()
```

## 测试

tests/test_supervisor.py 用 `run_once()` 验证调度器跑一轮后 ScanReport
正确;不起后台线程。
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

from his_config_governance.supervisor.auditor import (
    ConfigChangeAuditor,
    ScanReport,
)

_LOGGER = logging.getLogger(__name__)

if TYPE_CHECKING:  # pragma: no cover
    from apscheduler.schedulers.asyncio import AsyncIOScheduler


@dataclass(frozen=True)
class SchedulerHandle:
    """调度器句柄 —— 用于 stop() 时的身份验证(防御性)。"""

    name: str
    interval_seconds: int


class GovernanceScheduler:
    """HIS 配置治理调度器 —— 周期调 `ConfigChangeAuditor.scan_targets()`。

    ## 周期行为

    - 每 `interval_seconds` 秒调一次 `auditor.scan_targets()`。
    - 扫描报告作为 `run_once()` 返回值;调度器本身不消费结果(上层 / API
      自行获取)。

    ## 线程安全

    - `start()` 后台线程启动;`stop()` 等待后台线程退出。
    - 多次 `start()` 不允许 —— 抛 ConfigChangeException(INTERNAL_ERROR)。
    - `run_once()` 线程安全,可与后台周期并行调用(无副作用)。

    ## 测试便利

    - 不依赖真正的事件循环;`run_once()` 同步跑一轮。
    """

    def __init__(
        self,
        auditor: ConfigChangeAuditor,
        *,
        interval_seconds: int = 60,
        name: str = "governance-scheduler",
        use_apscheduler: bool = False,
    ) -> None:
        if not isinstance(auditor, ConfigChangeAuditor):
            raise TypeError(
                f"auditor must be ConfigChangeAuditor, got {type(auditor).__name__}"
            )
        if interval_seconds < 1:
            raise ValueError(
                f"interval_seconds must be >= 1, got {interval_seconds}"
            )
        if not name or not name.strip():
            raise ValueError("name must be non-empty")

        self._auditor = auditor
        self._interval_seconds = int(interval_seconds)
        self._name = name
        self._use_apscheduler = use_apscheduler
        self._lock = threading.RLock()
        self._started = False
        self._scheduler: Optional["AsyncIOScheduler"] = None
        self._bg_thread: Optional[threading.Thread] = None
        self._bg_stop_event = threading.Event()

    # ---- 公开属性 ----

    @property
    def interval_seconds(self) -> int:
        return self._interval_seconds

    @property
    def is_started(self) -> bool:
        with self._lock:
            return self._started

    @property
    def name(self) -> str:
        return self._name

    # ---- 周期入口 ----

    def run_once(self) -> ScanReport:
        """手动跑一轮 `auditor.scan_targets()`;不依赖调度器线程。

        Returns:
            ScanReport: 本次扫描结果。
        """
        return self._auditor.scan_targets()

    # ---- 启停 ----

    def start(self) -> None:
        """启动调度器(APScheduler 或后台线程)。"""
        with self._lock:
            if self._started:
                raise RuntimeError(
                    f"scheduler '{self._name}' already started"
                )
            if self._use_apscheduler:
                self._start_apscheduler()
            else:
                self._start_bg_thread()
            self._started = True
            _LOGGER.info(
                "scheduler '%s' started (interval=%ds)",
                self._name,
                self._interval_seconds,
            )

    def stop(self) -> None:
        """停止调度器;幂等。"""
        with self._lock:
            if not self._started:
                return
            if self._use_apscheduler:
                self._stop_apscheduler()
            else:
                self._stop_bg_thread()
            self._started = False
            _LOGGER.info("scheduler '%s' stopped", self._name)

    # ---- 内部 ----

    def _start_bg_thread(self) -> None:
        """后台线程模式 —— 周期 sleep + 跑 scan_targets;便于无 APScheduler 依赖。"""
        self._bg_stop_event.clear()

        def _loop() -> None:
            while not self._bg_stop_event.is_set():
                try:
                    self._auditor.scan_targets()
                except Exception as exc:  # pragma: no cover - 周期容错
                    _LOGGER.warning(
                        "scheduler '%s' cycle failed: %s", self._name, exc
                    )
                # 等一个周期或被 stop 唤醒
                self._bg_stop_event.wait(timeout=self._interval_seconds)

        self._bg_thread = threading.Thread(
            target=_loop, name=f"{self._name}-bg", daemon=True
        )
        self._bg_thread.start()

    def _stop_bg_thread(self) -> None:
        if self._bg_stop_event is not None:
            self._bg_stop_event.set()
        if self._bg_thread is not None:
            self._bg_thread.join(timeout=max(1, self._interval_seconds))
            self._bg_thread = None

    def _start_apscheduler(self) -> None:
        """APScheduler AsyncIOScheduler 模式 —— 真实周期调度。"""
        try:
            from apscheduler.schedulers.asyncio import AsyncIOScheduler
        except ImportError as exc:  # pragma: no cover - 依赖已锁定,几乎不会触发
            raise RuntimeError(
                "APScheduler not installed; pip install APScheduler==3.10.4"
            ) from exc

        sched = AsyncIOScheduler()
        sched.add_job(
            self._auditor.scan_targets,
            "interval",
            seconds=self._interval_seconds,
            id=self._name,
            replace_existing=True,
        )
        sched.start()
        self._scheduler = sched

    def _stop_apscheduler(self) -> None:
        if self._scheduler is not None:
            try:
                self._scheduler.shutdown(wait=False)
            except Exception:  # pragma: no cover
                pass
            self._scheduler = None


__all__ = [
    "GovernanceScheduler",
    "SchedulerHandle",
]