"""Prometheus 指标门面 —— Counter / Gauge + 文本格式渲染。

## 指标名（与 `plan.md` 「核心差异化深度」+ Task 28 对齐）

| 指标名 | 类型 | 用途 |
|--------|------|------|
| `his_cg_pipeline_runs_total` | Counter | 五段管线累计运行次数（含 FFDC / 失败 / 成功） |
| `his_cg_audit_entries_total` | Counter | 审计条目累计写入次数（write_audit 成功数） |
| `his_cg_in_flight_changes` | Gauge | 监督器中 PROCESSING 状态的 CatalogTarget 数 |
| `his_cg_events_deduplicated_total` | Counter | 事件总线按 event_id 去重累计次数 |

## 与既有模块的接入

- `audit/audit_log.py::write_audit` —— 成功 append 后 `inc_audit_entries()`
- `supervisor/auditor.py::enqueue_pipeline` —— 五段跑完后 `inc_pipeline_runs()`
- `supervisor/auditor.py::handle_event` —— `EVENT_BUS_DUPLICATE` 时
  `inc_events_deduplicated()`
- `api/app.py::/readyz` —— `set_in_flight_changes()` 报告 PROCESSING 数

## 渲染（Prometheus 文本格式）

```
# HELP his_cg_pipeline_runs_total 五段管线累计运行次数
# TYPE his_cg_pipeline_runs_total counter
his_cg_pipeline_runs_total 42
...
```

线程安全：所有 Counter / Gauge 操作经 `threading.Lock` 串行化；
读写都加锁,体量小（医院内单实例每秒 < 千次）不会成为瓶颈。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Dict, Iterable, Optional


@dataclass
class Counter:
    """单调递增计数器 —— `inc()` / `value()` 线程安全。

    单一 Counter 只挂一个 metric_name;`HELP` 文案是渲染 # HELP 行的来源。
    """

    name: str
    help_text: str
    value: int = 0
    _lock: threading.Lock = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self._lock is None:
            self._lock = threading.Lock()

    def inc(self, delta: int = 1) -> int:
        """累加;返回新值。delta 必须 >= 0。"""
        if delta < 0:
            raise ValueError(f"Counter.inc delta must be >= 0, got {delta}")
        with self._lock:
            self.value += delta
            return self.value

    def get(self) -> int:
        with self._lock:
            return self.value

    def reset(self) -> None:
        with self._lock:
            self.value = 0


@dataclass
class Gauge:
    """可增可减仪表 —— `set()` / `inc()` / `dec()` 线程安全。"""

    name: str
    help_text: str
    value: float = 0.0
    _lock: threading.Lock = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self._lock is None:
            self._lock = threading.Lock()

    def set(self, v: float) -> None:
        with self._lock:
            self.value = float(v)

    def inc(self, delta: float = 1.0) -> float:
        with self._lock:
            self.value += float(delta)
            return self.value

    def dec(self, delta: float = 1.0) -> float:
        return self.inc(-delta)

    def get(self) -> float:
        with self._lock:
            return self.value

    def reset(self) -> None:
        with self._lock:
            self.value = 0.0


# --- 指标名常量(避免字面量散落多处) -----------------------------------------

METRIC_PIPELINE_RUNS = "his_cg_pipeline_runs_total"
METRIC_AUDIT_ENTRIES = "his_cg_audit_entries_total"
METRIC_IN_FLIGHT_CHANGES = "his_cg_in_flight_changes"
METRIC_EVENTS_DEDUPLICATED = "his_cg_events_deduplicated_total"


# --- 注册中心 --------------------------------------------------------------


class MetricsRegistry:
    """指标注册中心 —— 持有全部 Counter / Gauge + 渲染 Prometheus 文本。

    线程安全:所有读写经 `_lock` 串行化;`render_prometheus()` 也加锁
    保证输出一致性(否则计数器值可能在渲染中途变化,产生撕裂输出)。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: Dict[str, Counter] = {}
        self._gauges: Dict[str, Gauge] = {}
        # 默认四个指标初始化(顺序固定 → 渲染输出稳定)
        for name, help_text in _DEFAULT_METRIC_SPECS:
            if name == METRIC_IN_FLIGHT_CHANGES:
                self._gauges[name] = Gauge(name=name, help_text=help_text, value=0.0)
            else:
                self._counters[name] = Counter(name=name, help_text=help_text, value=0)

    # ---- 注册 API ----------------------------------------------------------

    def counter(self, name: str, help_text: str = "") -> Counter:
        """取或建一个 Counter。重复 name → 返回已有实例(避免双写)。"""
        with self._lock:
            if name not in self._counters:
                self._counters[name] = Counter(name=name, help_text=help_text, value=0)
            return self._counters[name]

    def gauge(self, name: str, help_text: str = "") -> Gauge:
        with self._lock:
            if name not in self._gauges:
                self._gauges[name] = Gauge(name=name, help_text=help_text, value=0.0)
            return self._gauges[name]

    def list_metric_names(self) -> list[str]:
        with self._lock:
            return list(self._counters.keys()) + list(self._gauges.keys())

    def get(self, name: str) -> Optional[object]:
        """取 Counter / Gauge 实例;找不到 → None。"""
        with self._lock:
            if name in self._counters:
                return self._counters[name]
            if name in self._gauges:
                return self._gauges[name]
            return None

    def reset_all(self) -> None:
        """把全部指标清零 —— 主要给测试用;生产不调。"""
        with self._lock:
            for c in self._counters.values():
                c.reset()
            for g in self._gauges.values():
                g.reset()

    # ---- 渲染 --------------------------------------------------------------

    def render(self) -> str:
        """渲染 Prometheus 文本格式(单一锁,无撕裂输出)。"""
        with self._lock:
            lines: list[str] = []
            for c in self._counters.values():
                lines.append(f"# HELP {c.name} {c.help_text}")
                lines.append(f"# TYPE {c.name} counter")
                lines.append(f"{c.name} {c.get()}")
            for g in self._gauges.values():
                lines.append(f"# HELP {g.name} {g.help_text}")
                lines.append(f"# TYPE {g.name} gauge")
                lines.append(f"{g.name} {g.get()}")
            return "\n".join(lines) + "\n"


_DEFAULT_METRIC_SPECS: Iterable[tuple] = (
    (
        METRIC_PIPELINE_RUNS,
        "五段治理管线累计运行次数（含 FFDC / 失败 / 成功）",
    ),
    (
        METRIC_AUDIT_ENTRIES,
        "审计条目累计写入次数（write_audit 成功数）",
    ),
    (
        METRIC_IN_FLIGHT_CHANGES,
        "监督器中 PROCESSING 状态的 CatalogTarget 数",
    ),
    (
        METRIC_EVENTS_DEDUPLICATED,
        "事件总线按 event_id 去重累计次数",
    ),
)


# --- 全局默认单例 -----------------------------------------------------------

_default_registry: Optional[MetricsRegistry] = None
_default_lock = threading.Lock()


def get_default_registry() -> MetricsRegistry:
    """返回默认指标注册中心 —— 进程内单例。"""
    global _default_registry
    with _default_lock:
        if _default_registry is None:
            _default_registry = MetricsRegistry()
        return _default_registry


def reset_default_registry() -> None:
    """重置默认注册中心(清零 + 重新构造)—— 主要给测试用。"""
    global _default_registry
    with _default_lock:
        _default_registry = None


# --- 便捷累加 API(供业务层调用) --------------------------------------------


def inc_pipeline_runs(delta: int = 1) -> int:
    return get_default_registry().counter(METRIC_PIPELINE_RUNS).inc(delta)


def inc_audit_entries(delta: int = 1) -> int:
    return get_default_registry().counter(METRIC_AUDIT_ENTRIES).inc(delta)


def inc_events_deduplicated(delta: int = 1) -> int:
    return get_default_registry().counter(METRIC_EVENTS_DEDUPLICATED).inc(delta)


def set_in_flight_changes(value: float) -> None:
    get_default_registry().gauge(METRIC_IN_FLIGHT_CHANGES).set(value)


def render_prometheus() -> str:
    return get_default_registry().render()


# 暴露 `DEFAULT_METRICS` 列表(只读,顺序固定)供文档/测试用
DEFAULT_METRICS: tuple = (
    METRIC_PIPELINE_RUNS,
    METRIC_AUDIT_ENTRIES,
    METRIC_IN_FLIGHT_CHANGES,
    METRIC_EVENTS_DEDUPLICATED,
)


__all__ = [
    "Counter",
    "Gauge",
    "MetricsRegistry",
    "DEFAULT_METRICS",
    "METRIC_PIPELINE_RUNS",
    "METRIC_AUDIT_ENTRIES",
    "METRIC_IN_FLIGHT_CHANGES",
    "METRIC_EVENTS_DEDUPLICATED",
    "get_default_registry",
    "reset_default_registry",
    "inc_pipeline_runs",
    "inc_audit_entries",
    "inc_events_deduplicated",
    "set_in_flight_changes",
    "render_prometheus",
]
