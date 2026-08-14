"""HIS 配置治理管线 —— `ConfigChangePipeline` 抽象 + 顺序编排。

## 源产品对照（spec.md → ## 开源对照 → 顺序治理管线）

源仓库 `SurveyActionPipelineConnector` + `SequentialSurveyPipeline` 把多个
`SurveyActionServiceConnector` 串成顺序管线:

    for (SurveyActionServiceConnector s : embeddedSurveyActionServices) {
        s.setSurveyContext(super.surveyContext);
        s.start();
        s.disconnect();
    }

接口形状（每个 stage 独立 start / disconnect、抛 `ConnectorCheckedException`
即停）与本系统等价（每个 stage 独立 `start()` / `execute()` / `disconnect()`，
抛 `ConfigChangeException` 即停；FFDC 五字段捕获）。

## 设计要点

- **抽象类 `ConfigChangePipeline`**:与源仓库 `SurveyActionPipelineConnector`
  对齐;子类必须实现 `_run_sequential()`。
- **`run(item)`** 主路径:配置 state 推进 + 五阶段顺序执行 + 异常捕获。
- **AWAITING_CONFIRM 前一律不触发 apply**:`ApplyStage.execute()` 由
  `ConfirmStage.execute()` 在确认通过后主动触发;若 `state` 不在
  `AWAITING_CONFIRM` 则抛 `ErrorCode.CONFIRM_NOT_PENDING`。
- **FFDC 透传**:任一 stage 抛 `ConfigChangeException`,管线**立即停**且
  FFDC 上下文保留在异常对象,审计层与上层调用方可读。
- **回写后审计不可改**:`run()` 状态推进后通过 `_audit_hooks` 回调
  写审计(留空实现,Task 8/26 接入持久化)。
"""

from __future__ import annotations

import abc
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple, TYPE_CHECKING

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
from his_config_governance.domain.state_machine import (
    ALLOWED_TRANSITIONS,
    ConfigState,
    advance,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from his_config_governance.pipeline.stages import (
        ApplyStage,
        ComplianceStage,
        ConfirmStage,
        DryRunStage,
        ImpactStage,
    )


_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Pipeline 执行结果（供上层 / 报告 / 审计消费）
# ---------------------------------------------------------------------------


@dataclass
class PipelineRunResult:
    """管线执行结果。

    Attributes:
        item: 跑完五段后**最新** ConfigItem 引用。
        stage_outcomes: 五阶段各自的 outcome dict（含 severity / findings）。
        ffdc: 若任一阶段抛异常,捕获的 `ConfigChangeException` FFDC 五字段;
              否则为 None。
        state_timeline: state 推进轨迹 (str → str → …)。
    """

    item: ConfigItem
    stage_outcomes: Dict[str, Any] = field(default_factory=dict)
    ffdc: Optional[Dict[str, Any]] = None
    state_timeline: List[str] = field(default_factory=list)

    @property
    def is_applied(self) -> bool:
        return self.item.state == ConfigState.APPLIED

    @property
    def is_revoked(self) -> bool:
        return self.item.state == ConfigState.REVOKED


# ---------------------------------------------------------------------------
# 管线抽象（对齐 SurveyActionPipelineConnector）
# ---------------------------------------------------------------------------


class ConfigChangePipeline(abc.ABC):
    """配置变更顺序治理管线 —— 抽象基类。

    子类必须实现 `_run_sequential(item, callbacks)`;上层 `run()` 主路径负责
    state 推进 / 异常捕获 / 审计 hook / 结果封装。

    关键约束:
    - AWAITING_CONFIRM 前一律不触发 apply。
    - confirm 必须由人工在 CLI/API 显式确认;管线不自动通过。
    - 任一阶段抛 ConfigChangeException 则停;FFDC 五字段保留在异常对象。
    """

    STAGE_ORDER: List[str] = [
        "compliance",
        "impact",
        "dryrun",
        "confirm",
        "apply",
    ]

    def __init__(self, name: str = "default") -> None:
        self.name = name
        self._started = False
        self._disconnected = False
        # 五阶段实例（顺序:compliance → impact → dryrun → confirm → apply）
        self._stages: Dict[str, Any] = {}
        # 审计写盘 hook —— Task 8/26 接入持久化 audit_log;默认 no-op
        self._audit_hooks: List[Callable[[ConfigItem, Dict[str, Any]], None]] = []
        # 通知钩子 —— Task 29 接入;APPLIED/REVOKED/AWAITING_HUMAN_RETRY 时触发
        self._notify_hooks: List[Callable[[ConfigItem, ConfigState], None]] = []

    # ---- 生命周期接口（对齐源仓库 start/disconnect） ----

    def start(self) -> None:
        """初始化管线 + 子阶段;抛 ConfigChangeException 则启动失败。

        若调用方在 start() 之前已通过 `_stages` 注入自定义阶段,优先采用;
        否则走 `_instantiate_stages()` 默认实例化。

        热刷新语义:若之前已 disconnect() 过,允许再次 start()(同时清
        _disconnected 标志,让 `_ensure_started()` 在 run() 时通过)。
        """
        if self._started:
            raise ConfigChangeException(
                action=f"start pipeline '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"pipeline": self.name, "reason": "already_started"},
            )
        try:
            if not self._stages:
                self._instantiate_stages()
            for stage in self._stages.values():
                if not stage._started:  # 已 start 的跳过(如测试预注入)
                    stage.start()
            self._started = True
            # 清 _disconnected(disconnect() 设置过),让 _ensure_started 通过
            self._disconnected = False
            _LOGGER.info("pipeline '%s' started with stages=%s", self.name, list(self._stages))
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"start pipeline '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"pipeline": self.name},
                caused_by=exc,
            ) from exc

    def disconnect(self) -> None:
        """释放资源（每个 stage 独立 disconnect;异常不吞）。

        热刷新语义:disconnect 后 pipeline 可被 start() 重新初始化
        (对齐 EngineHostConnector.refreshEngineConfig 不重启进程)。
        因此 disconnect 末尾把 `_started` 重置为 False,允许 start() 再调一次;
        子 stage 同样重置其 `_started` 标志(其 disconnect 自身已有幂等保护)。
        """
        if self._disconnected:
            return
        for stage in self._stages.values():
            try:
                stage.disconnect()
            except ConfigChangeException as exc:
                # disconnect 阶段抛错:仅记录日志,不打断整体清理
                _LOGGER.warning("stage disconnect failed: %s", exc.to_json())
        self._disconnected = True
        # 重置 _started,允许 refresh() 后再 start()
        # 子 stage 的 _started/disconnected 由 stage.disconnect 自身维护
        self._started = False
        _LOGGER.info("pipeline '%s' disconnected (resettable)", self.name)

    def register_audit_hook(
        self, hook: Callable[[ConfigItem, Dict[str, Any]], None]
    ) -> None:
        """注册审计写盘 hook（Task 8/26 接入持久化 audit_log）"""
        self._audit_hooks.append(hook)

    def register_notify_hook(
        self, hook: Callable[[ConfigItem, ConfigState], None]
    ) -> None:
        """注册状态推进通知钩子 —— Task 29 接入。

        钩子签名:`hook(item, new_state) -> None`。
        仅在状态推进到 APPLIED / REVOKED / AWAITING_HUMAN_RETRY 时触发,
        其余状态(DRAFT / COMPLIANCE_OK / IMPACT_OK / DRYRUN_OK /
        AWAITING_CONFIRM)不触发。hook 内部失败仅记录日志,不污染管线主路径。
        """
        self._notify_hooks.append(hook)

    # ---- 抽象:子类必须实现顺序编排 ----

    @abc.abstractmethod
    def _run_sequential(
        self, item: ConfigItem, timeline: Optional[List[str]] = None
    ) -> Tuple[Dict[str, Any], ConfigItem]:
        """按 STAGE_ORDER 顺序执行五阶段;返回 (outcomes, final_item)。

        异常语义:任一 stage.execute() 抛 ConfigChangeException,**不**在此
        捕获 —— 由 `run()` 主路径捕获并构造 PipelineRunResult。

        子类实现需自行负责状态推进(通过 `self._push_state(item, target, timeline)`);
        `run()` 拿到 `final_item` 后直接使用,不再做二次校验。
        """
        raise NotImplementedError

    # ---- 内部 ----

    def _instantiate_stages(self) -> None:
        """实例化五阶段;子类可重写以注入自定义 stage 类。

        默认实现:导入并实例化五个内置 stage 类;这样调用方无需关心导入路径,
        也避免循环导入。
        """
        from his_config_governance.pipeline.stages import (  # 延迟导入避免循环
            ApplyStage,
            ComplianceStage,
            ConfirmStage,
            DryRunStage,
            ImpactStage,
        )

        self._stages = {
            "compliance": ComplianceStage(),
            "impact": ImpactStage(),
            "dryrun": DryRunStage(),
            "confirm": ConfirmStage(),
            "apply": ApplyStage(),
        }

    def _ensure_started(self) -> None:
        if not self._started:
            raise ConfigChangeException(
                action=f"run pipeline '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"pipeline": self.name, "reason": "not_started"},
            )
        if self._disconnected:
            raise ConfigChangeException(
                action=f"run pipeline '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"pipeline": self.name, "reason": "disconnected"},
            )

    def _push_state(
        self,
        item: ConfigItem,
        target: ConfigState,
        timeline: Optional[List[str]] = None,
    ) -> ConfigItem:
        """状态推进 + 写审计 hook;不可直接外部调用。

        若 `timeline` 非空,追加新状态到 timeline(供 `run()` 主路径消费)。
        Task 29:状态推进到 APPLIED / REVOKED / AWAITING_HUMAN_RETRY 时同时触发
        通知钩子(`_fire_notify_hook`)。
        """
        new_state = advance(item.state, target)  # 非法跃迁抛 ConfigChangeException
        new_item = item.with_state(new_state)
        if timeline is not None:
            timeline.append(new_state.value)
        self._fire_audit_hook(new_item, {"event": "state_transition", "to": target.value})
        self._fire_notify_hook(new_item, new_state)
        _LOGGER.info(
            "pipeline='%s' state %s -> %s (qualified_name=%s)",
            self.name,
            item.state.value,
            target.value,
            item.qualified_name,
        )
        return new_item

    def _fire_audit_hook(self, item: ConfigItem, payload: Dict[str, Any]) -> None:
        """触发审计 hook;hook 内部失败不污染管线主路径(异常仅记录)。"""
        for hook in self._audit_hooks:
            try:
                hook(item, payload)
            except ConfigChangeException as exc:
                _LOGGER.error(
                    "audit hook raised: %s",
                    exc.to_json(),
                )

    def _fire_notify_hook(self, item: ConfigItem, new_state: ConfigState) -> None:
        """触发通知钩子 —— 仅在 APPLIED / REVOKED / AWAITING_HUMAN_RETRY 时。

        通知 hook 内部失败一律仅记录日志,不污染管线主路径(管线已落审计,
        不能因为通知失败回退状态)。
        """
        if not self._notify_hooks:
            return
        # 仅三种状态触发通知,与 NotifyEventType.from_state 对齐
        if new_state not in (
            ConfigState.APPLIED,
            ConfigState.REVOKED,
            ConfigState.AWAITING_HUMAN_RETRY,
        ):
            return
        for hook in self._notify_hooks:
            try:
                hook(item, new_state)
            except Exception as exc:  # 通知失败不污染管线
                _LOGGER.error(
                    "notify hook raised: %s",
                    exc,
                )

    # ---- 主路径 ----

    def run(self, item: ConfigItem) -> PipelineRunResult:
        """顺序跑五段;失败即停,FFDC 五字段捕获。

        Args:
            item: 初始 ConfigItem(state 通常为 DRAFT)。

        Returns:
            PipelineRunResult: 最新 ConfigItem + 各阶段 outcome + 异常 FFDC。
        """
        self._ensure_started()
        timeline: List[str] = [item.state.value]
        outcomes: Dict[str, Any] = {}

        if item.state != ConfigState.DRAFT:
            raise ConfigChangeException(
                action=f"run pipeline '{self.name}'",
                code=ErrorCode.CONFIRM_NOT_PENDING,
                properties={
                    "qualified_name": item.qualified_name,
                    "current_state": item.state.value,
                    "expected": ConfigState.DRAFT.value,
                },
            )

        try:
            outcomes, current_item = self._run_sequential_with_timeline(item, timeline)
        except ConfigChangeException as exc:
            # 任一阶段失败 —— 不再推进;FFDC 五字段透传
            return PipelineRunResult(
                item=item,
                stage_outcomes=outcomes,
                ffdc=exc.to_ffdc_dict(),
                state_timeline=timeline,
            )

        return PipelineRunResult(
            item=current_item,
            stage_outcomes=outcomes,
            ffdc=None,
            state_timeline=timeline,
        )

    def _run_sequential_with_timeline(
        self, item: ConfigItem, timeline: List[str]
    ) -> Tuple[Dict[str, Any], ConfigItem]:
        """封装 `_run_sequential()` 并把状态推进轨迹写入 timeline。

        通过把 timeline 列表传给 `_push_state()` 实现,各阶段调 _push_state 时
        会把新状态追加到 timeline。子类 `_run_sequential` 仍按原签名实现,
        但内部 push_state 调用通过 `_push_state(item, target, timeline)` 形式。
        """
        return self._run_sequential(item, timeline)


# ---------------------------------------------------------------------------
# 内置顺序实现（对齐 SequentialSurveyPipeline）
# ---------------------------------------------------------------------------


class SequentialConfigChangePipeline(ConfigChangePipeline):
    """顺序跑五阶段的内置实现 —— 与 `SequentialSurveyPipeline` 接口形状等价。

    五阶段顺序:compliance → impact → dryrun → confirm → apply

    关键不变量:
    - AWAITING_CONFIRM 之前不触发 apply。
    - confirm 必须人工触发;若 ConfirmStage 未收到人工确认 token 则不通过,
      管线停在 AWAITING_CONFIRM(不进入 apply)。
    """

    def __init__(
        self,
        name: str = "default",
        *,
        confirm_callback: Optional[Callable[[ConfigItem], bool]] = None,
    ) -> None:
        super().__init__(name=name)
        # 人工确认回调（CLI/API 接入;Task 19 接入真实 confirm 子命令）;
        # None 表示无人工确认——管线停在 AWAITING_CONFIRM
        self._confirm_callback = confirm_callback

    def _run_sequential(
        self, item: ConfigItem, timeline: Optional[List[str]] = None
    ) -> Tuple[Dict[str, Any], ConfigItem]:
        outcomes: Dict[str, Any] = {}

        # ---- 1. compliance ----
        compliance_stage = self._stages["compliance"]
        compliance_stage.execute(item)
        outcomes["compliance"] = {
            "findings": list(compliance_stage.findings),
            "severity": compliance_stage.last_severity,
        }
        if compliance_stage.last_severity == Severity.BLOCKER.value:
            outcomes["final_state"] = ConfigState.REVOKED.value
            return outcomes, item  # state 仍为 DRAFT(未推进)
        item = self._push_state(item, ConfigState.COMPLIANCE_OK, timeline)

        # ---- 2. impact ----
        impact_stage = self._stages["impact"]
        impact_stage.execute(item)
        outcomes["impact"] = impact_stage.last_summary or {}
        item = self._push_state(item, ConfigState.IMPACT_OK, timeline)

        # ---- 3. dryrun ----
        dryrun_stage = self._stages["dryrun"]
        dryrun_stage.execute(item)
        outcomes["dryrun"] = dryrun_stage.last_result or {}
        item = self._push_state(item, ConfigState.DRYRUN_OK, timeline)

        # ---- 4. confirm (AWAITING_CONFIRM 闸口) ----
        confirm_stage = self._stages["confirm"]
        item = self._push_state(item, ConfigState.AWAITING_CONFIRM, timeline)
        if self._confirm_callback is None:
            # 没有人工回调 —— 留在 AWAITING_CONFIRM,管线不进入 apply
            outcomes["confirm"] = {"confirmed": False, "reason": "no_callback"}
            outcomes["final_state"] = ConfigState.AWAITING_CONFIRM.value
            return outcomes, item
        if not self._confirm_callback(item):
            # 人工拒收 —— 推 REVOKED 终态
            outcomes["confirm"] = {"confirmed": False, "reason": "rejected"}
            item = self._push_state(item, ConfigState.REVOKED, timeline)
            outcomes["final_state"] = ConfigState.REVOKED.value
            return outcomes, item
        confirm_stage.execute(item)
        outcomes["confirm"] = {
            "confirmed": True,
            "token_id": confirm_stage.last_token_id,
        }
        # confirm 通过:apply 阶段在 _run_sequential 末尾推 APPLIED;
        # 此处不再二次 push(state machine 不允许 AWAITING_CONFIRM → AWAITING_CONFIRM)
        # 上一行 self._push_state(item, AWAITING_CONFIRM) 已生效

        # ---- 5. apply (回写) ----
        apply_stage = self._stages["apply"]
        apply_stage.execute(item)
        outcomes["apply"] = apply_stage.last_result or {}
        item = self._push_state(item, ConfigState.APPLIED, timeline)

        outcomes["final_state"] = ConfigState.APPLIED.value
        return outcomes, item


__all__ = [
    "ConfigChangePipeline",
    "PipelineRunResult",
    "SequentialConfigChangePipeline",
]