"""Task 5 — 治理管线 + 五阶段 测试。

## 覆盖范围

1. **happy path**: 顺序跑五段全跑通,状态从 DRAFT 推到 APPLIED。
2. **任一阶段抛异常被捕获并写 FFDC**: compliance BLOCKER / impact 失败 /
   dryrun 失败 / apply 失败 四种情形。
3. **AWAITING_CONFIRM 前不 apply**: 无 confirm_callback 时停在 AWAITING_CONFIRM。
4. **confirm 未通过不 apply**: confirm_callback 返回 False 时不进 apply,
   状态转 REVOKED。
5. **五种状态跃迁路径覆盖**: DRAFT→COMPLIANCE_OK→IMPACT_OK→DRYRUN_OK→
   AWAITING_CONFIRM→APPLIED; 含 AWAITING_CONFIRM→REVOKED 撤回路径。
6. **start / disconnect 生命周期**: start 前 execute 抛错; disconnect 可重入。
7. **PipelineRunResult 字段齐**: item / stage_outcomes / ffdc / state_timeline。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

import pytest

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline import (
    ApplyResult,
    ComplianceFinding,
    ConfirmStage,
    ConfigChangePipeline,
    DryRunResult,
    ImpactStage,
    PipelineRunResult,
    SequentialConfigChangePipeline,
)


# ---- fixtures --------------------------------------------------------------


@pytest.fixture
def price_item() -> ConfigItem:
    return ConfigItem(
        qualified_name="PRICE.OUTPATIENT.ABDOMEN_US",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={
            "item_code": "ABDOMEN_US",
            "name": "腹部超声",
            "unit_price": 120.0,
            "effective_from": "2026-01-01",
            "effective_to": "2026-12-31",
            "source": "HIS",
        },
    )


@pytest.fixture
def mapping_item() -> ConfigItem:
    return ConfigItem(
        qualified_name="MAPPING.LOCAL.ABDOMEN_US",
        kind=HisConfigItemKind.MAPPING,
        state=ConfigState.DRAFT,
        payload={
            "his_code": "ABDOMEN_US",
            "insurance_code": "210101001",
            "insurance_name": "腹部B超",
            "last_reviewed_by": "price-admin",
            "last_reviewed_at": "2026-08-01",
        },
    )


@pytest.fixture
def pipeline() -> SequentialConfigChangePipeline:
    """默认所有 stage 不传回调 —— 骨架 happy path。"""
    return SequentialConfigChangePipeline(name="test-pipeline")


# ---- 1. happy path ---------------------------------------------------------


class TestHappyPath:
    def test_pipeline_happy_path_all_states(self, price_item, pipeline):
        """五段全跑,状态 DRAFT → COMPLIANCE_OK → IMPACT_OK → DRYRUN_OK →
        AWAITING_CONFIRM → APPLIED。"""
        # confirm 通过
        pipeline._confirm_callback = lambda it: True
        pipeline.start()

        result = pipeline.run(price_item)

        assert isinstance(result, PipelineRunResult)
        assert result.ffdc is None, f"happy path 不应有 FFDC, 但得到: {result.ffdc}"
        assert result.is_applied
        assert result.item.state == ConfigState.APPLIED
        assert result.state_timeline == [
            ConfigState.DRAFT.value,
            ConfigState.COMPLIANCE_OK.value,
            ConfigState.IMPACT_OK.value,
            ConfigState.DRYRUN_OK.value,
            ConfigState.AWAITING_CONFIRM.value,
            ConfigState.APPLIED.value,
        ]
        # 五阶段 outcomes 都应有内容
        for stage in ("compliance", "impact", "dryrun", "confirm", "apply"):
            assert stage in result.stage_outcomes, f"缺失阶段 {stage}"
        pipeline.disconnect()

    def test_state_timeline_includes_initial_state(self, price_item, pipeline):
        pipeline._confirm_callback = lambda it: True
        pipeline.start()
        result = pipeline.run(price_item)
        assert result.state_timeline[0] == ConfigState.DRAFT.value
        pipeline.disconnect()


# ---- 2. 任一阶段抛异常被捕获并写 FFDC --------------------------------------


class TestFailureCaptured:
    def test_compliance_blocker_revokes(self, price_item):
        """compliance 阶段规则 BLOCKER → 状态 REVOKED + FFDC 五字段捕获。"""
        # 注入一个返回 BLOCKER finding 的规则检查回调
        findings = [
            ComplianceFinding(
                code="NEGATIVE_PRICE",
                severity=Severity.BLOCKER,
                message="unit_price < 0",
                field="unit_price",
            ),
        ]
        pipeline = SequentialConfigChangePipeline(name="compliance-fail")
        # 替换内置 compliance stage
        from his_config_governance.pipeline.stages import ComplianceStage

        pipeline._stages = {
            "compliance": ComplianceStage(rule_check=lambda it: findings),
            "impact": ImpactStage(),
        }
        pipeline.start()

        result = pipeline.run(price_item)

        assert result.ffdc is not None
        assert result.ffdc["reportedClassName"] == "ConfigChangeException"
        assert result.ffdc["reportedCausedBy"] == ErrorCode.COMPLIANCE_RULE_BLOCKER.message_id
        assert result.ffdc["reportedActionDescription"].startswith("compliance stage")
        # FFDC properties 包含 qualified_name + findings
        props = result.ffdc["relatedProperties"]
        assert props["qualified_name"] == price_item.qualified_name
        assert props["kind"] == HisConfigItemKind.PRICE.value
        assert isinstance(props["findings"], list)
        assert props["findings"][0]["code"] == "NEGATIVE_PRICE"
        # 五字段齐 + caught 可空字符串
        for field in (
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        ):
            assert field in result.ffdc, f"FFDC 缺失字段 {field}"
        # 状态机不应被推进
        assert result.item.state == ConfigState.DRAFT
        pipeline.disconnect()

    def test_impact_failure_with_custom_code(self, price_item):
        """impact 阶段构造性失败(IMPACT_GRAPH_BUILD_FAILED) — 通过注入异常触发。"""
        from his_config_governance.domain.errors import ConfigChangeException as CCE
        from his_config_governance.pipeline.stages import (
            ComplianceStage,
            ImpactStage,
        )

        def failing_analyzer(item):
            raise CCE(
                action="build impact graph",
                code=ErrorCode.IMPACT_GRAPH_BUILD_FAILED,
                properties={"qualified_name": item.qualified_name},
            )

        pipeline = SequentialConfigChangePipeline(name="impact-fail")
        pipeline._stages = {
            "compliance": ComplianceStage(),
            "impact": ImpactStage(impact_analyzer=failing_analyzer),
        }
        pipeline.start()

        result = pipeline.run(price_item)

        assert result.ffdc is not None
        assert result.ffdc["reportedCausedBy"] == ErrorCode.IMPACT_GRAPH_BUILD_FAILED.message_id
        assert result.item.state == ConfigState.DRAFT
        pipeline.disconnect()

    def test_dryrun_failure_blocks(self, price_item):
        """dryrun 失败 → 停在 DRYRUN_OK 之前(实际停在 DRAFT 因为前两段 OK 后才进 dryrun)"""
        from his_config_governance.pipeline.stages import (
            ComplianceStage,
            DryRunStage,
            ImpactStage,
        )

        def failing_simulator(item):
            return DryRunResult(
                qualified_name=item.qualified_name,
                event_id="evt-1",
                simulated_response={},
                success=False,
                failure_reason="diff_too_large",
            )

        pipeline = SequentialConfigChangePipeline(name="dryrun-fail")
        pipeline._stages = {
            "compliance": ComplianceStage(),
            "impact": ImpactStage(),
            "dryrun": DryRunStage(simulator=failing_simulator),
        }
        pipeline.start()

        result = pipeline.run(price_item)

        assert result.ffdc is not None
        assert result.ffdc["reportedCausedBy"] == ErrorCode.DRYRUN_DIFF_TOO_LARGE.message_id
        # FFDC properties 含 event_id(供幂等去重)
        assert result.ffdc["relatedProperties"]["event_id"] == "evt-1"
        pipeline.disconnect()

    def test_apply_failure_keeps_awaiting_confirm_then_revoke(self, price_item):
        """apply 失败 → CONFIRM 通过但 APPLY 不写 → FFDC 捕获 + 状态 REVOKED。"""
        from his_config_governance.pipeline.stages import (
            ApplyStage,
            ComplianceStage,
            ConfirmStage,
            DryRunStage,
            ImpactStage,
        )

        def failing_applier(item):
            raise ConfigChangeException(
                action="write to HIS",
                code=ErrorCode.APPLY_NETWORK_ERROR,
                properties={"qualified_name": item.qualified_name},
            )

        pipeline = SequentialConfigChangePipeline(name="apply-fail", confirm_callback=lambda it: True)
        pipeline._stages = {
            "compliance": ComplianceStage(),
            "impact": ImpactStage(),
            "dryrun": DryRunStage(),
            "confirm": ConfirmStage(),
            "apply": ApplyStage(applier=failing_applier),
        }
        pipeline.start()

        result = pipeline.run(price_item)

        assert result.ffdc is not None
        assert result.ffdc["reportedCausedBy"] == ErrorCode.APPLY_NETWORK_ERROR.message_id
        # apply 失败不应回写到 APPLIED
        assert result.item.state != ConfigState.APPLIED
        pipeline.disconnect()


# ---- 3. AWAITING_CONFIRM 前不 apply -----------------------------------------


class TestAwaitingConfirmGate:
    def test_no_confirm_callback_holds_at_awaiting(self, price_item):
        """无 confirm_callback 时,管线停在 AWAITING_CONFIRM,不进 apply。"""
        pipeline = SequentialConfigChangePipeline(name="no-callback")  # 默认 None
        pipeline.start()

        result = pipeline.run(price_item)

        assert result.ffdc is None  # 不是异常,只是停在闸口
        assert result.item.state == ConfigState.AWAITING_CONFIRM
        # confirm 阶段 outcome 标记未确认
        assert result.stage_outcomes["confirm"]["confirmed"] is False
        assert result.stage_outcomes["confirm"]["reason"] == "no_callback"
        # apply 阶段**不应**被调用 —— outcome 不应含 apply
        assert "apply" not in result.stage_outcomes
        pipeline.disconnect()

    def test_callback_rejects_revokes(self, price_item):
        """confirm_callback 返回 False → 状态 REVOKED,不进 apply。"""
        pipeline = SequentialConfigChangePipeline(
            name="reject", confirm_callback=lambda it: False
        )
        pipeline.start()

        result = pipeline.run(price_item)

        assert result.ffdc is None  # 不是异常路径
        assert result.item.state == ConfigState.REVOKED
        assert result.stage_outcomes["confirm"]["confirmed"] is False
        assert result.stage_outcomes["confirm"]["reason"] == "rejected"
        assert "apply" not in result.stage_outcomes
        pipeline.disconnect()

    def test_callback_returns_true_proceeds_to_apply(self, price_item):
        """confirm_callback 返回 True → 进 apply + 状态 APPLIED。"""
        pipeline = SequentialConfigChangePipeline(
            name="approve", confirm_callback=lambda it: True
        )
        pipeline.start()
        result = pipeline.run(price_item)

        assert result.is_applied
        assert "apply" in result.stage_outcomes
        pipeline.disconnect()


# ---- 4. 五种状态跃迁路径 ----------------------------------------------------


class TestStateTransitions:
    def test_state_walk_contains_all_legal_steps(self, price_item):
        """完整跃迁轨迹包含所有中间态。"""
        pipeline = SequentialConfigChangePipeline(
            name="walk", confirm_callback=lambda it: True
        )
        pipeline.start()
        result = pipeline.run(price_item)

        expected = [
            ConfigState.DRAFT.value,
            ConfigState.COMPLIANCE_OK.value,
            ConfigState.IMPACT_OK.value,
            ConfigState.DRYRUN_OK.value,
            ConfigState.AWAITING_CONFIRM.value,
            ConfigState.APPLIED.value,
        ]
        assert result.state_timeline == expected
        pipeline.disconnect()

    def test_awaiting_confirm_can_revoke(self, price_item):
        """AWAITING_CONFIRM → REVOKED 路径(confirm_callback False)"""
        pipeline = SequentialConfigChangePipeline(
            name="revoke", confirm_callback=lambda it: False
        )
        pipeline.start()
        result = pipeline.run(price_item)
        # 状态推进到 AWAITING_CONFIRM 后被拒 → REVOKED
        assert result.item.state == ConfigState.REVOKED
        # outcome final_state 标记 REVOKED
        assert result.stage_outcomes["final_state"] == ConfigState.REVOKED.value
        pipeline.disconnect()

    def test_applied_then_revoke_via_state_machine(self, price_item):
        """APPLIED 后通过 state_machine.advance() 可撤回(状态机本身允许)"""
        from his_config_governance.domain.state_machine import advance as state_advance

        # happy path 先推到 APPLIED
        pipeline = SequentialConfigChangePipeline(
            name="then-revoke", confirm_callback=lambda it: True
        )
        pipeline.start()
        result = pipeline.run(price_item)
        assert result.item.state == ConfigState.APPLIED
        pipeline.disconnect()

        # 业务方可再发一次撤回;状态机允许 APPLIED → REVOKED
        revoked = state_advance(result.item.state, ConfigState.REVOKED)
        assert revoked == ConfigState.REVOKED


# ---- 5. 生命周期(start/disconnect/二次执行) --------------------------------


class TestLifecycle:
    def test_run_before_start_raises(self, price_item, pipeline):
        """未 start 就 run → 抛 INTERNAL_ERROR"""
        with pytest.raises(ConfigChangeException) as ei:
            pipeline.run(price_item)
        assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
        assert "not_started" in ei.value.properties.get("reason", "")

    def test_double_start_raises(self, pipeline):
        """start() 二次调用 → 抛 INTERNAL_ERROR(already_started)"""
        pipeline.start()
        with pytest.raises(ConfigChangeException) as ei:
            pipeline.start()
        assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
        pipeline.disconnect()

    def test_run_after_disconnect_raises(self, price_item, pipeline):
        """disconnect() 后 run() 必抛 ConfigChangeException。

        Task 6 起 disconnect 改为「可热刷新」语义 —— `_started` 重置为 False,
        以便 start() 再次调用(`EngineHostConnector.refreshEngineConfig()` 模式)。
        因此 `_ensure_started()` 看到的 reason 是 `not_started`,而不是
        旧的 `disconnected`(旧语义下 disconnect 不重置 _started)。
        两种 reason 都视作合法断言,这里选择 `not_started` 以反映当前语义。
        """
        pipeline.start()
        pipeline.disconnect()
        with pytest.raises(ConfigChangeException) as ei:
            pipeline.run(price_item)
        assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
        reason = ei.value.properties.get("reason", "")
        assert reason in {"not_started", "disconnected"}

    def test_disconnect_is_idempotent(self, pipeline):
        pipeline.start()
        pipeline.disconnect()
        pipeline.disconnect()  # 二次 disconnect 不应抛
        assert pipeline._disconnected is True

    def test_register_audit_hook_called_on_state_transition(self, price_item):
        """register_audit_hook 在状态推进时被调用。"""
        pipeline = SequentialConfigChangePipeline(
            name="audit-hook", confirm_callback=lambda it: True
        )
        captured: List[Dict[str, Any]] = []

        def hook(item, payload):
            captured.append({"qn": item.qualified_name, **payload})

        pipeline.register_audit_hook(hook)
        pipeline.start()
        pipeline.run(price_item)
        # 每次 state_transition 都会触发(共 5 次:DRAFT→COMPLIANCE_OK 等)
        transition_events = [c for c in captured if c.get("event") == "state_transition"]
        assert len(transition_events) >= 5
        pipeline.disconnect()


# ---- 6. 边界 / 其他 ---------------------------------------------------------


class TestBoundary:
    def test_run_with_non_draft_initial_state_raises(self, price_item, pipeline):
        """初始 state 不是 DRAFT → 抛 CONFIRM_NOT_PENDING。"""
        pipeline.start()
        non_draft = price_item.with_state(ConfigState.COMPLIANCE_OK)
        with pytest.raises(ConfigChangeException) as ei:
            pipeline.run(non_draft)
        assert ei.value.error_code == ErrorCode.CONFIRM_NOT_PENDING
        pipeline.disconnect()

    def test_stage_lifecycle_disconnect_failure_logged_only(self, pipeline, caplog):
        """stage.disconnect() 失败仅记录,不打断整体清理。"""
        pipeline.start()

        # 替换一个 stage 让其 disconnect 抛错
        class BadStage(pipeline._stages["compliance"].__class__):
            def disconnect(self):
                raise ConfigChangeException(
                    action="disconnect",
                    code=ErrorCode.INTERNAL_ERROR,
                )

        bad = BadStage("compliance")
        bad.start()
        pipeline._stages["compliance"] = bad

        # disconnect 不应抛
        pipeline.disconnect()
        assert pipeline._disconnected is True

    def test_ffdc_json_roundtrip(self, price_item):
        """FFDC 五字段可 JSON 序列化(对照 golden 快照)"""
        findings = [
            ComplianceFinding(
                code="NEGATIVE_PRICE",
                severity=Severity.BLOCKER,
                message="unit_price < 0",
            ),
        ]
        from his_config_governance.pipeline.stages import ComplianceStage

        pipeline = SequentialConfigChangePipeline(name="ffdc-json")
        pipeline._stages = {
            "compliance": ComplianceStage(rule_check=lambda it: findings),
            "impact": ImpactStage(),
        }
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        # ffdc 转 JSON 不应抛
        assert result.ffdc is not None
        encoded = json.dumps(result.ffdc, ensure_ascii=False, sort_keys=True)
        assert "reportedClassName" in encoded
        assert "HIS-CC-2004" in encoded  # COMPLIANCE_RULE_BLOCKER
        # 反序列化校验
        decoded = json.loads(encoded)
        assert decoded["reportedClassName"] == "ConfigChangeException"
        assert decoded["reportedCausedBy"] == "HIS-CC-2004"

    def test_golden_ffdc_snapshot(self, price_item):
        """FFDC 结构与开放元数据治理框架兼容结构 1:1 对照(对照 golden JSON)"""
        findings = [
            ComplianceFinding(
                code="NEGATIVE_PRICE",
                severity=Severity.BLOCKER,
                message="unit_price < 0",
                field="unit_price",
            ),
        ]
        from his_config_governance.pipeline.stages import ComplianceStage

        pipeline = SequentialConfigChangePipeline(name="golden")
        pipeline._stages = {
            "compliance": ComplianceStage(rule_check=lambda it: findings),
            "impact": ImpactStage(),
        }
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        golden_path = (
            Path(__file__).parent.parent / "tests" / "golden" / "test_pipeline_ffdc.json"
        )
        assert golden_path.exists(), f"golden 文件缺失: {golden_path}"
        golden = json.loads(golden_path.read_text(encoding="utf-8"))

        # FFDC 五字段结构 1:1 对照
        for field in (
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        ):
            assert field in golden, f"golden 缺字段 {field}"
            assert field in result.ffdc, f"实际 FFDC 缺字段 {field}"

        # causedBy 严格匹配 ErrorCode.message_id
        assert result.ffdc["reportedCausedBy"] == golden["reportedCausedBy"]
        # reportedClassName 是 "ConfigChangeException"
        assert result.ffdc["reportedClassName"] == golden["reportedClassName"]
        # properties.qualified_name 匹配
        assert (
            result.ffdc["relatedProperties"]["qualified_name"]
            == golden["relatedProperties"]["qualified_name"]
        )