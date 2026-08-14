"""Task 2 — 领域层: ConfigItem + HisConfigItemKind + 状态机。

覆盖:
- 合法跃迁全跑通（含主路径与每态 → REVOKED 分支）。
- 非法跃迁被拒（跳态、倒退、撤回后重启、APPLIED 退回）。
- `advance()` 是状态推进的唯一入口（同状态幂等通过;非法抛 ConfigChangeException）。
- 同 qualified_name 复用（多次创建/更新返回独立 ConfigItem 引用;qualified_name 不变）。
- HisConfigItemKind: display_name_zh / code_prefix / 枚举数量。
- ConfigItem: from_dict / to_dict 往返、frozen 不可改、with_state 返回新引用。
"""

from __future__ import annotations

import pytest

from his_config_governance.domain import (
    ALLOWED_TRANSITIONS,
    ConfigChangeException,
    ConfigItem,
    ConfigState,
    HisConfigItemKind,
    advance,
    is_terminal,
)


# ---------------------------------------------------------------------------
# 状态机邻接表
# ---------------------------------------------------------------------------


class TestStateMachineTransitions:
    """合法跃迁 + 非法跃迁测试。"""

    def test_full_happy_path(self):
        """主路径:DRAFT → COMPLIANCE_OK → IMPACT_OK → DRYRUN_OK → AWAITING_CONFIRM → APPLIED"""
        assert advance(ConfigState.DRAFT, ConfigState.COMPLIANCE_OK) == ConfigState.COMPLIANCE_OK
        assert advance(ConfigState.COMPLIANCE_OK, ConfigState.IMPACT_OK) == ConfigState.IMPACT_OK
        assert advance(ConfigState.IMPACT_OK, ConfigState.DRYRUN_OK) == ConfigState.DRYRUN_OK
        assert advance(ConfigState.DRYRUN_OK, ConfigState.AWAITING_CONFIRM) == ConfigState.AWAITING_CONFIRM
        assert advance(ConfigState.AWAITING_CONFIRM, ConfigState.APPLIED) == ConfigState.APPLIED

    def test_every_state_can_reach_revoked(self):
        """每一态都可以被 REVOKED（拒绝/撤回的兜底终态）。"""
        for s in [
            ConfigState.DRAFT,
            ConfigState.COMPLIANCE_OK,
            ConfigState.IMPACT_OK,
            ConfigState.DRYRUN_OK,
            ConfigState.AWAITING_CONFIRM,
            ConfigState.APPLIED,
        ]:
            assert advance(s, ConfigState.REVOKED) == ConfigState.REVOKED

    def test_revoked_is_terminal(self):
        """REVOKED 是终态,任何后续跃迁都是非法。"""
        for s in [
            ConfigState.DRAFT,
            ConfigState.COMPLIANCE_OK,
            ConfigState.IMPACT_OK,
            ConfigState.DRYRUN_OK,
            ConfigState.AWAITING_CONFIRM,
            ConfigState.APPLIED,
        ]:
            with pytest.raises(ConfigChangeException):
                advance(ConfigState.REVOKED, s)

    def test_skip_intermediate_state_rejected(self):
        """跳态（DRAFT → APPLIED）被拒。"""
        with pytest.raises(ConfigChangeException) as exc_info:
            advance(ConfigState.DRAFT, ConfigState.APPLIED)
        assert "DRAFT" in str(exc_info.value)
        assert "APPLIED" in str(exc_info.value)

    def test_backward_transition_rejected(self):
        """倒退（COMPLIANCE_OK → DRAFT）被拒。"""
        with pytest.raises(ConfigChangeException):
            advance(ConfigState.COMPLIANCE_OK, ConfigState.DRAFT)

    def test_applied_cannot_go_back_to_awaiting_confirm(self):
        """APPLIED 后不能退回 AWAITING_CONFIRM（已回写不可逆）。"""
        with pytest.raises(ConfigChangeException):
            advance(ConfigState.APPLIED, ConfigState.AWAITING_CONFIRM)

    def test_advance_is_idempotent_for_same_state(self):
        """同状态 advance 是幂等的（不抛异常）。"""
        for s in ConfigState:
            assert advance(s, s) == s

    def test_advance_is_single_entry_for_legal_paths(self):
        """advance() 是状态推进的唯一入口 —— 只能通过 advance 变更状态。"""
        # 验证 ConfigItem 本身是 frozen,无法直接改 state
        item = ConfigItem(
            qualified_name="HIS::PRICE::ITEM-001",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"unit_price": 100.0},
        )
        with pytest.raises((AttributeError, Exception)):
            # frozen dataclass 禁止赋值
            item.state = ConfigState.APPLIED  # type: ignore[misc]

    def test_advance_exception_lists_legal_targets(self):
        """异常信息含 from/to/合法跃迁列表,便于调试。"""
        with pytest.raises(ConfigChangeException) as exc_info:
            advance(ConfigState.DRAFT, ConfigState.APPLIED)
        msg = str(exc_info.value)
        assert "DRAFT" in msg
        assert "APPLIED" in msg
        assert "COMPLIANCE_OK" in msg  # 合法跃迁之一

    def test_allowed_transitions_table_completeness(self):
        """邻接表覆盖所有 7 个状态。"""
        assert set(ALLOWED_TRANSITIONS.keys()) == set(ConfigState)

    def test_terminal_state_detection(self):
        """is_terminal() 正确识别 REVOKED。"""
        assert is_terminal(ConfigState.REVOKED) is True
        assert is_terminal(ConfigState.APPLIED) is False
        assert is_terminal(ConfigState.DRAFT) is False


# ---------------------------------------------------------------------------
# ConfigItem 数据模型
# ---------------------------------------------------------------------------


class TestConfigItem:
    """ConfigItem 数据模型 + frozen 语义测试。"""

    def test_construction(self):
        item = ConfigItem(
            qualified_name="HIS::PRICE::ITEM-001",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"unit_price": 100.0, "name": "血常规"},
        )
        assert item.qualified_name == "HIS::PRICE::ITEM-001"
        assert item.kind == HisConfigItemKind.PRICE
        assert item.state == ConfigState.DRAFT
        assert item.payload["unit_price"] == 100.0

    def test_frozen_dataclass_prevents_mutation(self):
        item = ConfigItem(
            qualified_name="qn1",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={},
        )
        with pytest.raises(Exception):
            item.state = ConfigState.APPLIED  # type: ignore[misc]
        with pytest.raises(Exception):
            item.qualified_name = "other"  # type: ignore[misc]

    def test_with_state_returns_new_config_item(self):
        """with_state 返回新 ConfigItem,原引用 state 不变。"""
        item = ConfigItem(
            qualified_name="qn1",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"x": 1},
        )
        updated = item.with_state(ConfigState.COMPLIANCE_OK)
        assert item.state == ConfigState.DRAFT
        assert updated.state == ConfigState.COMPLIANCE_OK
        assert item is not updated
        assert updated.qualified_name == item.qualified_name
        assert updated.payload == item.payload

    def test_with_payload_returns_new_config_item(self):
        item = ConfigItem(
            qualified_name="qn1",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"x": 1},
        )
        updated = item.with_payload({"x": 2})
        assert item.payload == {"x": 1}
        assert updated.payload == {"x": 2}
        assert item.state == updated.state

    def test_from_dict_to_dict_roundtrip(self):
        data = {
            "qualified_name": "HIS::PRICE::ITEM-001",
            "kind": "PRICE",
            "state": "DRAFT",
            "payload": {"unit_price": 100.0, "name": "血常规"},
        }
        item = ConfigItem.from_dict(data)
        assert item.qualified_name == "HIS::PRICE::ITEM-001"
        assert item.kind == HisConfigItemKind.PRICE
        assert item.state == ConfigState.DRAFT
        assert item.payload["unit_price"] == 100.0
        assert item.payload["name"] == "血常规"

        out = item.to_dict()
        assert out["qualified_name"] == "HIS::PRICE::ITEM-001"
        assert out["kind"] == "PRICE"
        assert out["kind_display_name_zh"] == "价表"
        assert out["kind_code_prefix"] == "PRC"
        assert out["state"] == "DRAFT"
        assert out["payload"]["unit_price"] == 100.0

    def test_from_dict_with_enum_instances(self):
        """from_dict 接受枚举实例（非字符串）。"""
        item = ConfigItem.from_dict(
            {
                "qualified_name": "qn",
                "kind": HisConfigItemKind.MAPPING,
                "state": ConfigState.DRAFT,
                "payload": {},
            }
        )
        assert item.kind == HisConfigItemKind.MAPPING
        assert item.state == ConfigState.DRAFT

    def test_from_dict_missing_payload_defaults_to_empty(self):
        item = ConfigItem.from_dict(
            {
                "qualified_name": "qn",
                "kind": "PRICE",
                "state": "DRAFT",
            }
        )
        assert item.payload == {}

    def test_same_qualified_name_independent_snapshots(self):
        """同 qualified_name 多次创建返回独立 ConfigItem 引用;前进状态互不影响。"""
        # 模拟监督器在不同时间点抓到同一 qualified_name
        item_t1 = ConfigItem(
            qualified_name="HIS::PRICE::ITEM-001",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"v": 1},
        )
        item_t2 = item_t1.with_state(advance(item_t1.state, ConfigState.COMPLIANCE_OK))
        item_t3 = item_t2.with_state(advance(item_t2.state, ConfigState.IMPACT_OK))

        # qualified_name 全程保留
        assert item_t1.qualified_name == item_t2.qualified_name == item_t3.qualified_name == "HIS::PRICE::ITEM-001"
        # 各时间是独立快照
        assert item_t1.state == ConfigState.DRAFT
        assert item_t2.state == ConfigState.COMPLIANCE_OK
        assert item_t3.state == ConfigState.IMPACT_OK
        # 三个 ConfigItem 是独立引用
        assert item_t1 is not item_t2
        assert item_t2 is not item_t3
        # 前进链合法（legal transition: DRAFT → COMPLIANCE_OK）
        assert advance(item_t1.state, item_t2.state) == ConfigState.COMPLIANCE_OK
        assert advance(item_t2.state, item_t3.state) == ConfigState.IMPACT_OK

    def test_qualified_name_reuse_advance_works(self):
        """同 qualified_name 复用 advance: 后续任务基于前序状态推进。"""
        item = ConfigItem(
            qualified_name="HIS::PRICE::ITEM-001",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={},
        )
        # 模拟: 监督器每次推进一态
        for next_state in [
            ConfigState.COMPLIANCE_OK,
            ConfigState.IMPACT_OK,
            ConfigState.DRYRUN_OK,
            ConfigState.AWAITING_CONFIRM,
            ConfigState.APPLIED,
        ]:
            item = item.with_state(advance(item.state, next_state))
        assert item.state == ConfigState.APPLIED
        assert item.qualified_name == "HIS::PRICE::ITEM-001"


# ---------------------------------------------------------------------------
# HisConfigItemKind 枚举
# ---------------------------------------------------------------------------


class TestHisConfigItemKind:
    """HisConfigItemKind 枚举 + 中文显示名 + code 前缀。"""

    def test_four_kinds(self):
        assert len(HisConfigItemKind) == 4
        assert HisConfigItemKind.PRICE.value == "PRICE"
        assert HisConfigItemKind.MAPPING.value == "MAPPING"
        assert HisConfigItemKind.BUNDLE.value == "BUNDLE"
        assert HisConfigItemKind.INTERFACE.value == "INTERFACE"

    def test_display_name_zh(self):
        assert HisConfigItemKind.PRICE.display_name_zh == "价表"
        assert HisConfigItemKind.MAPPING.display_name_zh == "医保对码"
        assert HisConfigItemKind.BUNDLE.display_name_zh == "套餐"
        assert HisConfigItemKind.INTERFACE.display_name_zh == "接口"

    def test_code_prefix(self):
        assert HisConfigItemKind.PRICE.code_prefix == "PRC"
        assert HisConfigItemKind.MAPPING.code_prefix == "MAP"
        assert HisConfigItemKind.BUNDLE.code_prefix == "BND"
        assert HisConfigItemKind.INTERFACE.code_prefix == "IFC"

    def test_code_prefix_distinct_among_kinds(self):
        """四类 code 前缀互不重复（用于审计命名空间不冲突）。"""
        prefixes = [k.code_prefix for k in HisConfigItemKind]
        assert len(prefixes) == len(set(prefixes))


# ---------------------------------------------------------------------------
# 端到端: 管线五段状态推进模拟
# ---------------------------------------------------------------------------


class TestPipelineStateWalk:
    """模拟 ConfigChangePipeline 顺序跑五段的状态推进。"""

    def test_full_pipeline_state_progression(self):
        """happy path: 物价员改价 → 五段全过 → APPLIED。"""
        item = ConfigItem(
            qualified_name="HIS::PRICE::LAB-CBC",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"unit_price": 25.0, "name": "血常规"},
        )

        # 阶段 1: 合规校验
        item = item.with_state(advance(item.state, ConfigState.COMPLIANCE_OK))

        # 阶段 2: 影响面分析
        item = item.with_state(advance(item.state, ConfigState.IMPACT_OK))

        # 阶段 3: 对账模拟
        item = item.with_state(advance(item.state, ConfigState.DRYRUN_OK))

        # 阶段 4: 等待人工确认
        item = item.with_state(advance(item.state, ConfigState.AWAITING_CONFIRM))

        # 阶段 5: 人工确认后回写
        item = item.with_state(advance(item.state, ConfigState.APPLIED))

        assert item.state == ConfigState.APPLIED
        assert item.qualified_name == "HIS::PRICE::LAB-CBC"
        assert item.payload["unit_price"] == 25.0

    def test_pipeline_rejected_at_compliance(self):
        """合规校验失败 → REVOKED（不进入 IMPACT_OK）。"""
        item = ConfigItem(
            qualified_name="HIS::PRICE::BAD",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"unit_price": -1.0},  # 后期 ComplianceStage 会拒
        )
        # 合规失败 → REVOKED
        item = item.with_state(advance(item.state, ConfigState.REVOKED))
        assert item.state == ConfigState.REVOKED
        # REVOKED 不可重启
        with pytest.raises(ConfigChangeException):
            advance(ConfigState.REVOKED, ConfigState.DRAFT)

    def test_pipeline_rejected_at_awaiting_confirm(self):
        """AWAITING_CONFIRM 阶段被拒绝 → REVOKED。"""
        item = ConfigItem(
            qualified_name="HIS::PRICE::REJECT",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.AWAITING_CONFIRM,
            payload={},
        )
        item = item.with_state(advance(item.state, ConfigState.REVOKED))
        assert item.state == ConfigState.REVOKED
        assert is_terminal(item.state)

    def test_applied_then_revoked(self):
        """APPLIED 后仍可被撤回（运维/合规追溯）。"""
        item = ConfigItem(
            qualified_name="HIS::PRICE::REVOKE",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.APPLIED,
            payload={},
        )
        item = item.with_state(advance(item.state, ConfigState.REVOKED))
        assert item.state == ConfigState.REVOKED
