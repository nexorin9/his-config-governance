"""Task 18 — 对账模拟阶段深度版测试。

## 覆盖范围

1. **骨架版兼容**:`DryRunStage()` 默认空走;`DryRunStage(simulator=...)` 仍可用。
2. **stub_client 试拉**:深版 `fetcher=...` 注入;hit / miss / 接口异常三路径。
3. **字段级 diff**:changed / added / removed 三类 + 数字容差 + severity 判定。
4. **回滚草稿**:按 kind 输出回滚步骤;空 diff 也给"备份恢复"占位。
5. **大差异判定**:`large_diff_threshold` 控制;`fail_on_large_diff` 控制是否抛。
6. **幂等键**:同 `(qualified_name + event_id)` 第二次调用命中 cache。
7. **持久化**:落 `dry_runs` 表 + 二次调用不走真实拉取。
8. **FFDC 五字段**:拉取失败 / 大差异 / 持久化失败三类异常的 FFDC 写盘。
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

# 让 src 可 import(与 conftest 一致)
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_SRC = _PROJECT_ROOT / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.stages import (
    DiffCalculator,
    DiffSummary,
    DryRunResult,
    DryRunStage,
    FieldDiff,
    RollbackKind,
    RollbackPlan,
    RollbackPlanner,
    RollbackStep,
    StubFetcher,
)


# ---------------------------------------------------------------------------
# 替身 fetcher
# ---------------------------------------------------------------------------


class _FakeFetcher:
    """简单的内存替身 —— 按 kind 字典存储。"""

    def __init__(self, price=None, mapping=None, interface=None) -> None:
        self._price = price or {}
        self._mapping = mapping or {}
        self._interface = interface or {}
        self.fetch_price_calls: List[str] = []
        self.fetch_mapping_calls: List[str] = []
        self.verify_interface_calls: List[str] = []

    def fetch_price_item(self, item_code: str) -> Optional[Dict[str, Any]]:
        self.fetch_price_calls.append(item_code)
        return self._price.get(item_code)

    def fetch_mapping_item(self, his_code: str) -> Optional[Dict[str, Any]]:
        self.fetch_mapping_calls.append(his_code)
        return self._mapping.get(his_code)

    def verify_interface(self, interface_id: str) -> Optional[Dict[str, Any]]:
        self.verify_interface_calls.append(interface_id)
        return self._interface.get(interface_id)


class _ExplodingFetcher:
    """拉取时抛异常的替身 —— 测 FFDC。"""

    def fetch_price_item(self, item_code: str) -> Optional[Dict[str, Any]]:
        raise RuntimeError("stub network down")

    def fetch_mapping_item(self, his_code: str) -> Optional[Dict[str, Any]]:
        raise RuntimeError("stub network down")

    def verify_interface(self, interface_id: str) -> Optional[Dict[str, Any]]:
        raise RuntimeError("stub network down")


# ---------------------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def price_item_ok() -> ConfigItem:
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
            "source": "HIS_INTERNAL",
        },
    )


@pytest.fixture
def price_item_changed_unit_price() -> ConfigItem:
    return ConfigItem(
        qualified_name="PRICE.OUTPATIENT.ABDOMEN_US",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={
            "item_code": "ABDOMEN_US",
            "name": "腹部超声",
            "unit_price": 135.0,  # 涨价
            "effective_from": "2026-01-01",
            "effective_to": "2026-12-31",
            "source": "HIS_INTERNAL",
        },
    )


@pytest.fixture
def price_item_new_with_no_existing() -> ConfigItem:
    """新增价表项 —— stub 里没有对应 item_code。"""
    return ConfigItem(
        qualified_name="PRICE.OUTPATIENT.NEW_ITEM",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={
            "item_code": "NEW_ITEM",
            "name": "新项目",
            "unit_price": 50.0,
            "effective_from": "2026-08-01",
            "source": "HIS_INTERNAL",
        },
    )


@pytest.fixture
def mapping_item_ok() -> ConfigItem:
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
def interface_item_ok() -> ConfigItem:
    return ConfigItem(
        qualified_name="INTERFACE.EXAMPLE.PRICE_API",
        kind=HisConfigItemKind.INTERFACE,
        state=ConfigState.DRAFT,
        payload={
            "interface_id": "EXAMPLE_IF_HIS_PRICE",
            "endpoint": "https://example.local/api/v1/price-items",
            "schema_hash": "EXAMPLE_HASH_PRICE_001",
            "vendor": "EXAMPLE_VENDOR_A",
            "owner": "it-ops",
            "last_verified_at": "2026-08-01",
        },
    )


@pytest.fixture
def bundle_item_ok() -> ConfigItem:
    return ConfigItem(
        qualified_name="BUNDLE.OUTPATIENT.HEALTH_CHECK",
        kind=HisConfigItemKind.BUNDLE,
        state=ConfigState.DRAFT,
        payload={
            "bundle_code": "HEALTH_CHECK",
            "items": [
                {"item_code": "ABDOMEN_US"},
                {"item_code": "CBC"},
            ],
            "bundle_price": 200.0,
            "effective_from": "2026-01-01",
        },
    )


@pytest.fixture
def existing_price_in_stub() -> Dict[str, Any]:
    return {
        "item_code": "ABDOMEN_US",
        "name": "腹部超声",
        "unit_price": 100.0,  # 本地 120 → diff
        "effective_from": "2026-01-01",
        "effective_to": "2026-12-31",
        "source": "HIS_INTERNAL",
    }


@pytest.fixture
def existing_mapping_in_stub() -> Dict[str, Any]:
    return {
        "his_code": "ABDOMEN_US",
        "insurance_code": "210101001",
        "insurance_name": "腹部B超",
        "last_reviewed_by": "price-admin",
        "last_reviewed_at": "2026-08-01",
    }


# ---------------------------------------------------------------------------
# 1. 骨架版兼容
# ---------------------------------------------------------------------------


class TestSkeletonCompat:
    def test_default_constructor_returns_empty_result(self, price_item_ok) -> None:
        # 默认构造(无 fetcher)+ 高 threshold → 与骨架版完全一致
        stage = DryRunStage(large_diff_threshold=999)
        stage.start()
        stage.execute(price_item_ok)
        assert stage.last_result is not None
        # 默认空走 → simulated_response={} 导致本地 payload 全部 added
        # 但 threshold=999 → 不视为大差异 → success=True
        result = stage.last_dry_run
        assert result is not None
        assert result.success is True
        assert result.large_diff is False
        assert result.cached is False
        # 无 stub 路径也走 diff 引擎 → rollback_plan 应包含 DISABLE_NEW_ITEM
        # (因为本地 payload 全部视为"新增")
        assert any(
            s["kind"] == "DISABLE_NEW_ITEM" for s in result.rollback_plan
        )

    def test_legacy_simulator_callback_still_works(self, price_item_ok) -> None:
        """Task 5 旧用法:传 `simulator` 回调;骨架版路径仍工作。"""

        def fake_simulator(item: ConfigItem) -> Any:
            return {
                "qualified_name": item.qualified_name,
                "event_id": "test-event",
                "simulated_response": {"x": 1},
                "diff_summary": {"note": "legacy"},
                "rollback_plan": [],
            }

        stage = DryRunStage(simulator=fake_simulator)
        stage.start()
        stage.execute(price_item_ok)
        assert stage.last_result is not None
        assert stage.last_result["event_id"] == "test-event"
        # last_dry_run 在骨架版路径下不更新(骨架版用 last_result dict)
        assert stage.last_dry_run is None

    def test_legacy_simulator_returns_skeleton_dataclass(self, price_item_ok) -> None:
        from his_config_governance.pipeline.stages.stages_skeleton import (
            DryRunResult as SkeletonDryRunResult,
        )

        def fake_simulator(item: ConfigItem) -> Any:
            return SkeletonDryRunResult(
                qualified_name=item.qualified_name,
                event_id="sk-evt",
                simulated_response={},
                diff_summary={"k": 1},
                rollback_plan=[],
            )

        stage = DryRunStage(simulator=fake_simulator)
        stage.start()
        stage.execute(price_item_ok)
        assert stage.last_result["event_id"] == "sk-evt"

    def test_legacy_simulator_returns_none_yields_empty(self, price_item_ok) -> None:
        def fake_simulator(item: ConfigItem) -> Any:
            return None

        stage = DryRunStage(simulator=fake_simulator)
        stage.start()
        stage.execute(price_item_ok)
        assert stage.last_result is not None
        assert stage.last_result["simulated_response"] == {}


# ---------------------------------------------------------------------------
# 2. DiffCalculator 单测
# ---------------------------------------------------------------------------


class TestDiffCalculator:
    def test_empty_diff_when_identical(self) -> None:
        before = {"a": 1, "b": "x"}
        after = {"a": 1, "b": "x"}
        d = DiffCalculator().diff(before, after)
        assert d.change_count == 0
        assert d.changed == {}
        assert d.added == {}
        assert d.removed == {}

    def test_changed_field(self) -> None:
        before = {"a": 1, "b": "x"}
        after = {"a": 2, "b": "x"}
        d = DiffCalculator().diff(before, after)
        assert "a" in d.changed
        assert d.changed["a"] == (1, 2)
        assert d.change_count == 1

    def test_added_field(self) -> None:
        before = {"a": 1}
        after = {"a": 1, "b": "y"}
        d = DiffCalculator().diff(before, after)
        assert d.added == {"b": "y"}
        assert d.change_count == 1

    def test_removed_field(self) -> None:
        before = {"a": 1, "b": "x"}
        after = {"a": 1}
        d = DiffCalculator().diff(before, after)
        assert d.removed == {"b": "x"}
        assert d.change_count == 1

    def test_ignore_keys(self) -> None:
        before = {"a": 1, "ts": "x"}
        after = {"a": 1, "ts": "y"}
        d = DiffCalculator(ignore_keys={"ts"}).diff(before, after)
        assert d.change_count == 0

    def test_numeric_tolerance(self) -> None:
        d = DiffCalculator(numeric_tolerance=0.1).diff(
            {"price": 100.00}, {"price": 100.05}
        )
        assert d.change_count == 0
        d2 = DiffCalculator(numeric_tolerance=0.01).diff(
            {"price": 100.00}, {"price": 100.05}
        )
        assert d2.change_count == 1

    def test_critical_field_is_warn(self) -> None:
        d = DiffCalculator().diff({"unit_price": 100.0}, {"unit_price": 120.0})
        assert d.diffs[0].severity == Severity.WARN

    def test_non_critical_field_is_info(self) -> None:
        d = DiffCalculator().diff({"name": "x"}, {"name": "y"})
        assert d.diffs[0].severity == Severity.INFO

    def test_bool_diff(self) -> None:
        d = DiffCalculator().diff({"active": True}, {"active": False})
        assert d.change_count == 1
        assert d.changed["active"] == (True, False)

    def test_to_dict_roundtrip(self) -> None:
        d = DiffCalculator().diff(
            {"a": 1, "b": "x"}, {"a": 2, "b": "y", "c": "z"}
        )
        dct = d.to_dict()
        assert dct["change_count"] == 3
        assert dct["changed"]["a"] == {"before": 1, "after": 2}
        assert dct["added"]["c"] == "z"
        assert len(dct["diffs"]) == 3


# ---------------------------------------------------------------------------
# 3. RollbackPlanner 单测
# ---------------------------------------------------------------------------


class TestRollbackPlanner:
    def test_price_unit_price_change(self, price_item_ok) -> None:
        diff = DiffSummary(changed={"unit_price": (100.0, 120.0)})
        plan = RollbackPlanner().plan(price_item_ok, diff)
        assert not plan.is_empty
        kinds = [s.kind for s in plan.steps]
        assert RollbackKind.REVERT_TO_PREVIOUS in kinds
        # 关键字段应包含 unit_price
        assert any("unit_price" in s.target for s in plan.steps)
        # 任何 diff 都追加 RECONFIRM_REVIEW
        assert RollbackKind.RECONFIRM_REVIEW in kinds

    def test_price_new_item_disabled(self, price_item_new_with_no_existing) -> None:
        diff = DiffSummary(added={"item_code": "NEW_ITEM"})
        plan = RollbackPlanner().plan(price_item_new_with_no_existing, diff)
        kinds = [s.kind for s in plan.steps]
        assert RollbackKind.DISABLE_NEW_ITEM in kinds

    def test_price_removed_item_recreate(self, price_item_ok) -> None:
        diff = DiffSummary(removed={"item_code": "ABDOMEN_US"})
        plan = RollbackPlanner().plan(price_item_ok, diff)
        kinds = [s.kind for s in plan.steps]
        assert RollbackKind.RECREATE_DELETED_ITEM in kinds

    def test_mapping_insurance_code_revert(self, mapping_item_ok) -> None:
        diff = DiffSummary(changed={"insurance_code": ("X", "Y")})
        plan = RollbackPlanner().plan(mapping_item_ok, diff)
        assert any(s.kind == RollbackKind.REVERT_TO_PREVIOUS for s in plan.steps)
        assert any("insurance_code" in s.target for s in plan.steps)

    def test_mapping_review_missing(self, mapping_item_ok) -> None:
        diff = DiffSummary(removed={"last_reviewed_at": "2026-08-01"})
        plan = RollbackPlanner().plan(mapping_item_ok, diff)
        assert any(
            s.kind == RollbackKind.RECONFIRM_REVIEW and "last_reviewed_at" in s.target
            for s in plan.steps
        )

    def test_interface_schema_hash_revert(self, interface_item_ok) -> None:
        diff = DiffSummary(changed={"schema_hash": ("OLD", "NEW")})
        plan = RollbackPlanner().plan(interface_item_ok, diff)
        assert any(
            s.kind == RollbackKind.REVERT_TO_PREVIOUS and "schema_hash" in s.target
            for s in plan.steps
        )

    def test_interface_endpoint_revert(self, interface_item_ok) -> None:
        diff = DiffSummary(changed={"endpoint": ("OLD", "NEW")})
        plan = RollbackPlanner().plan(interface_item_ok, diff)
        assert any(
            s.kind == RollbackKind.REVERT_TO_PREVIOUS and "endpoint" in s.target
            for s in plan.steps
        )

    def test_bundle_items_change(self, bundle_item_ok) -> None:
        diff = DiffSummary(changed={"items": (["a"], ["b"])})
        plan = RollbackPlanner().plan(bundle_item_ok, diff)
        assert any(
            s.kind == RollbackKind.REVERT_TO_PREVIOUS and "items" in s.target
            for s in plan.steps
        )

    def test_no_diff_yields_backup_fallback(self, price_item_ok) -> None:
        plan = RollbackPlanner().plan(price_item_ok, DiffSummary())
        assert any(s.kind == RollbackKind.RESTORE_FROM_BACKUP for s in plan.steps)

    def test_plan_to_text(self, price_item_ok) -> None:
        diff = DiffSummary(changed={"unit_price": (100.0, 120.0)})
        plan = RollbackPlanner().plan(price_item_ok, diff)
        text = plan.to_text()
        assert "[1]" in text
        assert "REVERT_TO_PREVIOUS" in text


# ---------------------------------------------------------------------------
# 4. DryRunStage 深度版 —— happy path
# ---------------------------------------------------------------------------


class TestDryRunStageDeepHappyPath:
    def test_price_change_yields_unit_price_diff(
        self, price_item_changed_unit_price, existing_price_in_stub
    ) -> None:
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True, large_diff_threshold=999)
        stage.start()
        stage.execute(price_item_changed_unit_price)
        result = stage.last_dry_run
        assert result is not None
        assert result.qualified_name == "PRICE.OUTPATIENT.ABDOMEN_US"
        assert result.success is True
        assert result.large_diff is False
        assert result.cached is False
        # diff 含 unit_price changed
        assert "unit_price" in result.diff_summary["changed"]
        unit_price_diff = result.diff_summary["changed"]["unit_price"]
        assert unit_price_diff["before"] == 100.0
        assert unit_price_diff["after"] == 135.0
        # 回滚步骤含 REVERT_TO_PREVIOUS unit_price
        kinds = [s["kind"] for s in result.rollback_plan]
        assert "REVERT_TO_PREVIOUS" in kinds
        assert any("unit_price" in s["target"] for s in result.rollback_plan)
        # stub 被调用一次
        assert fetcher.fetch_price_calls == ["ABDOMEN_US"]

    def test_price_new_item_yields_added(
        self, price_item_new_with_no_existing
    ) -> None:
        fetcher = _FakeFetcher(price={})  # stub 找不到
        stage = DryRunStage(fetcher=fetcher, enable_stub=True)
        stage.start()
        stage.execute(price_item_new_with_no_existing)
        result = stage.last_dry_run
        assert result is not None
        # 新增项 → simulated_response 为空 dict(默认)
        # 本地 payload vs 空 → 全部字段都是 added
        assert "item_code" in result.diff_summary["added"]
        # rollback 包含 DISABLE_NEW_ITEM
        kinds = [s["kind"] for s in result.rollback_plan]
        assert "DISABLE_NEW_ITEM" in kinds

    def test_mapping_no_change(
        self, mapping_item_ok, existing_mapping_in_stub
    ) -> None:
        fetcher = _FakeFetcher(mapping={"ABDOMEN_US": existing_mapping_in_stub})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True)
        stage.start()
        stage.execute(mapping_item_ok)
        result = stage.last_dry_run
        assert result is not None
        # local payload 与 stub 字段一致 → diff_count == 0
        assert result.diff_summary["change_count"] == 0
        # 无 diff → 仍有备份占位回滚
        kinds = [s["kind"] for s in result.rollback_plan]
        assert "RESTORE_FROM_BACKUP" in kinds

    def test_interface_uses_verify_interface(self, interface_item_ok) -> None:
        existing = {
            "interface_id": "EXAMPLE_IF_HIS_PRICE",
            "endpoint": "https://example.local/api/v1/price-items",
            "schema_hash": "EXAMPLE_HASH_PRICE_001",
            "vendor": "EXAMPLE_VENDOR_A",
            "owner": "it-ops",
            "last_verified_at": "2026-08-01",
        }
        fetcher = _FakeFetcher(interface={"EXAMPLE_IF_HIS_PRICE": existing})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True)
        stage.start()
        stage.execute(interface_item_ok)
        assert fetcher.verify_interface_calls == ["EXAMPLE_IF_HIS_PRICE"]
        assert stage.last_dry_run.success is True

    def test_default_event_id_is_uuid(self, price_item_ok) -> None:
        fetcher = _FakeFetcher(price={})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True)
        stage.start()
        stage.execute(price_item_ok)
        eid = stage.last_dry_run.event_id
        assert len(eid) >= 32  # uuid4 字符串
        assert "-" in eid

    def test_explicit_event_id_is_used(
        self, price_item_ok, existing_price_in_stub
    ) -> None:
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher, enable_stub=True, event_id="fixed-evt-1"
        )
        stage.start()
        stage.execute(price_item_ok)
        assert stage.last_dry_run.event_id == "fixed-evt-1"


# ---------------------------------------------------------------------------
# 5. 大差异判定
# ---------------------------------------------------------------------------


class TestLargeDiff:
    def test_large_diff_flagged_but_not_raised(
        self, price_item_ok, existing_price_in_stub
    ) -> None:
        # 故意构造大 diff:把有效日期 + 名称 + 价 + 来源全改了 → 4 个字段
        # 加 1 个新字段 → 5 个 changed (== threshold)
        item = ConfigItem(
            qualified_name="PRICE.OUTPATIENT.ABDOMEN_US",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={
                "item_code": "ABDOMEN_US",
                "name": "腹部超声(新)",
                "unit_price": 200.0,
                "effective_from": "2026-06-01",
                "effective_to": "2026-12-31",
                "source": "HIS_EXTERNAL",
                "category": "检查",  # 新字段
            },
        )
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher, enable_stub=True, large_diff_threshold=3
        )
        stage.start()
        stage.execute(item)
        result = stage.last_dry_run
        assert result is not None
        assert result.large_diff is True
        assert result.success is False
        assert "diff 过大" in (result.failure_reason or "")

    def test_large_diff_with_fail_raises(
        self, price_item_ok, existing_price_in_stub
    ) -> None:
        item = ConfigItem(
            qualified_name="PRICE.OUTPATIENT.ABDOMEN_US",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={
                "item_code": "ABDOMEN_US",
                "name": "腹部超声(新)",
                "unit_price": 200.0,
                "effective_from": "2026-06-01",
                "effective_to": "2026-12-31",
                "source": "HIS_EXTERNAL",
                "category": "检查",
            },
        )
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher,
            enable_stub=True,
            large_diff_threshold=3,
            fail_on_large_diff=True,
        )
        stage.start()
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.execute(item)
        # FFDC 五字段
        err = exc_info.value
        assert err.error_code == ErrorCode.DRYRUN_DIFF_TOO_LARGE
        assert "qualified_name" in err.properties
        assert "diff_summary" in err.properties
        assert err.properties["change_count"] >= 4

    def test_within_threshold_no_large_diff(
        self, price_item_changed_unit_price, existing_price_in_stub
    ) -> None:
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher, enable_stub=True, large_diff_threshold=10
        )
        stage.start()
        stage.execute(price_item_changed_unit_price)
        result = stage.last_dry_run
        assert result.large_diff is False
        assert result.success is True


# ---------------------------------------------------------------------------
# 6. 异常路径 + FFDC
# ---------------------------------------------------------------------------


class TestErrorPaths:
    def test_fetcher_exception_becomes_config_change_exception(
        self, price_item_ok
    ) -> None:
        stage = DryRunStage(fetcher=_ExplodingFetcher(), enable_stub=True)
        stage.start()
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.execute(price_item_ok)
        err = exc_info.value
        assert err.error_code == ErrorCode.DRYRUN_FETCH_FAILED
        # FFDC 五字段(to_ffdc_dict 暴露 camelCase 字段)
        ffdc = err.to_ffdc_dict()
        assert ffdc["reportedClassName"]
        assert ffdc["reportedActionDescription"]
        assert ffdc["reportedCausedBy"] is not None
        assert "qualified_name" in ffdc["relatedProperties"]
        assert ffdc["caught"] is not None

    def test_no_fetcher_no_stub_yields_empty_diff(self, price_item_ok) -> None:
        """未注入 fetcher → 不走 stub 拉取,simulated_response 为空 dict。"""
        stage = DryRunStage()  # 显式不传 fetcher
        stage.start()
        stage.execute(price_item_ok)
        result = stage.last_dry_run
        assert result is not None
        assert result.simulated_response == {}
        # local payload vs {} → 全部 added
        assert result.diff_summary["change_count"] >= 1

    def test_result_to_dict_roundtrip(self, price_item_ok) -> None:
        fetcher = _FakeFetcher(price={})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True)
        stage.start()
        stage.execute(price_item_ok)
        result = stage.last_dry_run
        d = result.to_dict()
        assert d["qualified_name"] == result.qualified_name
        assert d["event_id"] == result.event_id
        assert d["success"] == result.success
        assert d["rollback_plan"] == result.rollback_plan


# ---------------------------------------------------------------------------
# 7. 持久化 + 幂等
# ---------------------------------------------------------------------------


class _InMemoryDryRunBackend:
    """最小化的 SQLAlchemy session-like 替身,只暴露 query / add / commit /
    rollback / close;走 SQLAlchemy ORM。"""

    def __init__(self) -> None:
        import sqlalchemy as sa
        from sqlalchemy.orm import sessionmaker

        self.engine = sa.create_engine("sqlite:///:memory:")
        # 导入 Base 与 DryRunORM
        from his_config_governance.persistence.database import set_db_url
        from his_config_governance.persistence.models import Base, DryRunORM

        set_db_url("sqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.Session = sessionmaker(bind=self.engine, autoflush=False, expire_on_commit=False)

    def __call__(self) -> Any:
        return self.Session()


@pytest.fixture
def session_factory():
    backend = _InMemoryDryRunBackend()
    yield backend
    # teardown:drop tables
    from his_config_governance.persistence.models import Base

    Base.metadata.drop_all(backend.engine)


class TestPersistenceAndIdempotency:
    def test_persist_writes_row(
        self, price_item_changed_unit_price, existing_price_in_stub, session_factory
    ) -> None:
        from his_config_governance.persistence.models import DryRunORM

        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher,
            enable_stub=True,
            enable_persist=True,
            session_factory=session_factory,
        )
        stage.start()
        stage.execute(price_item_changed_unit_price)
        # 落库
        with session_factory() as s:
            rows = s.query(DryRunORM).all()
            assert len(rows) == 1
            row = rows[0]
            assert row.qualified_name == "PRICE.OUTPATIENT.ABDOMEN_US"
            assert "unit_price" in row.diff_summary["changed"]
            plan = json.loads(row.rollback_plan)
            assert isinstance(plan, list)
            assert any(s["kind"] == "REVERT_TO_PREVIOUS" for s in plan)

    def test_idempotency_second_call_does_not_fetch(
        self, price_item_changed_unit_price, existing_price_in_stub, session_factory
    ) -> None:
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher,
            enable_stub=True,
            enable_persist=True,
            session_factory=session_factory,
            event_id="evt-dup-1",
        )
        stage.start()
        # 第一次
        stage.execute(price_item_changed_unit_price)
        assert fetcher.fetch_price_calls == ["ABDOMEN_US"]
        # 第二次
        stage.execute(price_item_changed_unit_price)
        # 不应再调用 fetcher
        assert fetcher.fetch_price_calls == ["ABDOMEN_US"]
        # 第二次结果 cached=True
        assert stage.last_dry_run.cached is True

    def test_persist_failure_raises(
        self, price_item_ok, existing_price_in_stub
    ) -> None:
        """session_factory 抛异常 → ConfigChangeException(AUDIT_WRITE_FAILED)。"""

        def broken_factory() -> Any:
            raise RuntimeError("db connection lost")

        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(
            fetcher=fetcher,
            enable_stub=True,
            enable_persist=True,
            session_factory=broken_factory,
        )
        stage.start()
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.execute(price_item_ok)
        err = exc_info.value
        assert err.error_code == ErrorCode.AUDIT_WRITE_FAILED
        assert err.properties["table"] == "dry_runs"
        assert "qualified_name" in err.properties
        assert "event_id" in err.properties


# ---------------------------------------------------------------------------
# 8. 生命周期 + 边界
# ---------------------------------------------------------------------------


class TestLifecycleAndEdges:
    def test_execute_without_start_raises(self, price_item_ok) -> None:
        stage = DryRunStage()
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.execute(price_item_ok)
        assert exc_info.value.error_code == ErrorCode.INTERNAL_ERROR
        assert exc_info.value.properties.get("reason") == "not_started"

    def test_double_start_idempotent(self, price_item_ok) -> None:
        stage = DryRunStage()
        stage.start()
        stage.start()  # 二次 start → 不抛
        stage.execute(price_item_ok)
        assert stage.last_result is not None

    def test_disconnect_then_execute_raises(self, price_item_ok) -> None:
        stage = DryRunStage()
        stage.start()
        stage.disconnect()
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.execute(price_item_ok)
        assert exc_info.value.error_code == ErrorCode.INTERNAL_ERROR
        # 深度版:disconnect 重置 _started 标志 → execute 走 not_started 路径
        # (而非骨架版的 already_disconnected)以便 engine_host refresh 流程重置。
        assert exc_info.value.properties.get("reason") == "not_started"

    def test_disconnect_then_start_allows_execute(
        self, price_item_ok, existing_price_in_stub
    ) -> None:
        """热刷新场景:disconnect → start → execute 不抛;模拟 engine_host.refresh。"""
        fetcher = _FakeFetcher(price={"ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True, large_diff_threshold=999)
        stage.start()
        stage.disconnect()
        # 再次 start → 深度版热重载
        stage.start()
        # execute 不应再抛
        stage.execute(price_item_ok)
        assert stage.last_dry_run is not None
        assert stage.last_dry_run.success is True

    def test_large_diff_threshold_zero(self, price_item_ok) -> None:
        # threshold=0 → 任一 diff 都算大差异
        fetcher = _FakeFetcher(price={})  # miss → 本地 payload 全部 added
        stage = DryRunStage(
            fetcher=fetcher, enable_stub=True, large_diff_threshold=0
        )
        stage.start()
        stage.execute(price_item_ok)
        assert stage.last_dry_run.large_diff is True

    def test_qualified_name_used_as_fallback_lookup_key(
        self, price_item_ok, existing_price_in_stub
    ) -> None:
        """当 payload 没 item_code,退到 qualified_name。"""
        item = ConfigItem(
            qualified_name="PRICE.OUTPATIENT.ABDOMEN_US",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={
                # 故意不提供 item_code
                "name": "腹部超声",
                "unit_price": 120.0,
                "effective_from": "2026-01-01",
                "source": "HIS_INTERNAL",
            },
        )
        fetcher = _FakeFetcher(price={"PRICE.OUTPATIENT.ABDOMEN_US": existing_price_in_stub})
        stage = DryRunStage(fetcher=fetcher, enable_stub=True)
        stage.start()
        stage.execute(item)
        # 退到 qualified_name 作为 lookup key
        assert fetcher.fetch_price_calls == ["PRICE.OUTPATIENT.ABDOMEN_US"]


# ---------------------------------------------------------------------------
# 9. DryRunResult 数据类 + 序列化
# ---------------------------------------------------------------------------


class TestDryRunResultDataclass:
    def test_default_serialization(self) -> None:
        r = DryRunResult(
            qualified_name="PRICE.X",
            event_id="evt-1",
            simulated_response={"a": 1},
            diff_summary={"change_count": 0},
            rollback_plan=[],
        )
        d = r.to_dict()
        assert d["qualified_name"] == "PRICE.X"
        assert d["event_id"] == "evt-1"
        assert d["success"] is True
        assert d["large_diff"] is False
        assert d["cached"] is False
        assert d["created_at"]  # 自动填

    def test_explicit_created_at(self) -> None:
        r = DryRunResult(
            qualified_name="PRICE.X",
            event_id="evt-1",
            simulated_response={},
            diff_summary={},
            rollback_plan=[],
            created_at="2026-08-14T00:00:00+00:00",
        )
        assert r.created_at == "2026-08-14T00:00:00+00:00"
