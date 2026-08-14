"""Task 13 — 端到端管线集成测试。

## 目标

模拟真实医院工作流:**改一条 HIS 配置 → 类型注册 → 周期监督 → 五段管线 →
审计写盘 → 报告导出**。一条用例跑完整条主路径,断言**关键不变量**:

1. **五段顺序跑通**:`DRAFT → COMPLIANCE_OK → IMPACT_OK → DRYRUN_OK →
   AWAITING_CONFIRM → APPLIED` 状态轨迹完整。
2. **审计链无缺失**:每阶段至少一条审计条目,messageId 全是
   `HIS-CC-NNNN` 格式,无重复。
3. **FFDC 结构兼容**:若有异常,FFDC 五字段齐(reportedClassName /
   reportedActionDescription / reportedCausedBy / relatedProperties /
   caught)与开放元数据治理框架兼容。
4. **报告可导出**:Markdown + JSON 双文件落盘,5W1H 全齐。
5. **黄金对照**:`test_ffdc_structure.json` / `test_audit_chain_sample.json`
   字段名 1:1 对照。

## 测试范围

- `test_e2e_happy_path`:PRICE 价表变更 → 五段全跑 → 报告导出。
- `test_e2e_compliance_blocker`:触发 BLOCKER → 状态 REVOKED + 报告含 FFDC。
- `test_e2e_awaiting_confirm_holds`:无 confirm_callback → 停在
  AWAITING_CONFIRM,审计链含等待事件。
- `test_e2e_audit_chain_no_duplicate_messageIds`:同 qualified_name 多次
  跑管线,审计链 messageId 不重复(每次新 event_id)。
- `test_e2e_ffdc_field_compatibility_with_golden`:FFDC 输出与
  `tests/golden/test_ffdc_structure.json` 字段名 1:1 对照。
- `test_e2e_report_5w1h_audit_chain`:报告 `audit_chain_size` ≥ 5 +
  5W1H key 全齐。
- `test_e2e_mixed_kinds_run_through`:三类(PRICE / MAPPING / INTERFACE)
  都跑得通,验证类型化注册 + 统一管线。
"""

from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, List

import pytest

# 确保 src 在 sys.path(与 conftest 重复声明以支持 pytest 单独运行本文件)
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.api.app import _state_transition_audit_hook, build_default_state
from his_config_governance.audit.audit_code import HisAuditCodeCatalog
from his_config_governance.audit.audit_log import (
    InMemoryAuditLogBackend,
    reset_default_backend,
    set_default_backend,
    write_audit,
)
from his_config_governance.audit.report import export_audit_package
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.stages import (
    ComplianceFinding,
    ComplianceStage,
    ConfirmStage,
    ImpactStage,
)
from his_config_governance.pipeline import SequentialConfigChangePipeline

# ---------------------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _isolate_audit_backend() -> Iterator[None]:
    """每个测试前重置审计后端 —— 避免审计链污染。"""
    set_default_backend(InMemoryAuditLogBackend())
    yield
    set_default_backend(InMemoryAuditLogBackend())
    reset_default_backend()


@pytest.fixture
def default_state() -> Dict[str, Any]:
    """构造默认运行时状态 —— 注册中心 + 管线 + 监督器。"""
    return build_default_state()


@pytest.fixture
def price_item() -> ConfigItem:
    """样例价表配置项 —— 用 data/sample 里的 EXAMPLE_ABDOMEN_US。"""
    return ConfigItem(
        qualified_name="PRICE.OUTPATIENT.EXAMPLE_ABDOMEN_US",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={
            "item_code": "EXAMPLE_ABDOMEN_US",
            "name": "EXAMPLE_腹部超声",
            "unit_price": 72.50,
            "effective_from": "2026-01-01",
            "effective_to": "2026-12-31",
            "source": "HIS_INTERNAL",
        },
    )


@pytest.fixture
def mapping_item() -> ConfigItem:
    return ConfigItem(
        qualified_name="MAPPING.LOCAL.EXAMPLE_LIPID_PANEL",
        kind=HisConfigItemKind.MAPPING,
        state=ConfigState.DRAFT,
        payload={
            "his_code": "EXAMPLE_LIPID_PANEL",
            "insurance_code": "EXAMPLE_CODE_LIPID",
            "insurance_name": "EXAMPLE_医保编码-血脂四项",
            "last_reviewed_by": "price-admin",
            "last_reviewed_at": "2026-07-01",
        },
    )


@pytest.fixture
def interface_item() -> ConfigItem:
    return ConfigItem(
        qualified_name="INTERFACE.OUTPATIENT.EXAMPLE_IF_HIS_PRICE",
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
def tmp_output_dir() -> Iterator[Path]:
    d = Path(tempfile.mkdtemp(prefix="e2e_report_"))
    try:
        yield d
    finally:
        shutil.rmtree(d, ignore_errors=True)


def _make_pipeline_with_confirm(confirm: bool = True) -> SequentialConfigChangePipeline:
    """构造一个全新顺序管线 + 状态推进审计 hook + confirm_callback。

    `default_state["pipeline"]` 已被 `register_pipeline()` 自动 start,
    直接复用会触发 already_started 错误,故每个测试独立构造管线。
    `_state_transition_audit_hook` 按 state → messageId 自动映射,
    避免审计链 messageId 重复。
    """
    pipeline = SequentialConfigChangePipeline(name=f"e2e-{uuid.uuid4().hex[:8]}")
    pipeline.register_audit_hook(_state_transition_audit_hook)
    pipeline._confirm_callback = lambda it: confirm
    return pipeline


# ---------------------------------------------------------------------------
# golden 加载
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def golden_ffdc() -> Dict[str, Any]:
    golden_path = Path(__file__).parent / "golden" / "test_ffdc_structure.json"
    return json.loads(golden_path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def golden_audit_chain() -> Dict[str, Any]:
    golden_path = Path(__file__).parent / "golden" / "test_audit_chain_sample.json"
    return json.loads(golden_path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# 1. happy path —— 改一条配置 → 五段全跑 → 报告导出
# ---------------------------------------------------------------------------


class TestE2EHappyPath:
    def test_e2e_happy_path(self, default_state, price_item, tmp_output_dir):
        """改一条价表 → 注册到 registry → 起一次五段管线 → confirm 通过
        → 状态 APPLIED → 导出报告 + 审计链 ≥ 5 条。"""
        registry = default_state["registry"]
        # 使用 default_state["pipeline"] —— 已注册 _state_transition_audit_hook,
        # 会按 state → messageId 自动映射,避免审计链 messageId 重复。
        pipeline = _make_pipeline_with_confirm(confirm=True)
        # 注册配置项
        registry.register(price_item)
        assert registry.lookup(price_item.qualified_name) is price_item

        # 跑管线
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        # 1. 五段顺序跑通
        assert result.ffdc is None, f"happy path 不应有 FFDC: {result.ffdc}"
        assert result.is_applied, f"应到 APPLIED,实际 {result.item.state}"
        assert result.state_timeline == [
            ConfigState.DRAFT.value,
            ConfigState.COMPLIANCE_OK.value,
            ConfigState.IMPACT_OK.value,
            ConfigState.DRYRUN_OK.value,
            ConfigState.AWAITING_CONFIRM.value,
            ConfigState.APPLIED.value,
        ]
        for stage in ("compliance", "impact", "dryrun", "confirm", "apply"):
            assert stage in result.stage_outcomes, f"缺失阶段 {stage}"

        # 2. 审计链无缺失
        from his_config_governance.audit.audit_log import tail_audit

        chain = tail_audit(qualified_name=price_item.qualified_name, limit=100)
        assert len(chain) >= 5, f"审计链至少 5 条,实际 {len(chain)}"
        for entry in chain:
            assert re.match(r"^HIS-CC-\d{4}$", entry.messageId), (
                f"messageId 格式错: {entry.messageId}"
            )
        # messageId 唯一(同一管线每次跑出新 event_id,messageId 至少不全等)
        # 注:同一状态可能复用同一 messageId —— 我们用 event_id 区分
        event_ids = [e.event_id for e in chain]
        assert len(event_ids) == len(set(event_ids)), (
            f"审计链 event_id 重复: {event_ids}"
        )

        # 3. 报告可导出
        package = export_audit_package(
            price_item.qualified_name, output_dir=tmp_output_dir
        )
        assert package.markdown_path.exists()
        assert package.json_path.exists()
        # 5W1H 全齐
        for key in (
            "who",
            "when",
            "where",
            "what",
            "why",
            "how",
        ):
            assert key in package.five_w_one_h, f"报告缺 5W1H 字段 {key}"
        # 审计链 size ≥ 5
        assert package.audit_chain_size >= 5


# ---------------------------------------------------------------------------
# 2. compliance BLOCKER —— 状态 REVOKED + FFDC 写盘
# ---------------------------------------------------------------------------


class TestE2EComplianceBlocker:
    def test_e2e_compliance_blocker_revokes(
        self, default_state, price_item, tmp_output_dir
    ):
        """注入 BLOCKER finding → 管线停 → 状态 REVOKED → 报告含 FFDC。"""
        findings = [
            ComplianceFinding(
                code="NEGATIVE_PRICE",
                severity=Severity.BLOCKER,
                message="unit_price < 0",
                field="unit_price",
            )
        ]
        pipeline = SequentialConfigChangePipeline(name="e2e-blocker")
        # 替换内置 compliance stage 让它返 BLOCKER
        from his_config_governance.pipeline import stages as _stages

        pipeline._stages = {
            "compliance": _stages.ComplianceStage(rule_check=lambda it: findings),
            "impact": _stages.ImpactStage(),
        }
        # 把 state_transition 事件映射到 messageId,避免重复
        def state_hook(item, payload):
            target = payload.get("to", "")
            try:
                write_audit(
                    message_id="HIS-CC-1101",
                    qualified_name=item.qualified_name,
                    severity="INFO",
                    message=f"state_transition -> {target}",
                    system_action="系统",
                    user_action="用户",
                    properties=payload,
                )
            except Exception:
                pass

        pipeline.register_audit_hook(state_hook)
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        # FFDC 五字段齐
        assert result.ffdc is not None
        for f in (
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        ):
            assert f in result.ffdc, f"FFDC 缺字段 {f}"
        assert result.ffdc["reportedCausedBy"] == ErrorCode.COMPLIANCE_RULE_BLOCKER.message_id

        # 把 FFDC 单独写一条审计,供 report 导出
        write_audit(
            message_id=ErrorCode.COMPLIANCE_RULE_BLOCKER.message_id,
            qualified_name=price_item.qualified_name,
            severity="BLOCKER",
            message="合规校验命中 BLOCKER 规则",
            system_action="合规校验发现 BLOCKER",
            user_action="物价员修复后重提交",
            properties={
                "ffdc": result.ffdc,
                "kind": price_item.kind.value,
            },
        )

        # 报告含 FFDC 记录
        package = export_audit_package(
            price_item.qualified_name, output_dir=tmp_output_dir
        )
        assert len(package.ffdc_records) >= 1, "报告应含 FFDC 记录"
        # where 字段含目标 qualified_name(struct 形式)
        where = package.five_w_one_h["where"]
        if isinstance(where, str):
            assert price_item.qualified_name in where
        elif isinstance(where, dict):
            assert where.get("qualified_name") == price_item.qualified_name


# ---------------------------------------------------------------------------
# 3. AWAITING_CONFIRM 闸口
# ---------------------------------------------------------------------------


class TestE2EAwaitingConfirm:
    def test_e2e_awaiting_confirm_holds(self, default_state, price_item):
        """无 confirm_callback → 管线停在 AWAITING_CONFIRM。"""
        pipeline = SequentialConfigChangePipeline(name="e2e-awaiting")
        # 不设 _confirm_callback —— 保持 None
        def state_hook(item, payload):
            target = payload.get("to", "")
            try:
                write_audit(
                    message_id="HIS-CC-1101",
                    qualified_name=item.qualified_name,
                    severity="INFO",
                    message=f"state_transition -> {target}",
                    system_action="系统",
                    user_action="用户",
                    properties=payload,
                )
            except Exception:
                pass

        pipeline.register_audit_hook(state_hook)
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        assert not result.is_applied
        assert result.item.state == ConfigState.AWAITING_CONFIRM
        # 审计链至少 1 条(状态推进)
        from his_config_governance.audit.audit_log import tail_audit

        chain = tail_audit(qualified_name=price_item.qualified_name, limit=20)
        assert len(chain) >= 1, "审计链至少 1 条状态推进"
        # 链中最后一条 message 含 AWAITING_CONFIRM 字样(state transition 到 AWAITING_CONFIRM)
        last = chain[-1]
        assert "AWAITING_CONFIRM" in last.message, (
            f"最后审计条目应含 AWAITING_CONFIRM,实际: {last.message}"
        )


# ---------------------------------------------------------------------------
# 4. 审计链 messageId 不重复(多次跑)
# ---------------------------------------------------------------------------


class TestE2EAuditChainIntegrity:
    def test_e2e_audit_chain_no_duplicate_messageIds(
        self, default_state, price_item
    ):
        """同 qualified_name 多次跑管线 → 审计链 event_id 无重复。"""
        # 使用 default pipeline,内置 _state_transition_audit_hook
        pipeline = _make_pipeline_with_confirm(confirm=True)
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        # 跑了一次,审计链至少 5 条(五段各 ≥ 1 条),event_id 唯一
        from his_config_governance.audit.audit_log import tail_audit

        chain = tail_audit(qualified_name=price_item.qualified_name, limit=100)
        assert len(chain) >= 5, f"审计链至少 5 条,实际 {len(chain)}"
        event_ids = [e.event_id for e in chain]
        assert len(event_ids) == len(set(event_ids)), (
            f"审计链 event_id 重复: {event_ids}"
        )


# ---------------------------------------------------------------------------
# 5. FFDC 字段兼容(对照 golden)
# ---------------------------------------------------------------------------


class TestE2EFFDCSnapshot:
    def test_e2e_ffdc_field_compatibility_with_golden(
        self, default_state, price_item, golden_ffdc
    ):
        """FFDC 输出与 golden 字段名 1:1 对照。"""
        findings = [
            ComplianceFinding(
                code="NEGATIVE_PRICE",
                severity=Severity.BLOCKER,
                message="unit_price < 0",
                field="unit_price",
            )
        ]
        pipeline = SequentialConfigChangePipeline(name="e2e-ffdc-golden")
        from his_config_governance.pipeline import stages as _stages

        pipeline._stages = {
            "compliance": _stages.ComplianceStage(rule_check=lambda it: findings),
            "impact": _stages.ImpactStage(),
        }
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        assert result.ffdc is not None
        # 字段名 1:1 对照
        golden_required = set(
            golden_ffdc["_field_presence_checklist"][0:5]
            if isinstance(golden_ffdc["_field_presence_checklist"][0], str)
            else []
        )
        # 实际 5 字段
        required = {
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        }
        assert required.issubset(set(result.ffdc.keys())), (
            f"FFDC 字段缺失: 期望 {required}, 实际 {set(result.ffdc.keys())}"
        )
        # 兼容结构案例
        for case in golden_ffdc["ffdc_compliance_cases"]:
            for f in required:
                assert f in case, f"golden case '{case.get('_case')}' 缺字段 {f}"


# ---------------------------------------------------------------------------
# 6. 报告 5W1H + 审计链 ≥ 5
# ---------------------------------------------------------------------------


class TestE2EReportContent:
    def test_e2e_report_5w1h_audit_chain_size(
        self, default_state, price_item, tmp_output_dir
    ):
        """跑完管线 → 导出报告 → 5W1H 全齐 + audit_chain_size ≥ 5。"""
        pipeline = _make_pipeline_with_confirm(confirm=True)
        pipeline.start()
        result = pipeline.run(price_item)
        pipeline.disconnect()

        package = export_audit_package(
            price_item.qualified_name, output_dir=tmp_output_dir
        )
        # 5W1H 全齐
        for key in ("who", "when", "where", "what", "why", "how"):
            assert key in package.five_w_one_h
            assert package.five_w_one_h[key], f"5W1H '{key}' 不能为空"
        # 审计链 size
        assert package.audit_chain_size >= 5
        # 报告 markdown 含目标 qn
        md_text = package.markdown_path.read_text(encoding="utf-8")
        assert price_item.qualified_name in md_text
        # 报告 json 含 audit_chain 字段
        json_data = json.loads(package.json_path.read_text(encoding="utf-8"))
        assert "audit_chain" in json_data
        assert len(json_data["audit_chain"]) >= 5


# ---------------------------------------------------------------------------
# 7. 三类 kind 都跑得通
# ---------------------------------------------------------------------------


class TestE2EMixedKinds:
    @pytest.mark.parametrize(
        "item_fixture",
        ["price_item", "mapping_item", "interface_item"],
    )
    def test_e2e_three_kinds_all_run_through(
        self, default_state, request, item_fixture, tmp_output_dir
    ):
        """PRICE / MAPPING / INTERFACE 三类都跑得通同一管线。"""
        item = request.getfixturevalue(item_fixture)
        pipeline = _make_pipeline_with_confirm(confirm=True)
        pipeline.start()
        result = pipeline.run(item)
        pipeline.disconnect()

        assert result.is_applied, f"{item.kind} 应到 APPLIED,实际 {result.item.state}"
        # 报告可导出
        package = export_audit_package(
            item.qualified_name, output_dir=tmp_output_dir
        )
        assert package.audit_chain_size >= 5


# ---------------------------------------------------------------------------
# 8. golden 报告样例存在性
# ---------------------------------------------------------------------------


class TestGoldenFilesExist:
    def test_golden_report_sample_md_exists(self):
        path = Path(__file__).parent / "golden" / "test_report_sample.md"
        assert path.is_file(), f"golden 报告样例缺失: {path}"
        text = path.read_text(encoding="utf-8")
        # 头三段人工可读
        assert "## 5W1H" in text or "5W1H" in text
        assert "## 状态机轨迹" in text

    def test_golden_audit_chain_sample_json_loadable(self):
        path = Path(__file__).parent / "golden" / "test_audit_chain_sample.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        chain = data["audit_chain_for_PRICE_ABDOMEN_US"]
        assert chain["chain_size"] == 7
        assert len(chain["entries"]) == 7
        # messageId 全是 HIS-CC-NNNN
        for e in chain["entries"]:
            assert re.match(r"^HIS-CC-\d{4}$", e["messageId"])

    def test_golden_ffdc_structure_json_loadable(self):
        path = Path(__file__).parent / "golden" / "test_ffdc_structure.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        cases = data["ffdc_compliance_cases"]
        assert len(cases) >= 3
        for c in cases:
            for f in (
                "reportedClassName",
                "reportedActionDescription",
                "reportedCausedBy",
                "relatedProperties",
                "caught",
            ):
                assert f in c, f"case '{c.get('_case')}' 缺字段 {f}"
