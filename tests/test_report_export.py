"""测试报告导出 —— `export_audit_package` 与 `ReportPackage`。

覆盖点:
1. **5W1H 字段齐**:who / when / where / what / why / how 六个 key 全齐。
2. **state machine 轨迹**:从 `properties.event == 'state_transition'` 提取。
3. **FFDC 异常结构**:从 properties.ffdc 提取五字段(reportedClassName 等)。
4. **影响面摘要**:从 HIS-CC-3102 审计的 properties.impact_summary 提取。
5. **Markdown 头三段可读**:含 who / when / where 文字段,非空、非技术黑话。
6. **JSON 文件结构**:`qualified_name` / `five_w_one_h` / `state_machine_timeline`
   / `ffdc_records` / `impact_summary` / `audit_chain` 全齐。
7. **双文件同时落盘**:`report_<safe_qn>.md` 与 `report_<safe_qn>.json`。
8. **幂等**:同一 qualified_name 多次调用产出文件路径相同,内容仅 generated_at 不同。
9. **空 qualified_name**:无审计时生成空报告,Markdown 头三段说明。
10. **safe_qn 转换**:特殊字符替换为下划线;非字母数字被过滤。
11. **路径自动创建**:`output_dir` 不存在时 mkdir(parents=True)。
12. **覆盖不堆叠**:重新生成覆盖旧文件,文件数不增长。
13. **与开放元数据治理框架对照**:FFDC 五字段名(reportedClassName 等)1:1 对齐。
14. **类型推断**:从 properties.kind 推断 kind(PRICE/MAPPING/BUNDLE/INTERFACE)。
15. **影响面缺失降级**:无 HIS-CC-3102 审计时 impact_summary.available=False。
"""

from __future__ import annotations

import json
import re
import shutil
import tempfile
from pathlib import Path
from typing import Dict, Iterator, List, Optional

import pytest

from his_config_governance.audit import (
    AuditEntry,
    InMemoryAuditLogBackend,
    ReportPackage,
    export_audit_package,
    reset_default_backend,
    set_default_backend,
    write_audit,
)
from his_config_governance.audit.report import _safe_qn
from his_config_governance.domain import ConfigChangeException, ErrorCode


# ---------------------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _isolate_backend() -> Iterator[None]:
    """每个测试前重置默认后端 —— 避免测试间状态污染。"""
    reset_default_backend()
    yield
    reset_default_backend()


@pytest.fixture
def tmp_output_dir() -> Iterator[Path]:
    """临时输出目录 —— 每个测试用例独立、自动清理。"""
    d = Path(tempfile.mkdtemp(prefix="report_export_"))
    try:
        yield d
    finally:
        shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def custom_backend() -> InMemoryAuditLogBackend:
    """注入式后端 —— 让测试可断言调用次数 / 隔离默认后端。"""
    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)
    return backend


def _make_entry(
    event_id: str,
    qualified_name: str,
    message_id: str,
    severity: str,
    occurred_at: str,
    message: str,
    *,
    system_action: str = "系统动作",
    user_action: str = "信息科检查",
    parent_event_id: Optional[str] = None,
    properties: Optional[Dict] = None,
) -> AuditEntry:
    """构造审计条目 fixture(绕开后端直写 backend.list 返回值)。"""
    return AuditEntry(
        event_id=event_id,
        parent_event_id=parent_event_id,
        qualified_name=qualified_name,
        messageId=message_id,
        severity=severity,
        message=message,
        systemAction=system_action,
        userAction=user_action,
        occurred_at=occurred_at,
        properties=properties or {},
    )


def _seed_full_chain(backend: InMemoryAuditLogBackend, qualified_name: str) -> List[AuditEntry]:
    """向 backend 注入完整审计链:5W1H 全要素 + FFDC + 状态机轨迹 + 影响面。"""
    e1 = AuditEntry(
        event_id="evt-1",
        parent_event_id=None,
        qualified_name=qualified_name,
        messageId="HIS-CC-1101",
        severity="INFO",
        message="ConfigItem 已登记入类型注册中心",
        systemAction="在 ItemRegistry 创建一条记录",
        userAction="信息科可在 ItemRegistry.lookup 反查",
        occurred_at="2026-08-14T01:00:00+00:00",
        properties={"kind": "PRICE"},
    )
    backend.append(e1)

    e2 = AuditEntry(
        event_id="evt-2",
        parent_event_id="evt-1",
        qualified_name=qualified_name,
        messageId="HIS-CC-1102",
        severity="INFO",
        message="合规校验通过",
        systemAction="ComplianceStage 跑完",
        userAction="物价员无需操作",
        occurred_at="2026-08-14T01:01:00+00:00",
        properties={
            "event": "state_transition",
            "to": "COMPLIANCE_OK",
            "kind": "PRICE",
        },
    )
    backend.append(e2)

    e3 = AuditEntry(
        event_id="evt-3",
        parent_event_id="evt-2",
        qualified_name=qualified_name,
        messageId="HIS-CC-3102",
        severity="INFO",
        message="检测到受影响项",
        systemAction="跨子系统受影响计数已写入 ImpactSummary",
        userAction="物价员在 confirm 前评估",
        occurred_at="2026-08-14T01:02:00+00:00",
        properties={
            "kind": "PRICE",
            "impact_summary": {
                "affected_items": [
                    "PRICE.OUTPATIENT.ABDOMEN_US",
                    "PRICE.OUTPATIENT.CHEST_XRAY",
                ],
                "affected_count_medical_orders": 8,
                "affected_count_charge_items": 12,
                "affected_count_insurance_uploads": 3,
            },
        },
    )
    backend.append(e3)

    e4 = AuditEntry(
        event_id="evt-4",
        parent_event_id="evt-3",
        qualified_name=qualified_name,
        messageId="HIS-CC-1103",
        severity="INFO",
        message="影响面分析通过",
        systemAction="ImpactStage 完成依赖图遍历",
        userAction="物价员 / 医保办可查 impact_summary",
        occurred_at="2026-08-14T01:03:00+00:00",
        properties={
            "event": "state_transition",
            "to": "IMPACT_OK",
            "kind": "PRICE",
        },
    )
    backend.append(e4)

    # FFDC 异常(模拟 compliance 阶段 BLOCKER)
    e5 = AuditEntry(
        event_id="evt-5",
        parent_event_id="evt-4",
        qualified_name=qualified_name,
        messageId="HIS-CC-2103",
        severity="BLOCKER",
        message="合规校验命中 BLOCKER 规则",
        systemAction="管线立即停,状态推进失败",
        userAction="物价员修正 payload 后重新登记",
        occurred_at="2026-08-14T01:04:00+00:00",
        properties={
            "kind": "PRICE",
            "ffdc": {
                "reportedClassName": "ConfigChangeException",
                "reportedActionDescription": "compliance stage on PRICE item",
                "reportedCausedBy": "HIS-CC-2004",
                "relatedProperties": {
                    "qualified_name": qualified_name,
                    "kind": "PRICE",
                    "findings": [
                        {
                            "code": "NEGATIVE_PRICE",
                            "severity": "BLOCKER",
                            "message": "unit_price < 0",
                            "field": "unit_price",
                        }
                    ],
                },
                "caught": None,
            },
        },
    )
    backend.append(e5)

    return [e1, e2, e3, e4, e5]


# ---------------------------------------------------------------------------
# 1. 5W1H 字段齐
# ---------------------------------------------------------------------------


def test_five_w_one_h_all_keys_present(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.ABDOMEN_US"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    expected_keys = {"who", "when", "where", "what", "why", "how"}
    assert expected_keys.issubset(pkg.five_w_one_h.keys())
    assert pkg.five_w_one_h["where"]["qualified_name"] == qualified_name
    assert pkg.five_w_one_h["where"]["kind"] == "PRICE"
    assert pkg.five_w_one_h["when"]["generated_at"]


def test_who_pulled_from_user_action(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    # 最近一条 user_action 是 "物价员修正 payload 后重新登记"
    assert "物价员" in pkg.five_w_one_h["who"]


def test_when_includes_first_and_last_seen(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    when = pkg.five_w_one_h["when"]
    assert when["first_seen"] == "2026-08-14T01:00:00+00:00"
    assert when["last_seen"] == "2026-08-14T01:04:00+00:00"


# ---------------------------------------------------------------------------
# 2. state machine 轨迹
# ---------------------------------------------------------------------------


def test_state_machine_timeline_extracted(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    # state_transition 出现两次:COMPLIANCE_OK + IMPACT_OK
    assert pkg.state_machine_timeline == ["COMPLIANCE_OK", "IMPACT_OK"]


def test_state_machine_timeline_empty_when_no_transitions(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.EMPTY"
    custom_backend.append(
        _make_entry(
            event_id="evt-only",
            qualified_name=qualified_name,
            message_id="HIS-CC-1101",
            severity="INFO",
            occurred_at="2026-08-14T01:00:00+00:00",
            message="仅有一条无 transition 的审计",
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.state_machine_timeline == []


# ---------------------------------------------------------------------------
# 3. FFDC 异常结构
# ---------------------------------------------------------------------------


def test_ffdc_records_extracted(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert len(pkg.ffdc_records) == 1
    ffdc = pkg.ffdc_records[0]
    # 五字段齐 + 与开放元数据治理框架 FirstFailureDataCapture 1:1 对照
    expected = {
        "event_id",
        "occurred_at",
        "messageId",
        "severity",
        "reportedClassName",
        "reportedActionDescription",
        "reportedCausedBy",
        "relatedProperties",
        "caught",
    }
    assert expected.issubset(ffdc.keys())
    assert ffdc["reportedClassName"] == "ConfigChangeException"
    assert ffdc["reportedActionDescription"] == "compliance stage on PRICE item"
    assert ffdc["reportedCausedBy"] == "HIS-CC-2004"
    assert ffdc["relatedProperties"]["kind"] == "PRICE"


def test_ffdc_records_empty_when_no_ffdc(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.CLEAN"
    custom_backend.append(
        _make_entry(
            event_id="evt-1",
            qualified_name=qualified_name,
            message_id="HIS-CC-1101",
            severity="INFO",
            occurred_at="2026-08-14T01:00:00+00:00",
            message="无 FFDC",
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.ffdc_records == []


# ---------------------------------------------------------------------------
# 4. 影响面摘要
# ---------------------------------------------------------------------------


def test_impact_summary_extracted(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    impact = pkg.impact_summary
    assert impact["available"] is True
    assert impact["affected_count_medical_orders"] == 8
    assert impact["affected_count_charge_items"] == 12
    assert impact["affected_count_insurance_uploads"] == 3
    assert "PRICE.OUTPATIENT.ABDOMEN_US" in impact["affected_items"]


def test_impact_summary_unavailable(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.NO_IMPACT"
    custom_backend.append(
        _make_entry(
            event_id="evt-1",
            qualified_name=qualified_name,
            message_id="HIS-CC-1101",
            severity="INFO",
            occurred_at="2026-08-14T01:00:00+00:00",
            message="无影响面审计",
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.impact_summary["available"] is False
    assert pkg.impact_summary["affected_count_medical_orders"] == 0


# ---------------------------------------------------------------------------
# 5. Markdown 头三段可读
# ---------------------------------------------------------------------------


def test_markdown_first_three_paragraphs_human_readable(
    tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
) -> None:
    qualified_name = "PRICE.OUTPATIENT.ABDOMEN_US"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md = pkg.markdown_path.read_text(encoding="utf-8")
    # 头三段:
    # 1. `# HIS 配置变更报告 —— <qn>`
    # 2. `> 本报告对象...`
    # 3. `**触发岗位**...`
    # 4. `**处理流程**...`(可视为第三段延续)
    lines = [l for l in md.split("\n") if l.strip()]
    # 第一段:标题
    assert lines[0].startswith("# HIS 配置变更报告")
    assert qualified_name in lines[0]
    # 找到引用块与第一段叙事
    assert any(l.startswith(">") for l in lines[:10])
    assert any("**触发岗位**" in l for l in lines[:15])
    assert any("**处理流程**" in l for l in lines[:15])
    # 不出现字段名 / API 路径 / 协议名
    forbidden = ["POST /changes", "/webhook/", "JWT", "Bearer "]
    for kw in forbidden:
        assert kw not in md, f"Markdown 头段不应含技术细节 {kw!r}"


def test_markdown_contains_all_sections(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md = pkg.markdown_path.read_text(encoding="utf-8")
    for section in ["## 5W1H", "## 状态机轨迹", "## FFDC 异常结构", "## 影响面摘要", "## 审计链明细"]:
        assert section in md, f"Markdown 缺小节 {section}"


# ---------------------------------------------------------------------------
# 6. JSON 文件结构
# ---------------------------------------------------------------------------


def test_json_payload_structure(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.JSON"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
    assert parsed["qualified_name"] == qualified_name
    assert parsed["report_kind"] == "PRICE"
    assert parsed["audit_chain_size"] == 5
    assert "five_w_one_h" in parsed
    assert "state_machine_timeline" in parsed
    assert "ffdc_records" in parsed
    assert "impact_summary" in parsed
    assert "audit_chain" in parsed
    assert len(parsed["audit_chain"]) == 5
    # JSON 字段可序列化(无 datetime 等非标)
    json.dumps(parsed)


# ---------------------------------------------------------------------------
# 7. 双文件同时落盘
# ---------------------------------------------------------------------------


def test_both_md_and_json_files_written(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.markdown_path.exists()
    assert pkg.json_path.exists()
    assert pkg.markdown_path.suffix == ".md"
    assert pkg.json_path.suffix == ".json"
    # 文件名固定
    assert pkg.markdown_path.name == "report_PRICE.OUTPATIENT.X.md"
    assert pkg.json_path.name == "report_PRICE.OUTPATIENT.X.json"


# ---------------------------------------------------------------------------
# 8. 幂等
# ---------------------------------------------------------------------------


def test_idempotent_file_paths(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.IDEM"
    _seed_full_chain(custom_backend, qualified_name)
    p1 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    p2 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    # 路径完全一致
    assert p1.markdown_path == p2.markdown_path
    assert p1.json_path == p2.json_path
    # 文件数 = 2(不堆叠)
    files = list(tmp_output_dir.glob("report_*.md")) + list(tmp_output_dir.glob("report_*.json"))
    assert len(files) == 2


def test_idempotent_content_except_timestamp(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    """二次生成时,generated_at 之外的内容应一致 —— 审计链稳定时。"""
    qualified_name = "PRICE.OUTPATIENT.IDEM2"
    _seed_full_chain(custom_backend, qualified_name)
    p1 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md1 = p1.markdown_path.read_text(encoding="utf-8")
    json1 = json.loads(p1.json_path.read_text(encoding="utf-8"))

    p2 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md2 = p2.markdown_path.read_text(encoding="utf-8")
    json2 = json.loads(p2.json_path.read_text(encoding="utf-8"))

    # generated_at 不同(隔了一瞬);但其他内容应一致
    assert json1["generated_at"] != json2["generated_at"]
    assert json1["audit_chain"] == json2["audit_chain"]
    assert json1["five_w_one_h"]["where"] == json2["five_w_one_h"]["where"]
    # Markdown 中审计链明细节应一致(generated_at 不在 md 中显式渲染,只在 footer 注释提及)
    assert "审计链明细" in md1 and "审计链明细" in md2


# ---------------------------------------------------------------------------
# 9. 空 qualified_name
# ---------------------------------------------------------------------------


def test_empty_audit_chain_returns_empty_report(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.NONEXISTENT.QN"
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.audit_chain_size == 0
    assert pkg.ffdc_records == []
    assert pkg.state_machine_timeline == []
    assert pkg.impact_summary["available"] is False
    # 5W1H 仍存在(降级文案)
    assert pkg.five_w_one_h["who"]
    assert pkg.five_w_one_h["where"]["qualified_name"] == qualified_name
    # 文件仍生成
    assert pkg.markdown_path.exists()
    assert pkg.json_path.exists()
    md = pkg.markdown_path.read_text(encoding="utf-8")
    assert "暂无审计" in md


# ---------------------------------------------------------------------------
# 10. safe_qn 转换
# ---------------------------------------------------------------------------


def test_safe_qn_special_chars_to_underscore():
    # 单字符 / 中文等非字母数字 → `_`;连续折叠;字母 / 数字 / `_` / `.` / `-` 保留
    assert _safe_qn("PRICE/OUTPATIENT/ABDOMEN") == "PRICE_OUTPATIENT_ABDOMEN"
    assert _safe_qn("PRICE OUTPATIENT") == "PRICE_OUTPATIENT"
    # 4 个中文字符(连续)折叠成 2 个 _,点保留;strip 边缘 _ 后剩 `.`
    assert _safe_qn("价格.门诊") == "."
    # leading `..` 是 keep class(.)不被替换;trailing `///` 折叠成 `_` 后被 strip
    assert _safe_qn("..weird///") == "..weird"
    # 横线保留
    assert _safe_qn("safe-qn-with-dash") == "safe-qn-with-dash"
    # 全特殊字符 → unnamed fallback
    assert _safe_qn("///") == "unnamed"
    # 纯字母数字保持不变
    assert _safe_qn("PRICE_OUTPATIENT_ABDOMEN") == "PRICE_OUTPATIENT_ABDOMEN"


def test_special_chars_in_qualified_name_create_safe_file(
    tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
) -> None:
    qualified_name = "PRICE/OUTPATIENT/ABDOMEN"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    # 文件名不含原始特殊字符
    assert "/" not in pkg.markdown_path.name
    assert pkg.markdown_path.exists()


# ---------------------------------------------------------------------------
# 11. 路径自动创建
# ---------------------------------------------------------------------------


def test_output_dir_created_if_missing(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.AUTO_DIR"
    _seed_full_chain(custom_backend, qualified_name)
    nested_dir = tmp_output_dir / "nested" / "deep" / "out"
    assert not nested_dir.exists()
    pkg = export_audit_package(qualified_name, output_dir=nested_dir)
    assert nested_dir.exists()
    assert pkg.markdown_path.exists()
    assert pkg.json_path.exists()


# ---------------------------------------------------------------------------
# 12. 覆盖不堆叠(已在 #8 idempotent 中隐含覆盖;此处显式断言)
# ---------------------------------------------------------------------------


def test_overwrite_old_report(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OVERWRITE"
    _seed_full_chain(custom_backend, qualified_name)
    # 第一次
    pkg1 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md_size_1 = pkg1.markdown_path.stat().st_size
    # 二次(同 qualified_name)
    pkg2 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md_size_2 = pkg2.markdown_path.stat().st_size
    # 文件仍只有一份(覆盖,字节数变化由 generated_at 注释决定 —— 此处注释无生成时间,字节应一致)
    assert md_size_1 == md_size_2
    # 列表里也只一份
    md_files = list(tmp_output_dir.glob("report_*.md"))
    assert len(md_files) == 1


# ---------------------------------------------------------------------------
# 13. 与开放元数据治理框架 FFDC 五字段对照
# ---------------------------------------------------------------------------


def test_ffdc_field_names_aligned_with_open_metadata(
    tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
) -> None:
    """FFDC 五字段名与开放元数据治理框架 FirstFailureDataCapture 1:1 对照。

    开放元数据治理框架的 FirstFailureDataCapture 字段:
    className / actionDescription / causedBy / relatedProperties / caught
    本系统命名(reportedClassName / reportedActionDescription / reportedCausedBy /
    relatedProperties / caught)严格沿用 Task 5 golden 快照定义。
    """
    qualified_name = "PRICE.OUTPATIENT.GOLDEN"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    ffdc = pkg.ffdc_records[0]
    # 字段名与 Task 5 golden 一致
    assert "reportedClassName" in ffdc
    assert "reportedActionDescription" in ffdc
    assert "reportedCausedBy" in ffdc
    assert "relatedProperties" in ffdc
    assert "caught" in ffdc


# ---------------------------------------------------------------------------
# 14. 类型推断
# ---------------------------------------------------------------------------


def test_kind_inferred_from_properties(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "MAPPING.INSUR.ABC"
    custom_backend.append(
        _make_entry(
            event_id="evt-1",
            qualified_name=qualified_name,
            message_id="HIS-CC-1101",
            severity="INFO",
            occurred_at="2026-08-14T01:00:00+00:00",
            message="登记",
            properties={"kind": "MAPPING"},
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.report_kind == "MAPPING"


def test_kind_unknown_when_no_properties(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "BUNDLE.UNKNOWN.X"
    custom_backend.append(
        _make_entry(
            event_id="evt-1",
            qualified_name=qualified_name,
            message_id="HIS-CC-1101",
            severity="INFO",
            occurred_at="2026-08-14T01:00:00+00:00",
            message="无 kind properties",
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.report_kind is None


# ---------------------------------------------------------------------------
# 15. 与 audit_log.write_audit 集成(端到端)
# ---------------------------------------------------------------------------


def test_end_to_end_with_write_audit(tmp_output_dir: Path) -> None:
    """真实 write_audit 路径 + export_audit_package 端到端。"""
    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)

    qualified_name = "PRICE.E2E.TEST"
    # 用真实 write_audit 写入
    e1 = write_audit(
        "HIS-CC-1101",
        qualified_name,
        properties={"kind": "PRICE"},
    )
    e2 = write_audit(
        "HIS-CC-1102",
        qualified_name,
        parent_event_id=e1.event_id,
        properties={
            "event": "state_transition",
            "to": "COMPLIANCE_OK",
            "kind": "PRICE",
        },
    )

    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.audit_chain_size == 2
    assert pkg.state_machine_timeline == ["COMPLIANCE_OK"]
    parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
    assert len(parsed["audit_chain"]) == 2
    # event_id 与真实 audit 一致
    eids = [e["event_id"] for e in parsed["audit_chain"]]
    assert e1.event_id in eids
    assert e2.event_id in eids


# ---------------------------------------------------------------------------
# 16. ReportPackage.to_dict
# ---------------------------------------------------------------------------


def test_report_package_to_dict_serialization(tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend) -> None:
    qualified_name = "PRICE.OUTPATIENT.X"
    _seed_full_chain(custom_backend, qualified_name)
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    d = pkg.to_dict()
    assert d["qualified_name"] == qualified_name
    # 路径字段转字符串
    assert isinstance(d["markdown_path"], str)
    assert isinstance(d["json_path"], str)
    # 可 JSON 序列化
    json.dumps(d)


# ---------------------------------------------------------------------------
# 17. 与 ConfigChangeException FFDC 五字段对齐
# ---------------------------------------------------------------------------


def test_ffdc_compatible_with_config_change_exception(
    tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
) -> None:
    """从 ConfigChangeException.to_ffdc_dict() 写入 properties.ffdc 后能正确导出。"""
    qualified_name = "PRICE.OUTPATIENT.EXC"
    exc = ConfigChangeException(
        action="compliance stage on PRICE item",
        code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
        properties={"qualified_name": qualified_name, "kind": "PRICE"},
    )
    custom_backend.append(
        _make_entry(
            event_id="evt-1",
            qualified_name=qualified_name,
            message_id="HIS-CC-2103",
            severity="BLOCKER",
            occurred_at="2026-08-14T01:00:00+00:00",
            message="合规 BLOCKER",
            properties={"kind": "PRICE", "ffdc": exc.to_ffdc_dict()},
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    ffdc = pkg.ffdc_records[0]
    assert ffdc["reportedClassName"] == "ConfigChangeException"
    assert ffdc["reportedActionDescription"] == "compliance stage on PRICE item"
    assert ffdc["reportedCausedBy"] == "HIS-CC-2004"  # ErrorCode.COMPLIANCE_RULE_BLOCKER.message_id
    assert ffdc["relatedProperties"]["qualified_name"] == qualified_name


# ---------------------------------------------------------------------------
# 18. 反向:confirmed but not applied 状态 + 不完整影响面
# ---------------------------------------------------------------------------


def test_partial_impact_data_does_not_crash(
    tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
) -> None:
    qualified_name = "PRICE.PARTIAL.X"
    custom_backend.append(
        AuditEntry(
            event_id="evt-1",
            parent_event_id=None,
            qualified_name=qualified_name,
            messageId="HIS-CC-3102",
            severity="INFO",
            message="部分影响面",
            systemAction="影响面采集",
            userAction="物价员检查",
            occurred_at="2026-08-14T01:00:00+00:00",
            properties={
                "impact_summary": {
                    "affected_items": ["ITEM.A"],
                    # 缺三个 count —— 测试兜底为 0
                }
            },
        )
    )
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    assert pkg.impact_summary["available"] is True
    assert pkg.impact_summary["affected_count_medical_orders"] == 0
    assert pkg.impact_summary["affected_count_charge_items"] == 0
    assert pkg.impact_summary["affected_count_insurance_uploads"] == 0
    assert pkg.impact_summary["affected_items"] == ["ITEM.A"]


# ---------------------------------------------------------------------------
# 19. 审计链为空 + Markdown 头三段降级文案
# ---------------------------------------------------------------------------


def test_markdown_first_paragraphs_degrade_when_no_audit(
    tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
) -> None:
    qualified_name = "PRICE.EMPTY.X"
    pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
    md = pkg.markdown_path.read_text(encoding="utf-8")
    # 头三段不应出现"未知" / "暂无"以外的占位
    head = "\n".join(md.split("\n")[:15])
    assert "暂无审计" in head
    # 5W1H 节仍存在
    assert "## 5W1H" in md
    # 状态机轨迹 / FFDC / 影响面 节仍存在(可能为空)
    assert "## 状态机轨迹" in md
    assert "## FFDC 异常结构" in md
    assert "## 影响面摘要" in md
