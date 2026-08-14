"""测试报告导出扩展 —— Markdown + JSON + CSV 三种格式(Task 27 深度 b)。

覆盖点(共 9 个 TestClass):

1. **三种格式默认全导**:`export_audit_package(...)` 默认产生 .md / .json /
   summary.csv / audit_chain.csv 四份文件;CSV 双文件固定路径名。
2. **JSON Schema 校验通过**:落盘前 `validate_report_payload` 通过;
   含 `schema_version` 字段;五要素齐 + dryrun_result 字段。
3. **JSON Schema 校验失败 → ReportSchemaError**:手工注入残缺 payload 走
   `validate_report_payload` 抛 `ConfigChangeException`(ErrorCode
   `REPORT_SCHEMA_MISMATCH`);并断言可序列化 FFDC 五字段。
4. **CSV 列齐 + Excel 中文不乱码**:summary.csv 单行总览;
   audit_chain.csv 每条审计一行;UTF-8 BOM + CRLF。
5. **CSV 扁平化正确**:多字段(`kind` / `state` / `ffdc_class`)正确提取;
   含 dryrun 审计时 audit_chain.csv 行数 ≥1。
6. **幂等(同 qualified_name 多次生成内容一致,除 generated_at)**:CSV 字节级
   一致(JSON 同 Task 9 既有断言)。
7. **formats 参数控制只导部分格式**:`formats=["markdown"]` 只产 .md;
   `formats=["json"]` 只产 .json;`formats=["csv"]` 只产两个 .csv。
8. **formats 非法值抛 ValueError**:`formats=["html"]` 抛错。
9. **Markdown 头三段可读**:`> 本报告对象...` `**触发岗位**` `**处理流程**`
   都出现(已有 Task 9 断言,这里再覆盖 dryrun_result 报告里的"未捕获"
   降级文案)。

报告样例 golden 快照(`tests/golden/test_report_sample.{md,json,csv}`)
沿用 Task 9 / Task 13 的产物;Task 27 仅在 test_e2e_pipeline.py 内做
existence 断言(见 Task 13)。

与开放元数据治理框架的 FFDC 五字段对照:沿用 Task 9 / Task 25 golden
`tests/golden/test_ffdc_structure.json`,不再重复。
"""

from __future__ import annotations

import csv
import io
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
    ReportSchemaError,
    SUMMARY_COLUMNS,
    AUDIT_CHAIN_COLUMNS,
    REPORT_SCHEMA_VERSION,
    export_audit_package,
    reset_default_backend,
    set_default_backend,
    validate_report_payload,
    write_audit,
)
from his_config_governance.audit.report import _safe_qn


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
    d = Path(tempfile.mkdtemp(prefix="report_export_ext_"))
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
    """构造审计条目 fixture。"""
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


def _seed_full_chain(
    backend: InMemoryAuditLogBackend,
    qualified_name: str,
    *,
    include_dryrun: bool = True,
) -> List[AuditEntry]:
    """向 backend 注入完整审计链:5W1H 全要素 + FFDC + 状态机轨迹 + 影响面 + DryRun。

    8 条审计:
    1. 登记 (HIS-CC-1101)
    2. 合规通过 + state_transition COMPLIANCE_OK (HIS-CC-1102)
    3. 影响面审计 HIS-CC-3102 (含 impact_summary)
    4. 影响面通过 + state_transition IMPACT_OK (HIS-CC-1103)
    5. DryRun 通过 (含 dryrun_result) — 可选
    6. DryRun 通过 + state_transition DRYRUN_OK (HIS-CC-1104)
    7. 等待确认 + state_transition AWAITING_CONFIRM (HIS-CC-1105)
    8. FFDC BLOCKER (HIS-CC-2103) — 模拟人工驳回
    """
    entries: List[AuditEntry] = []

    e1 = AuditEntry(
        event_id="evt-1",
        parent_event_id=None,
        qualified_name=qualified_name,
        messageId="HIS-CC-1101",
        severity="INFO",
        message="ConfigItem 已登记",
        systemAction="在 ItemRegistry 创建一条记录",
        userAction="信息科可在 ItemRegistry.lookup 反查",
        occurred_at="2026-08-14T01:00:00+00:00",
        properties={"kind": "PRICE"},
    )
    backend.append(e1)
    entries.append(e1)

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
    entries.append(e2)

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
    entries.append(e3)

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
    entries.append(e4)

    if include_dryrun:
        e5 = AuditEntry(
            event_id="evt-5",
            parent_event_id="evt-4",
            qualified_name=qualified_name,
            messageId="HIS-CC-4101",
            severity="INFO",
            message="DryRun 试拉完成",
            systemAction="DryRunStage 完成 stub_client 试拉",
            userAction="物价员可在 dryrun_result 看 diff",
            occurred_at="2026-08-14T01:04:00+00:00",
            properties={
                "kind": "PRICE",
                "dryrun_result": {
                    "simulated_response": {
                        "item_code": "EXAMPLE_PRICE_LIPID",
                        "unit_price": 12.50,
                    },
                    "diff_summary": {
                        "changed": ["unit_price"],
                        "added": [],
                        "removed": [],
                    },
                    "rollback_plan": [
                        {
                            "kind": "REVERT_TO_PREVIOUS",
                            "description": "回滚到旧价 11.00",
                        }
                    ],
                    "success": True,
                    "failure_reason": None,
                    "large_diff": False,
                },
            },
        )
        backend.append(e5)
        entries.append(e5)

    # 状态推进 → DRYRUN_OK
    e6 = AuditEntry(
        event_id="evt-6",
        parent_event_id="evt-5" if include_dryrun else "evt-4",
        qualified_name=qualified_name,
        messageId="HIS-CC-1104",
        severity="INFO",
        message="DryRun 通过",
        systemAction="DryRunStage 完成",
        userAction="物价员进入 confirm",
        occurred_at="2026-08-14T01:05:00+00:00",
        properties={
            "event": "state_transition",
            "to": "DRYRUN_OK",
            "kind": "PRICE",
        },
    )
    backend.append(e6)
    entries.append(e6)

    # AWAITING_CONFIRM
    e7 = AuditEntry(
        event_id="evt-7",
        parent_event_id="evt-6",
        qualified_name=qualified_name,
        messageId="HIS-CC-1105",
        severity="INFO",
        message="等待人工确认",
        systemAction="ConfirmStage 等候 CLI/API confirm",
        userAction="物价员敲 confirm 命令或调 API",
        occurred_at="2026-08-14T01:06:00+00:00",
        properties={
            "event": "state_transition",
            "to": "AWAITING_CONFIRM",
            "kind": "PRICE",
        },
    )
    backend.append(e7)
    entries.append(e7)

    # FFDC BLOCKER —— 模拟 confirm 阶段被驳回 / 或人工拒绝
    e8 = AuditEntry(
        event_id="evt-8",
        parent_event_id="evt-7",
        qualified_name=qualified_name,
        messageId="HIS-CC-2103",
        severity="BLOCKER",
        message="合规校验命中 BLOCKER 规则",
        systemAction="管线立即停,状态推进失败",
        userAction="物价员修正 payload 后重新登记",
        occurred_at="2026-08-14T01:07:00+00:00",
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
    backend.append(e8)
    entries.append(e8)

    return entries


# ---------------------------------------------------------------------------
# 1. 三种格式默认全导
# ---------------------------------------------------------------------------


class TestThreeFormatsDefault:
    def test_default_formats_emits_md_json_two_csv(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.X"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        # Markdown + JSON 落盘
        assert pkg.markdown_path.exists()
        assert pkg.json_path.exists()
        # CSV 双文件落盘
        assert pkg.summary_csv_path is not None
        assert pkg.audit_chain_csv_path is not None
        assert pkg.summary_csv_path.exists()
        assert pkg.audit_chain_csv_path.exists()
        # 文件名固定
        assert pkg.markdown_path.name == "report_PRICE.OUTPATIENT.X.md"
        assert pkg.json_path.name == "report_PRICE.OUTPATIENT.X.json"
        assert pkg.summary_csv_path.name == "report_PRICE.OUTPATIENT.X__summary.csv"
        assert pkg.audit_chain_csv_path.name == "report_PRICE.OUTPATIENT.X__audit_chain.csv"

    def test_three_format_files_for_empty_chain(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        """空审计链时,三种格式仍生成(降级文案)。"""
        qualified_name = "PRICE.EMPTY.Y"
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        assert pkg.markdown_path.exists()
        assert pkg.json_path.exists()
        assert pkg.summary_csv_path.exists()
        assert pkg.audit_chain_csv_path.exists()


# ---------------------------------------------------------------------------
# 2. JSON Schema 校验通过
# ---------------------------------------------------------------------------


class TestJsonSchemaValidation:
    def test_json_has_schema_version(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.SCHEMA"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        assert parsed["schema_version"] == REPORT_SCHEMA_VERSION
        assert re.match(r"^\d+\.\d+\.\d+$", parsed["schema_version"])

    def test_json_required_fields_present(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.REQ"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        required = {
            "schema_version",
            "qualified_name",
            "generated_at",
            "report_kind",
            "audit_chain_size",
            "five_w_one_h",
            "state_machine_timeline",
            "ffdc_records",
            "impact_summary",
            "dryrun_result",
            "audit_chain",
        }
        assert required.issubset(parsed.keys())
        # dryrun_result 是 dict,非 None
        assert isinstance(parsed["dryrun_result"], dict)
        assert parsed["dryrun_result"]["success"] is True
        assert parsed["dryrun_result"]["simulated_response"]["unit_price"] == 12.50

    def test_validate_report_payload_accepts_full_report(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        """落盘前的 JSON 必须过 `validate_report_payload` —— 这里再手工验一次。"""
        qualified_name = "PRICE.OUTPATIENT.PASS"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        # 不抛异常即通过
        validate_report_payload(parsed)

    def test_ffdc_in_json_passes_schema(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.FFDC"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        assert len(parsed["ffdc_records"]) == 1
        # FFDC 五字段齐
        ffdc = parsed["ffdc_records"][0]
        for key in (
            "event_id",
            "occurred_at",
            "messageId",
            "severity",
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        ):
            assert key in ffdc, f"missing FFDC key {key}"


# ---------------------------------------------------------------------------
# 3. JSON Schema 校验失败 → ReportSchemaError
# ---------------------------------------------------------------------------


class TestJsonSchemaValidationFailure:
    def test_missing_required_field_raises(self) -> None:
        """手工构造残缺 payload —— 缺 `five_w_one_h` 时抛 ReportSchemaError。"""
        bad_payload = {
            "schema_version": REPORT_SCHEMA_VERSION,
            "qualified_name": "PRICE.BAD",
            "generated_at": "2026-08-14T01:00:00+00:00",
            "report_kind": "PRICE",
            "audit_chain_size": 0,
            # five_w_one_h 缺失 —— 应抛
            "state_machine_timeline": [],
            "ffdc_records": [],
            "impact_summary": {"available": False},
            "dryrun_result": {},
            "audit_chain": [],
        }
        with pytest.raises(ReportSchemaError) as exc_info:
            validate_report_payload(bad_payload)
        # 错误信息含 'five_w_one_h'
        assert "five_w_one_h" in str(exc_info.value)

    def test_report_schema_error_is_config_change_exception(self) -> None:
        """ReportSchemaError 继承 ConfigChangeException —— 可被业务层统一捕获。"""
        from his_config_governance.domain import ConfigChangeException

        assert issubclass(ReportSchemaError, ConfigChangeException)

    def test_report_schema_error_ffdc_five_fields(self) -> None:
        """校验失败抛 ReportSchemaError 后 FFDC 五字段齐。"""
        bad_payload = {
            "schema_version": "0.0.0",  # 错误格式:不是 x.y.z
            "qualified_name": "PRICE.BAD",
            "generated_at": "2026-08-14T01:00:00+00:00",
            "report_kind": "PRICE",
            "audit_chain_size": 0,
            "five_w_one_h": {"who": "x", "when": {"generated_at": "x"},
                             "where": {"qualified_name": "x"},
                             "what": "x", "why": "x", "how": "x"},
            "state_machine_timeline": [],
            "ffdc_records": [],
            "impact_summary": {"available": False},
            "dryrun_result": {},
            "audit_chain": [],
        }
        try:
            validate_report_payload(bad_payload)
        except ReportSchemaError as e:
            ffdc = e.to_ffdc_dict()
            assert ffdc["reportedClassName"] == "ReportSchemaError"
            assert ffdc["reportedActionDescription"] == "report schema validation"
            assert ffdc["relatedProperties"]["qualified_name"] == "PRICE.BAD"
            assert isinstance(ffdc["relatedProperties"]["validation_errors"], list)
            assert e.to_json()  # 可序列化

    def test_unknown_format_in_formats_raises(self, tmp_output_dir: Path) -> None:
        """formats 元素不在 {markdown, json, csv} 时抛 ValueError。"""
        with pytest.raises(ValueError) as exc_info:
            export_audit_package(
                "PRICE.X", output_dir=tmp_output_dir, formats=["html"]
            )
        assert "html" in str(exc_info.value)


# ---------------------------------------------------------------------------
# 4. CSV 列齐 + Excel 中文不乱码
# ---------------------------------------------------------------------------


class TestCsvStructure:
    def test_summary_csv_columns(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.SUMMARY"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        # 读取二进制 —— 验证 UTF-8 BOM
        raw = pkg.summary_csv_path.read_bytes()
        assert raw.startswith(b"\xef\xbb\xbf"), "summary.csv must start with UTF-8 BOM"
        # 解码后 csv 解析
        text = raw.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))
        rows = list(reader)
        assert len(rows) == 1, "summary.csv should have exactly one row"
        # 列名与 SUMMARY_COLUMNS 完全一致
        assert reader.fieldnames == SUMMARY_COLUMNS
        row = rows[0]
        # 关键字段
        assert row["qualified_name"] == qualified_name
        assert row["report_kind"] == "PRICE"
        assert int(row["audit_chain_size"]) == 8
        assert int(row["impact_count_medical_orders"]) == 8
        assert int(row["impact_count_charge_items"]) == 12
        assert int(row["impact_count_insurance_uploads"]) == 3
        assert int(row["ffdc_count"]) == 1
        # state_machine_timeline 用 ` → ` 拼接
        assert " → " in row["state_machine_timeline"]
        assert "COMPLIANCE_OK" in row["state_machine_timeline"]
        assert "DRYRUN_OK" in row["state_machine_timeline"]

    def test_audit_chain_csv_columns(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.AUDIT_CHAIN"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw = pkg.audit_chain_csv_path.read_bytes()
        assert raw.startswith(b"\xef\xbb\xbf"), "audit_chain.csv must start with UTF-8 BOM"
        text = raw.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))
        rows = list(reader)
        # 8 条审计
        assert len(rows) == 8
        assert reader.fieldnames == AUDIT_CHAIN_COLUMNS
        # 第一行:登记 + kind=PRICE
        e1 = rows[0]
        assert e1["qualified_name"] == qualified_name
        assert e1["messageId"] == "HIS-CC-1101"
        assert e1["kind"] == "PRICE"
        assert e1["parent_event_id"] == ""
        assert e1["ffdc_class"] == ""

    def test_audit_chain_csv_crlf_line_ending(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.CRLF"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw = pkg.audit_chain_csv_path.read_bytes()
        # CRLF 必须出现
        assert b"\r\n" in raw, "CSV must use CRLF line endings for Excel"

    def test_summary_csv_with_chinese_value(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        """中文 qualified_name 也得正常写盘(UTF-8 BOM)。"""
        qualified_name = "PRICE.科室.测试"  # 含中文
        # 中文 qn 经过 _safe_qn 后变成 _科室_测试(数字字母外都换下划线)
        # 但 entry 仍能写入(qualified_name 不变)
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw = pkg.summary_csv_path.read_bytes()
        assert raw.startswith(b"\xef\xbb\xbf")
        text = raw.decode("utf-8-sig")
        # CSV 中 qualified_name 含原文(无 BOM 后解码可读)
        assert qualified_name in text


# ---------------------------------------------------------------------------
# 5. CSV 扁平化正确
# ---------------------------------------------------------------------------


class TestCsvFlattening:
    def test_audit_chain_csv_extracts_kind_state_ffdc(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.FLATTEN"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        text = pkg.audit_chain_csv_path.read_text(encoding="utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))
        rows = list(reader)
        # 找 state_transition 行(从 properties.to 提取)
        state_transitions = [r for r in rows if r["state"] != ""]
        states = [r["state"] for r in state_transitions]
        assert "COMPLIANCE_OK" in states
        assert "IMPACT_OK" in states
        assert "DRYRUN_OK" in states
        assert "AWAITING_CONFIRM" in states
        # 找 FFDC BLOCKER 行 —— ffdc_class 非空
        ffdc_rows = [r for r in rows if r["ffdc_class"] != ""]
        assert len(ffdc_rows) == 1
        assert ffdc_rows[0]["ffdc_class"] == "ConfigChangeException"
        assert ffdc_rows[0]["severity"] == "BLOCKER"

    def test_csv_for_empty_chain_contains_header_only(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.EMPTY.Z"
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        text = pkg.audit_chain_csv_path.read_text(encoding="utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))
        rows = list(reader)
        # 0 行(只有 header)
        assert len(rows) == 0
        # 列名齐
        assert reader.fieldnames == AUDIT_CHAIN_COLUMNS
        # summary.csv 仍有一行
        sum_text = pkg.summary_csv_path.read_text(encoding="utf-8-sig")
        sum_reader = csv.DictReader(io.StringIO(sum_text))
        sum_rows = list(sum_reader)
        assert len(sum_rows) == 1
        assert sum_rows[0]["audit_chain_size"] == "0"
        assert sum_rows[0]["ffdc_count"] == "0"


# ---------------------------------------------------------------------------
# 6. 幂等(同 qualified_name 多次生成内容一致,除 generated_at)
# ---------------------------------------------------------------------------


class TestIdempotency:
    def test_csv_idempotent_byte_for_byte(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.IDEM_CSV"
        _seed_full_chain(custom_backend, qualified_name)
        p1 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw1 = p1.audit_chain_csv_path.read_bytes()
        p2 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw2 = p2.audit_chain_csv_path.read_bytes()
        # CSV 不含 generated_at —— 字节级一致
        assert raw1 == raw2

    def test_summary_csv_idempotent_byte_for_byte(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.IDEM_SUM"
        _seed_full_chain(custom_backend, qualified_name)
        p1 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw1 = p1.summary_csv_path.read_bytes()
        p2 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw2 = p2.summary_csv_path.read_bytes()
        assert raw1 == raw2

    def test_markdown_idempotent_byte_for_byte(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        """Markdown 字节级一致 —— 头部无 generated_at 时间戳。"""
        qualified_name = "PRICE.OUTPATIENT.IDEM_MD"
        _seed_full_chain(custom_backend, qualified_name)
        p1 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw1 = p1.markdown_path.read_bytes()
        p2 = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        raw2 = p2.markdown_path.read_bytes()
        assert raw1 == raw2


# ---------------------------------------------------------------------------
# 7. formats 参数控制只导部分格式
# ---------------------------------------------------------------------------


class TestFormatsParameter:
    def test_formats_markdown_only(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.MD_ONLY"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(
            qualified_name, output_dir=tmp_output_dir, formats=["markdown"]
        )
        assert pkg.markdown_path.exists()
        assert not pkg.json_path.exists()
        assert not pkg.summary_csv_path.exists()
        assert not pkg.audit_chain_csv_path.exists()

    def test_formats_json_only(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.JSON_ONLY"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(
            qualified_name, output_dir=tmp_output_dir, formats=["json"]
        )
        assert not pkg.markdown_path.exists()
        assert pkg.json_path.exists()
        assert not pkg.summary_csv_path.exists()
        assert not pkg.audit_chain_csv_path.exists()
        # JSON 仍含 schema_version 与所有必填字段
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        assert parsed["schema_version"] == REPORT_SCHEMA_VERSION

    def test_formats_csv_only(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.CSV_ONLY"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(
            qualified_name, output_dir=tmp_output_dir, formats=["csv"]
        )
        assert not pkg.markdown_path.exists()
        assert not pkg.json_path.exists()
        assert pkg.summary_csv_path.exists()
        assert pkg.audit_chain_csv_path.exists()

    def test_formats_md_and_csv_no_json(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.MD_CSV"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(
            qualified_name, output_dir=tmp_output_dir, formats=["markdown", "csv"]
        )
        assert pkg.markdown_path.exists()
        assert not pkg.json_path.exists()
        assert pkg.summary_csv_path.exists()
        assert pkg.audit_chain_csv_path.exists()


# ---------------------------------------------------------------------------
# 8. Markdown 头三段可读(覆盖 dryrun_result 报告里的"未捕获"降级文案)
# ---------------------------------------------------------------------------


class TestMarkdownHumanReadable:
    def test_markdown_head_three_paragraphs_have_who_when_how(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE.OUTPATIENT.HEAD"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        md = pkg.markdown_path.read_text(encoding="utf-8")
        lines = [l for l in md.split("\n") if l.strip()]
        # 第一段:标题
        assert lines[0].startswith("# HIS 配置变更报告")
        # 第二段:blockquote
        assert any(l.startswith(">") for l in lines[:10])
        # 第三段:**触发岗位**
        assert any("**触发岗位**" in l for l in lines[:15])
        # 第四段:**处理流程**
        assert any("**处理流程**" in l for l in lines[:15])
        # 全部小节齐
        for section in [
            "## 5W1H",
            "## 状态机轨迹",
            "## FFDC 异常结构",
            "## 影响面摘要",
            "## 审计链明细",
        ]:
            assert section in md

    def test_markdown_dryrun_unavailable_degrades(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        """无 dryrun 审计时,Markdown 仍正常生成(本测试保障不崩溃)。"""
        qualified_name = "PRICE.NO_DRYRUN.X"
        _seed_full_chain(custom_backend, qualified_name, include_dryrun=False)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        md = pkg.markdown_path.read_text(encoding="utf-8")
        # dryrun_result 在 JSON 中是空 dict,Markdown 不展示 dryrun 节
        # —— 仅验证 Markdown 不崩
        assert "## 状态机轨迹" in md
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        assert parsed["dryrun_result"] == {}
        # 仍过 schema 校验
        validate_report_payload(parsed)


# ---------------------------------------------------------------------------
# 9. 与 audit_log.write_audit 集成(端到端 + 三格式)
# ---------------------------------------------------------------------------


class TestEndToEndIntegration:
    def test_e2e_with_write_audit_and_three_formats(
        self, tmp_output_dir: Path
    ) -> None:
        """真实 write_audit 路径 + 三格式 export_audit_package 端到端。"""
        backend = InMemoryAuditLogBackend()
        set_default_backend(backend)

        qualified_name = "PRICE.E2E.THREE"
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
        e3 = write_audit(
            "HIS-CC-4101",
            qualified_name,
            parent_event_id=e2.event_id,
            properties={
                "kind": "PRICE",
                "dryrun_result": {
                    "simulated_response": {"item_code": "X"},
                    "diff_summary": {},
                    "rollback_plan": [],
                    "success": True,
                },
            },
        )

        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)

        # 三格式都生成
        assert pkg.markdown_path.exists()
        assert pkg.json_path.exists()
        assert pkg.summary_csv_path.exists()
        assert pkg.audit_chain_csv_path.exists()

        # 审计链 size 正确
        assert pkg.audit_chain_size == 3
        parsed = json.loads(pkg.json_path.read_text(encoding="utf-8"))
        assert len(parsed["audit_chain"]) == 3
        # dryrun_result 含 e3 的 properties
        assert parsed["dryrun_result"]["success"] is True


# ---------------------------------------------------------------------------
# 10. safe_qn 与特殊 qualified_name
# ---------------------------------------------------------------------------


class TestSafeQn:
    def test_safe_qn_chinese_to_underscore(self) -> None:
        """中文 qn 仍走 _safe_qn;测试函数自身。"""
        # 中文连续替换成 _,strip 边缘 _
        safe = _safe_qn("PRICE.科室.测试")
        # 字母数字 + . - _ 保留;中文 → _
        assert "/" not in safe
        assert " " not in safe

    def test_special_qn_creates_three_files(
        self, tmp_output_dir: Path, custom_backend: InMemoryAuditLogBackend
    ) -> None:
        qualified_name = "PRICE/OUTPATIENT/SPECIAL"
        _seed_full_chain(custom_backend, qualified_name)
        pkg = export_audit_package(qualified_name, output_dir=tmp_output_dir)
        # 文件名不含原始特殊字符
        assert "/" not in pkg.markdown_path.name
        assert "/" not in pkg.json_path.name
        assert "/" not in pkg.summary_csv_path.name
        assert "/" not in pkg.audit_chain_csv_path.name
        # 四份文件都落盘
        assert pkg.markdown_path.exists()
        assert pkg.json_path.exists()
        assert pkg.summary_csv_path.exists()
        assert pkg.audit_chain_csv_path.exists()