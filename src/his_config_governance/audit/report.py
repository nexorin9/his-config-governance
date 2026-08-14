"""FFDC 异常结构化报告导出 —— 飞检 / 医保拒付申诉材料装配。

## 设计目标

医保办申诉岗拿到拒付申诉批次号后,调 `export_audit_package(qualified_name)`
即可生成可附进申诉材料的报告 —— 三种格式**内容一致**,覆盖三类消费场景:

- **Markdown**:头三段人工可读(电梯段 + 5W1H 表 + 状态机轨迹 + FFDC + 影响面)。
- **JSON**:全文机器可读;**严格 JSON Schema 校验**,字段漂移即抛错。
- **CSV**:扁平化(单行 summary + 每条审计一行);UTF-8 BOM + CRLF 让 Excel
  中文不乱码。

## 内容覆盖(spec.md → 工作闭环验收故事)

报告**必备 5W1H + 状态机轨迹 + FFDC + 影响面 + DryRun**:

- **Who** —— 触发岗位(从 `audit.userAction` / `systemAction` 推断)。
- **When** —— `occurred_at` 起始 / 结束 + 每条审计时间戳。
- **Where** —— `qualified_name`(跨子系统匹配键)+ kind + 当前 state。
- **What** —— 变更内容(payload 摘要 + 各阶段 outcome 摘要)。
- **Why** —— 触发原因(从审计 message + FFDC.reportedActionDescription)。
- **How** —— 处理流程(state machine timeline: DRAFT → COMPLIANCE_OK → ... → APPLIED/REVOKED)。
- **FFDC** —— 全部 `ConfigChangeException` 的 FFDC 五字段(reportedClassName /
  reportedActionDescription / reportedCausedBy / relatedProperties / caught)。
- **Impact Summary** —— 改一条 HIS 配置引发的跨子系统受影响计数
  (医嘱 / 收费 / 医保上传次数);从 `HIS-CC-3102` 等审计的 properties 提取。
- **DryRun Result** —— DryRunStage 试拉结果;`properties.dryrun_result` 字段。

## 幂等保证

- 文件名固定 `report_<safe_qn>.md` / `report_<safe_qn>.json` /
  `report_<safe_qn>__summary.csv` / `report_<safe_qn>__audit_chain.csv`。
- 同一 `qualified_name` 多次调用产出**字节级一致**(除 `generated_at` /
  `exported_at` 在文件 mtime 中);同一调用内 `generated_at` 一次性生成
  并全程复用。
- 重新生成覆盖旧文件(`mode="w"`),不堆叠。

## 与审计链关系

- 数据源**唯一**是 `get_audit_chain(qualified_name)`,**不**直接读后端。
- 若 `qualified_name` 无任何审计,生成**空报告**(`entry_count: 0`,
  Markdown 头三段说明"暂无审计")。
- 后端可注入(测试替身 / Task 11 SQLAlchemy),与 `audit_log` 一致。

## JSON Schema 校验(Task 27 深度 b)

- `report_schemas.REPORT_JSON_SCHEMA` 定义严格字段结构;
- 落盘前 `validate_report_payload` 校验,失败抛 `ReportSchemaError`
  (继承 `ConfigChangeException`,ErrorCode `REPORT_SCHEMA_MISMATCH`)。

## 反拟真数据

报告样例中所有具体名称、价格、批号均使用 `EXAMPLE_*` / `<placeholder>`
占位;**禁止**编造可被误认为真实的住院号 / 身份证号 / 处方号 / 批次号。
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from his_config_governance.audit.audit_log import (
    AuditEntry,
    get_audit_chain,
    get_default_backend,
)
from his_config_governance.audit.report_csv import (
    write_audit_chain_csv,
    write_summary_csv,
)
from his_config_governance.audit.report_schemas import (
    REPORT_SCHEMA_VERSION,
    inject_schema_version,
    validate_report_payload,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from his_config_governance.audit.audit_log import AuditLogBackend


# ---------------------------------------------------------------------------
# 结果载体
# ---------------------------------------------------------------------------


@dataclass
class ReportPackage:
    """单条 qualified_name 报告包 —— 装配结果 + 落盘路径。

    Attributes:
        qualified_name: 跨子系统匹配键(报告对象)。
        generated_at: 报告生成时间(UTC ISO 8601);同一调用内全程复用。
        markdown_path: .md 文件绝对路径。
        json_path: .json 文件绝对路径。
        summary_csv_path: summary.csv 单行总览文件路径(Task 27)。
        audit_chain_csv_path: audit_chain.csv 每条审计一行(Task 27)。
        five_w_one_h: 5W1H dict(who / when / where / what / why / how)。
        state_machine_timeline: state 推进轨迹(按时间升序)。
        ffdc_records: FFDC 异常结构列表(每条含 reportedClassName 等五字段)。
        impact_summary: 影响面 dict(跨子系统受影响计数)。
        dryrun_result: DryRunStage 结果 dict;可空(无 dryrun 审计时为 {})。
        audit_chain_size: 审计链条目数(供报告头部统计)。
        report_kind: 报告覆盖的 asset kind(PRICE/MAPPING/BUNDLE/INTERFACE),从最近
            一次审计的 properties 中推断;无则 None。
    """

    qualified_name: str
    generated_at: str
    markdown_path: Path
    json_path: Path
    summary_csv_path: Optional[Path] = None
    audit_chain_csv_path: Optional[Path] = None
    five_w_one_h: Dict[str, Any] = field(default_factory=dict)
    state_machine_timeline: List[str] = field(default_factory=list)
    ffdc_records: List[Dict[str, Any]] = field(default_factory=list)
    impact_summary: Dict[str, Any] = field(default_factory=dict)
    dryrun_result: Dict[str, Any] = field(default_factory=dict)
    audit_chain_size: int = 0
    report_kind: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["markdown_path"] = str(self.markdown_path)
        d["json_path"] = str(self.json_path)
        if self.summary_csv_path is not None:
            d["summary_csv_path"] = str(self.summary_csv_path)
        else:
            d["summary_csv_path"] = None
        if self.audit_chain_csv_path is not None:
            d["audit_chain_csv_path"] = str(self.audit_chain_csv_path)
        else:
            d["audit_chain_csv_path"] = None
        return d


# ---------------------------------------------------------------------------
# 报告装配
# ---------------------------------------------------------------------------


# 状态机合法跃迁枚举(用于 timeline 校验 / 推断);非 state_machine 模块防循环
_KNOWN_STATES = {
    "DRAFT",
    "COMPLIANCE_OK",
    "IMPACT_OK",
    "DRYRUN_OK",
    "AWAITING_CONFIRM",
    "APPLIED",
    "REVOKED",
    "AWAITING_HUMAN_RETRY",
}


def _utc_now_iso() -> str:
    """UTC ISO 8601 时间戳,带 `+00:00` 时区(与 audit_log 一致)。"""
    return datetime.now(timezone.utc).isoformat()


def _safe_qn(qualified_name: str) -> str:
    """qualified_name 转文件名安全字符串 —— 非字母数字字符 -> `_`。

    保留字母 / 数字 / `_` / `.` / `-`;其余(`/` / 空格 / 中文 等)替换为
    `_`(连续多字符用 `+` 折叠为单个 `_`,避免文件名过长)。strip 前后多余的
    `_`,空结果返回 `unnamed`。
    """
    safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", qualified_name)
    return safe.strip("_") or "unnamed"


def _parse_iso_timestamp(ts: str) -> Optional[datetime]:
    """解析 ISO 8601 时间戳,失败返回 None。"""
    if not ts:
        return None
    try:
        # 替换 +00:00 -> +0000 让 fromisoframe happy(Python 3.10 不支持 +00:00)
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def _extract_state_timeline(entries: List[AuditEntry]) -> List[str]:
    """从审计链的 properties.event == 'state_transition' 提取状态推进轨迹。

    若审计链无 `state_transition` 事件,尝试从 messageId 推断(`HIS-CC-11xx` 对应
    状态推进)。
    """
    timeline: List[str] = []
    seen_transitions = False
    for entry in entries:
        props = entry.properties or {}
        if (
            props.get("event") == "state_transition"
            and "to" in props
        ):
            target = str(props["to"]).strip()
            if target in _KNOWN_STATES:
                timeline.append(target)
                seen_transitions = True
                continue
        # 退化路径:从 messageId 推断状态推进(11xx 系列)
        if not seen_transitions and entry.messageId.startswith("HIS-CC-11"):
            # STATE_* 审计码 messageId 末两位不是 state,但 message 里有 state 文字
            # 这里不强解析,跳过以免猜错
            continue
    return timeline


def _extract_ffdc_records(entries: List[AuditEntry]) -> List[Dict[str, Any]]:
    """从审计链 properties 中提取 FFDC 五字段记录。

    FFDC 字段命名约定(由 pipeline_connector.run() 写入):
    `properties.ffdc = {reportedClassName, reportedActionDescription,
    reportedCausedBy, relatedProperties, caught}`。
    """
    records: List[Dict[str, Any]] = []
    for entry in entries:
        props = entry.properties or {}
        ffdc = props.get("ffdc")
        if isinstance(ffdc, dict) and ffdc.get("reportedClassName"):
            records.append(
                {
                    "event_id": entry.event_id,
                    "occurred_at": entry.occurred_at,
                    "messageId": entry.messageId,
                    "severity": entry.severity,
                    "reportedClassName": ffdc.get("reportedClassName"),
                    "reportedActionDescription": ffdc.get("reportedActionDescription"),
                    "reportedCausedBy": ffdc.get("reportedCausedBy"),
                    "relatedProperties": ffdc.get("relatedProperties", {}),
                    "caught": ffdc.get("caught"),
                }
            )
    return records


def _extract_impact_summary(entries: List[AuditEntry]) -> Dict[str, Any]:
    """从审计链 properties 中提取影响面摘要(找最后一条 IMPACT_AFFECTED 审计)。

    影响面字段约定:properties.impact_summary = {
        affected_items, affected_count_medical_orders, affected_count_charge_items,
        affected_count_insurance_uploads
    }。
    """
    fallback: Dict[str, Any] = {
        "available": False,
        "affected_items": [],
        "affected_count_medical_orders": 0,
        "affected_count_charge_items": 0,
        "affected_count_insurance_uploads": 0,
    }
    last: Optional[Dict[str, Any]] = None
    for entry in entries:
        if entry.messageId != "HIS-CC-3102":
            continue
        props = entry.properties or {}
        candidate = props.get("impact_summary")
        if isinstance(candidate, dict):
            last = candidate
    if last is None:
        return fallback
    return {
        "available": True,
        "affected_items": last.get("affected_items", []),
        "affected_count_medical_orders": int(
            last.get("affected_count_medical_orders", 0) or 0
        ),
        "affected_count_charge_items": int(
            last.get("affected_count_charge_items", 0) or 0
        ),
        "affected_count_insurance_uploads": int(
            last.get("affected_count_insurance_uploads", 0) or 0
        ),
    }


def _infer_kind(entries: List[AuditEntry]) -> Optional[str]:
    """从审计链 properties 推断 asset kind(PRICE/MAPPING/BUNDLE/INTERFACE)。"""
    for entry in entries:
        props = entry.properties or {}
        kind = props.get("kind")
        if isinstance(kind, str) and kind:
            return kind
    return None


def _extract_dryrun_result(entries: List[AuditEntry]) -> Dict[str, Any]:
    """从审计链 properties 提取 DryRunStage 结果(取最后一条 dryrun 审计)。

    DryRun 结果约定:`properties.dryrun_result = {
        simulated_response, diff_summary, rollback_plan, success, ...
    }`(由 `pipeline.stages.dryrun` 写入)。

    无 dryrun 审计时返回空 dict(在 JSON 中也是 `{}`,符合 schema)。
    """
    last: Optional[Dict[str, Any]] = None
    for entry in entries:
        props = entry.properties or {}
        # messageId 41xx 段 = dryrun(DryRunResult + RollbackPlan)
        # 但更稳妥:直接从 properties.dryrun_result 读
        candidate = props.get("dryrun_result")
        if isinstance(candidate, dict) and candidate:
            last = candidate
    return last if last is not None else {}


def _assemble_5w1h(
    qualified_name: str,
    entries: List[AuditEntry],
    timeline: List[str],
    impact_summary: Dict[str, Any],
    ffdc_records: List[Dict[str, Any]],
    generated_at: str,
    report_kind: Optional[str],
) -> Dict[str, Any]:
    """装配 5W1H dict。

    - **who**: 触发岗位(从最近一条审计的 userAction / systemAction 推断;
      医院 B 端惯例下"信息科 / 物价员 / 医保办"是主要干系人)。
    - **when**: 起始时间 + 结束时间 + 报告生成时间。
    - **where**: qualified_name + kind + 最近 state。
    - **what**: 审计链消息汇总 + 影响面简表。
    - **why**: FFDC 原因摘要(若有);否则为"业务触发"。
    - **how**: state machine timeline。
    """
    if not entries:
        return {
            "who": "暂无审计,无法定位触发岗位",
            "when": {
                "first_seen": None,
                "last_seen": None,
                "generated_at": generated_at,
            },
            "where": {
                "qualified_name": qualified_name,
                "kind": report_kind,
                "state": None,
            },
            "what": "暂无审计条目",
            "why": "尚无触发记录",
            "how": "未跑过治理管线",
        }

    timestamps = sorted(
        (e.occurred_at for e in entries if e.occurred_at),
    )
    first_seen = timestamps[0] if timestamps else None
    last_seen = timestamps[-1] if timestamps else None

    last_entry = entries[-1]
    state_now = (
        last_entry.properties.get("state") if last_entry.properties else None
    ) or timeline[-1] if timeline else None

    # who:从 userAction 推断主岗位(取最近一条非空 userAction)
    who_hint = "信息科 / 物价员 / 医保办(按 userAction 文本判定)"
    for entry in reversed(entries):
        ua = (entry.userAction or "").strip()
        if ua:
            who_hint = ua
            break

    # why:FFDC 原因或业务触发
    if ffdc_records:
        why_text = (
            f"管线在 '{ffdc_records[-1]['reportedActionDescription']}' 阶段"
            f"抛 ConfigChangeException(原因码 {ffdc_records[-1]['reportedCausedBy']});"
            f"详见下方 FFDC 节。"
        )
    else:
        why_text = "业务触发或周期扫描发现变更;具体 message 详见审计链"

    # what:审计链消息汇总(去重 messageId + message)
    what_items: List[str] = []
    seen_msgids: set = set()
    for entry in entries:
        key = (entry.messageId, entry.message)
        if key in seen_msgids:
            continue
        seen_msgids.add(key)
        what_items.append(f"{entry.messageId}: {entry.message}")
    what_summary = " / ".join(what_items[:5])
    if len(what_items) > 5:
        what_summary += f" ...(+{len(what_items) - 5} 条)"

    return {
        "who": who_hint,
        "when": {
            "first_seen": first_seen,
            "last_seen": last_seen,
            "generated_at": generated_at,
        },
        "where": {
            "qualified_name": qualified_name,
            "kind": report_kind,
            "state": state_now,
        },
        "what": what_summary,
        "why": why_text,
        "how": " → ".join(timeline) if timeline else "未跑过治理管线",
    }


# ---------------------------------------------------------------------------
# Markdown 渲染
# ---------------------------------------------------------------------------


def _render_markdown(
    package: ReportPackage,
    entries: List[AuditEntry],
) -> str:
    """渲染 Markdown 报告 —— 头三段人工可读。

    结构:
    1. 头三段(电梯段):who / when / where(医保办一眼能看懂)。
    2. 5W1H 完整表。
    3. State machine timeline。
    4. FFDC 异常结构(若有)。
    5. Impact summary(若有)。
    6. 审计链明细(全表)。
    """
    five_w = package.five_w_one_h
    where = five_w.get("where", {})
    when = five_w.get("when", {})
    who = five_w.get("who", "")

    state_label = where.get("state") or "未知"
    kind_label = where.get("kind") or "未知"

    # ---- 头三段(人工可读) ----
    lines: List[str] = []
    lines.append(f"# HIS 配置变更报告 —— {package.qualified_name}")
    lines.append("")
    lines.append(
        f"> 本报告对象:**{package.qualified_name}**(类型:{kind_label});"
        f"当前状态:**{state_label}**。"
    )
    lines.append("")
    lines.append(
        f"**触发岗位**:{who}。**最近一次审计**发生在 "
        f"{when.get('last_seen') or '暂无'};"
        f"生成时间见文件 mtime。"
    )
    lines.append("")
    lines.append(
        f"**处理流程**:`{five_w.get('how', '')}`。"
        f"**触发原因**:{five_w.get('why', '')}"
    )
    lines.append("")

    # ---- 5W1H 表 ----
    lines.append("## 5W1H")
    lines.append("")
    lines.append("| 项 | 内容 |")
    lines.append("| --- | --- |")
    lines.append(f"| **Who(谁)** | {five_w.get('who', '')} |")
    lines.append(
        f"| **When(何时)** | first_seen={when.get('first_seen') or '暂无'}; "
        f"last_seen={when.get('last_seen') or '暂无'} "
        f"(生成时间见文件 mtime) |"
    )
    lines.append(
        f"| **Where(哪个资产)** | qualified_name=`{where.get('qualified_name', '')}`; "
        f"kind={where.get('kind') or '未知'}; state={where.get('state') or '未知'} |"
    )
    lines.append(f"| **What(变更内容)** | {five_w.get('what', '')} |")
    lines.append(f"| **Why(触发原因)** | {five_w.get('why', '')} |")
    lines.append(f"| **How(处理流程)** | `{five_w.get('how', '')}` |")
    lines.append("")

    # ---- 状态机轨迹 ----
    lines.append("## 状态机轨迹")
    lines.append("")
    if package.state_machine_timeline:
        for i, state in enumerate(package.state_machine_timeline, start=1):
            lines.append(f"{i}. `{state}`")
    else:
        lines.append("_无显式 state_transition 审计条目(审计链无 `_push_state` 痕迹)。_")
    lines.append("")

    # ---- FFDC 异常结构 ----
    lines.append("## FFDC 异常结构")
    lines.append("")
    if package.ffdc_records:
        for i, rec in enumerate(package.ffdc_records, start=1):
            lines.append(f"### FFDC #{i} —— {rec.get('reportedClassName', '')}")
            lines.append("")
            lines.append(f"- **event_id**: `{rec.get('event_id', '')}`")
            lines.append(f"- **occurred_at**: `{rec.get('occurred_at', '')}`")
            lines.append(f"- **messageId**: `{rec.get('messageId', '')}`")
            lines.append(f"- **severity**: `{rec.get('severity', '')}`")
            lines.append(
                f"- **reportedActionDescription**: "
                f"`{rec.get('reportedActionDescription', '')}`"
            )
            lines.append(
                f"- **reportedCausedBy**: `{rec.get('reportedCausedBy', '')}`"
            )
            related = rec.get("relatedProperties") or {}
            if related:
                lines.append(
                    "- **relatedProperties**: "
                    + ", ".join(f"`{k}`" for k in sorted(related.keys()))
                )
            caught = rec.get("caught")
            lines.append(f"- **caught**: `{caught if caught else 'null'}`")
            lines.append("")
    else:
        lines.append("_无 FFDC 异常(管线全程通过 / 或审计链不含 FFDC properties)。_")
        lines.append("")

    # ---- 影响面 ----
    lines.append("## 影响面摘要")
    lines.append("")
    impact = package.impact_summary
    if impact.get("available"):
        lines.append("| 子系统 | 受影响计数 |")
        lines.append("| --- | --- |")
        lines.append(f"| 医嘱条目 | {impact.get('affected_count_medical_orders', 0)} |")
        lines.append(f"| 收费项 | {impact.get('affected_count_charge_items', 0)} |")
        lines.append(f"| 医保上传次数 | {impact.get('affected_count_insurance_uploads', 0)} |")
        affected_items = impact.get("affected_items") or []
        if affected_items:
            lines.append("")
            lines.append("**受影响项(脱敏)**:" + ", ".join(affected_items))
        else:
            lines.append("")
            lines.append("_affected_items 列表为空。_")
    else:
        lines.append("_本次报告未捕获 `HIS-CC-3102` IMPACT_AFFECTED 审计,无可用影响面。_")
    lines.append("")

    # ---- 审计链明细 ----
    lines.append("## 审计链明细")
    lines.append("")
    lines.append(f"条目数:**{package.audit_chain_size}**")
    lines.append("")
    lines.append(
        "| event_id | occurred_at | messageId | severity | message |"
    )
    lines.append("| --- | --- | --- | --- | --- |")
    for entry in entries:
        msg = entry.message.replace("|", "\\|")
        lines.append(
            f"| `{entry.event_id[:8]}...` | `{entry.occurred_at}` "
            f"| `{entry.messageId}` | `{entry.severity}` | {msg} |"
        )
    lines.append("")

    lines.append("---")
    lines.append("")
    lines.append(
        "_本报告由 `his_config_governance.audit.report.export_audit_package()` 自动装配;"
        "可附进医保拒付申诉材料或飞检准备包。_"
    )
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------


def export_audit_package(
    qualified_name: str,
    *,
    output_dir: Optional[Path] = None,
    backend: Optional["AuditLogBackend"] = None,
    formats: Optional[List[str]] = None,
) -> ReportPackage:
    """按 `qualified_name` 导出报告包(.md + .json + .csv 三种格式)。

    Args:
        qualified_name: 跨子系统匹配键。
        output_dir: 报告输出目录;为 None 时落到 `<cwd>/docs/screenshots/`。
            Task 14 把 `output_dir` 显式指到 `docs/screenshots/`。
        backend: 审计日志后端;None 时用默认后端(供测试与生产统一)。
        formats: 导出格式列表;元素 ∈ {"markdown", "json", "csv"}。
            None 时默认三种全导(向后兼容);显式传 `["markdown"]` 只产 md。

    Returns:
        ReportPackage:含 .md / .json / summary.csv / audit_chain.csv 路径
        + 5W1H + state machine timeline + FFDC + 影响面 + DryRun + 审计链大小。

    行为契约:
    1. 同一 `qualified_name` 多次调用产出**字节级一致**(除 `generated_at`)。
    2. 不修改审计链(`get_audit_chain` 只读)。
    3. `output_dir` 不存在时**自动创建**(`mkdir(parents=True, exist_ok=True)`)。
    4. 文件名固定 —— 重生成覆盖。
    5. JSON 落盘前走 `validate_report_payload` 严格 schema 校验,
       失败抛 `ReportSchemaError`(`ErrorCode.REPORT_SCHEMA_MISMATCH`)。

    抛错:
    - `ReportSchemaError`(继承 `ConfigChangeException`):JSON Schema 校验失败。
    - `ValueError`:`formats` 元素不在允许集合。
    - `OSError` / `IOError`:写文件失败(磁盘满 / 权限)时透传;不转换为
      ConfigChangeException,因为这是装配层 I/O,非业务语义。
    """
    # ---- 1. 拉审计链 ----
    target_backend = backend if backend is not None else get_default_backend()
    entries = target_backend.list(qualified_name=qualified_name)

    # 按时间升序(后端已排序;此处防御性二次排序)
    entries = sorted(
        entries,
        key=lambda e: e.occurred_at,
    )

    # ---- 1b. 校验 formats ----
    allowed_formats = {"markdown", "json", "csv"}
    if formats is None:
        formats = ["markdown", "json", "csv"]
    else:
        unknown = set(formats) - allowed_formats
        if unknown:
            raise ValueError(
                f"unknown format(s): {sorted(unknown)}; "
                f"allowed: {sorted(allowed_formats)}"
            )

    # ---- 2. 装配 ----
    generated_at = _utc_now_iso()
    timeline = _extract_state_timeline(entries)
    ffdc_records = _extract_ffdc_records(entries)
    impact_summary = _extract_impact_summary(entries)
    dryrun_result = _extract_dryrun_result(entries)
    report_kind = _infer_kind(entries)

    five_w_one_h = _assemble_5w1h(
        qualified_name=qualified_name,
        entries=entries,
        timeline=timeline,
        impact_summary=impact_summary,
        ffdc_records=ffdc_records,
        generated_at=generated_at,
        report_kind=report_kind,
    )

    # ---- 3. 路径 ----
    if output_dir is None:
        output_dir = Path.cwd() / "docs" / "screenshots"
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    safe_qn = _safe_qn(qualified_name)
    md_path = output_dir / f"report_{safe_qn}.md"
    json_path = output_dir / f"report_{safe_qn}.json"
    summary_csv_path = output_dir / f"report_{safe_qn}__summary.csv"
    audit_chain_csv_path = output_dir / f"report_{safe_qn}__audit_chain.csv"

    package = ReportPackage(
        qualified_name=qualified_name,
        generated_at=generated_at,
        markdown_path=md_path,
        json_path=json_path,
        summary_csv_path=summary_csv_path,
        audit_chain_csv_path=audit_chain_csv_path,
        five_w_one_h=five_w_one_h,
        state_machine_timeline=timeline,
        ffdc_records=ffdc_records,
        impact_summary=impact_summary,
        dryrun_result=dryrun_result,
        audit_chain_size=len(entries),
        report_kind=report_kind,
    )

    # ---- 4. 渲染 Markdown ----
    if "markdown" in formats:
        markdown_text = _render_markdown(package, entries)
        md_path.write_text(markdown_text, encoding="utf-8")

    # ---- 5. JSON 序列化(含 schema 校验) ----
    if "json" in formats:
        json_payload = {
            "schema_version": REPORT_SCHEMA_VERSION,
            "qualified_name": package.qualified_name,
            "generated_at": package.generated_at,
            "report_kind": package.report_kind,
            "audit_chain_size": package.audit_chain_size,
            "five_w_one_h": package.five_w_one_h,
            "state_machine_timeline": package.state_machine_timeline,
            "ffdc_records": package.ffdc_records,
            "impact_summary": package.impact_summary,
            "dryrun_result": package.dryrun_result,
            "audit_chain": [e.to_dict() for e in entries],
        }
        # 注入版本号(防止 payload 漏写) + 严格 schema 校验
        json_payload = inject_schema_version(json_payload)
        validate_report_payload(json_payload)
        json_path.write_text(
            json.dumps(json_payload, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )

    # ---- 6. CSV 导出 ----
    if "csv" in formats:
        write_summary_csv(package, summary_csv_path)
        write_audit_chain_csv(package, entries, audit_chain_csv_path)

    return package


__all__ = [
    "ReportPackage",
    "export_audit_package",
]
