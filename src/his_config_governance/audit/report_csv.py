"""CSV 扁平化报告导出 —— 供 Excel 直接打开(Task 27 深度 b)。

## 设计目标

医保办申诉岗 + 信息科飞检准备时,**不同消费者要不同格式**:

- Markdown / JSON 适合人工阅读 + 机器二次处理;
- CSV 适合 Excel 直接打开做透视 / 排序 / 跨表对比。

CSV 把 ReportPackage 的嵌套结构(5W1H / state_machine_timeline /
ffdc_records / impact_summary / audit_chain)扁平化成两张工作表级别的表:

- **`audit_chain.csv`** —— 一行一条审计;列齐(qualified_name / event_id /
  parent_event_id / messageId / severity / message / systemAction /
  userAction / occurred_at / kind / state / ffdc_class)。
- **`summary.csv`** —— 单行总览:qualified_name / report_kind /
  audit_chain_size / first_seen / last_seen / generated_at / state_now /
  impact_count_medical_orders / impact_count_charge_items /
  impact_count_insurance_uploads / ffdc_count。

## 与 JSON / Markdown 一致性

- 字段命名与 JSON 报告 `audit_chain[i]` / `five_w_one_h` 完全一致;
- 同一 `qualified_name` 多次生成内容**字节级一致**(除 `generated_at`);
- 中文 / 引号 / 逗号用 `csv.writer` 标准转义(Excel 中文 / UTF-8 BOM)。

## Excel 兼容性

- UTF-8 编码 + `utf-8-sig` BOM 让 Excel 中文不乱码;
- CRLF 行尾让 Windows Excel 正常识别。

## 反拟真数据

所有具体名称、价格、批号均使用 `EXAMPLE_*` / `<placeholder>` 占位,
**禁止**编造可被误认为真实的住院号 / 身份证号 / 处方号 / 批次号。
"""

from __future__ import annotations

import csv
import io
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover - typing only
    from his_config_governance.audit.report import ReportPackage


# ---------------------------------------------------------------------------
# Summary 表(单行总览)
# ---------------------------------------------------------------------------


SUMMARY_COLUMNS: List[str] = [
    "qualified_name",
    "report_kind",
    "audit_chain_size",
    "first_seen",
    "last_seen",
    "state_now",
    "impact_count_medical_orders",
    "impact_count_charge_items",
    "impact_count_insurance_uploads",
    "ffdc_count",
    "state_machine_timeline",
]


def build_summary_row(package: "ReportPackage") -> Dict[str, Any]:
    """把 ReportPackage 压成 summary.csv 的一行 dict。

    - `state_now`:取自 `five_w_one_h.where.state`。
    - `state_machine_timeline`:` → ` 拼接(与 Markdown 一致)。
    - `ffdc_count`:`len(ffdc_records)`。
    - 影响面三个计数:`impact_summary` 里读,`available=False` 时为 0。

    **不**含 `generated_at` 字段 —— 该字段由文件 mtime 提供,避免 CSV 不再
    字节级幂等(同一 qualified_name 多次导出文件内容一致)。
    """
    five_w = package.five_w_one_h or {}
    where = five_w.get("where") or {}
    when = five_w.get("when") or {}
    impact = package.impact_summary or {}

    return {
        "qualified_name": package.qualified_name,
        "report_kind": package.report_kind or "",
        "audit_chain_size": package.audit_chain_size,
        "first_seen": when.get("first_seen") or "",
        "last_seen": when.get("last_seen") or "",
        "state_now": where.get("state") or "",
        "impact_count_medical_orders": impact.get("affected_count_medical_orders", 0) or 0,
        "impact_count_charge_items": impact.get("affected_count_charge_items", 0) or 0,
        "impact_count_insurance_uploads": impact.get(
            "affected_count_insurance_uploads", 0
        )
        or 0,
        "ffdc_count": len(package.ffdc_records or []),
        "state_machine_timeline": " → ".join(package.state_machine_timeline or []),
    }


# ---------------------------------------------------------------------------
# Audit Chain 表(每条审计一行)
# ---------------------------------------------------------------------------


AUDIT_CHAIN_COLUMNS: List[str] = [
    "qualified_name",
    "event_id",
    "parent_event_id",
    "messageId",
    "severity",
    "message",
    "systemAction",
    "userAction",
    "occurred_at",
    "kind",
    "state",
    "ffdc_class",
]


def build_audit_chain_rows(
    package: "ReportPackage",
    entries: List[Any],
) -> List[Dict[str, Any]]:
    """把审计链扁平化成 CSV 行列表。

    每条审计一行;`kind` / `state` / `ffdc_class` 从对应审计 properties 提取。
    """
    rows: List[Dict[str, Any]] = []
    for entry in entries:
        props = entry.properties or {}
        ffdc = props.get("ffdc") if isinstance(props, dict) else None
        ffdc_class = ""
        if isinstance(ffdc, dict):
            ffdc_class = ffdc.get("reportedClassName") or ""
        rows.append(
            {
                "qualified_name": entry.qualified_name,
                "event_id": entry.event_id,
                "parent_event_id": entry.parent_event_id or "",
                "messageId": entry.messageId,
                "severity": entry.severity,
                "message": entry.message,
                "systemAction": entry.systemAction or "",
                "userAction": entry.userAction or "",
                "occurred_at": entry.occurred_at,
                "kind": (props.get("kind") if isinstance(props, dict) else None) or "",
                "state": (
                    (props.get("state") if isinstance(props, dict) else None)
                    or (props.get("to") if isinstance(props, dict) else None)
                    or ""
                ),
                "ffdc_class": ffdc_class,
            }
        )
    return rows


# ---------------------------------------------------------------------------
# 序列化 + 落盘
# ---------------------------------------------------------------------------


def _write_csv(
    path: Path,
    fieldnames: List[str],
    rows: Iterable[Dict[str, Any]],
) -> None:
    """把 rows 写成 UTF-8 BOM + CRLF 行尾的 CSV(Excel 中文不乱码)。

    Args:
        path: 落盘路径(已由调用方保证父目录存在)。
        fieldnames: 列名(决定列顺序)。
        rows: 数据行。
    """
    buf = io.StringIO()
    # csv.writer 的 lineterminator 在 Python 3.10 默认 '\r\n',显式传更稳
    writer = csv.DictWriter(
        buf,
        fieldnames=fieldnames,
        lineterminator="\r\n",
        extrasaction="ignore",
    )
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    # 用 utf-8-sig 写文件 —— Excel 中文不乱码
    path.write_bytes(buf.getvalue().encode("utf-8-sig"))


def write_summary_csv(
    package: "ReportPackage",
    output_path: Path,
) -> Path:
    """把 ReportPackage 写成 summary.csv(单行总览)。

    Args:
        package: 报告包。
        output_path: .csv 文件绝对路径(父目录须存在)。

    Returns:
        实际写入的 path。
    """
    output_path = Path(output_path)
    row = build_summary_row(package)
    _write_csv(output_path, SUMMARY_COLUMNS, [row])
    return output_path


def write_audit_chain_csv(
    package: "ReportPackage",
    entries: List[Any],
    output_path: Path,
) -> Path:
    """把审计链写成 audit_chain.csv(每条审计一行)。

    Args:
        package: 报告包(用于 qualified_name 复用)。
        entries: AuditEntry 列表(同 report.py 装配来源)。
        output_path: .csv 文件绝对路径。

    Returns:
        实际写入的 path。
    """
    output_path = Path(output_path)
    rows = build_audit_chain_rows(package, entries)
    _write_csv(output_path, AUDIT_CHAIN_COLUMNS, rows)
    return output_path


__all__ = [
    "SUMMARY_COLUMNS",
    "AUDIT_CHAIN_COLUMNS",
    "build_summary_row",
    "build_audit_chain_rows",
    "write_summary_csv",
    "write_audit_chain_csv",
]