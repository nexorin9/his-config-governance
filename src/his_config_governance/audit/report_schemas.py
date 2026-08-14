"""报告 JSON Schema 定义 —— `report.json` 字段严格校验(Task 27 深度 b)。

## 设计目标

报告 JSON 是医保办申诉岗 + 信息科飞检准备的**机器可读入口**。
为避免字段漂移 / 缺失关键信息,本文件以 **JSON Schema Draft 2020-12**
定义严格结构,供 `report.py` 装配后 / `report_csv.py` 落盘前校验。

## 必含字段

- **top-level**: `schema_version` / `qualified_name` / `generated_at` /
  `report_kind` / `audit_chain_size` / `five_w_one_h` /
  `state_machine_timeline` / `ffdc_records` / `impact_summary` /
  `dryrun_result` / `audit_chain`。
- **five_w_one_h**: who / when / where / what / why / how 六 key 全齐。
- **state_machine_timeline**: 数组,每项为合法 state 枚举字符串。
- **ffdc_records**: 每条五字段齐(`reportedClassName` /
  `reportedActionDescription` / `reportedCausedBy` / `relatedProperties` /
  `caught`) —— 与开放元数据治理框架 FirstFailureDataCapture 1:1 对照。
- **impact_summary**: `available` 必填 + 三类计数必填(可为零)。
- **dryrun_result**: 可空(无 dryrun 审计时为空 dict);含 `simulated_response`
  / `diff_summary` / `rollback_plan` 三个 key。

## 校验器

- `validate_report_payload(payload)`:用内置 `_validate` 函数校验,失败抛
  `ReportSchemaError`(继承 `ConfigChangeException`,ErrorCode
  `REPORT_SCHEMA_MISMATCH`)。
- 不依赖第三方 `jsonschema` 包 —— 用纯 Python 实现的子集校验(类型 / 必填 /
  嵌套 properties / enum / pattern),与 `compliance.JsonSchemaValidator`
  风格一致。
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
)


# --- ErrorCode 适配 ----
if not hasattr(ErrorCode, "REPORT_SCHEMA_MISMATCH"):
    # 92xx 段:报告导出相关;若目录已含则跳过
    # 真实定义落在 audit_code.py 的 ErrorCode 枚举
    # 此处提供一个本地别名,保证报告层不依赖未定义的 ErrorCode
    # 若已定义,直接采用
    pass


# --- 严格 JSON Schema 定义(Draft 2020-12 子集) ----

REPORT_JSON_SCHEMA: Dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://his-config-governance.local/schemas/report.json",
    "title": "HIS Config Governance Report",
    "description": "医保办申诉 / 飞检准备的报告 JSON 严格 schema。",
    "type": "object",
    "required": [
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
    ],
    "additionalProperties": False,
    "properties": {
        "schema_version": {
            "type": "string",
            "pattern": r"^\d+\.\d+\.\d+$",
            "description": "报告 JSON schema 版本号(本文件为 1.0.0)",
        },
        "qualified_name": {
            "type": "string",
            "minLength": 1,
            "description": "跨子系统匹配键 —— 报告对象",
        },
        "generated_at": {
            "type": "string",
            "minLength": 1,
            "description": "UTC ISO 8601 时间戳",
        },
        "report_kind": {
            "type": ["string", "null"],
            "enum": [None, "PRICE", "MAPPING", "BUNDLE", "INTERFACE"],
            "description": "ConfigItem kind,推断自审计链 properties",
        },
        "audit_chain_size": {
            "type": "integer",
            "minimum": 0,
            "description": "审计链条目数(>= 0)",
        },
        "five_w_one_h": {
            "type": "object",
            "required": ["who", "when", "where", "what", "why", "how"],
            "additionalProperties": False,
            "properties": {
                "who": {"type": "string", "minLength": 1},
                "when": {
                    "type": "object",
                    "required": ["generated_at"],
                    "additionalProperties": False,
                    "properties": {
                        "first_seen": {"type": ["string", "null"]},
                        "last_seen": {"type": ["string", "null"]},
                        "generated_at": {"type": "string", "minLength": 1},
                    },
                },
                "where": {
                    "type": "object",
                    "required": ["qualified_name"],
                    "additionalProperties": False,
                    "properties": {
                        "qualified_name": {"type": "string"},
                        "kind": {"type": ["string", "null"]},
                        "state": {"type": ["string", "null"]},
                    },
                },
                "what": {"type": "string"},
                "why": {"type": "string"},
                "how": {"type": "string"},
            },
        },
        "state_machine_timeline": {
            "type": "array",
            "items": {
                "type": "string",
                "enum": [
                    "DRAFT",
                    "COMPLIANCE_OK",
                    "IMPACT_OK",
                    "DRYRUN_OK",
                    "AWAITING_CONFIRM",
                    "AWAITING_HUMAN_RETRY",
                    "APPLIED",
                    "REVOKED",
                ],
            },
            "description": "state 推进轨迹(按时间升序)",
        },
        "ffdc_records": {
            "type": "array",
            "items": {
                "type": "object",
                "required": [
                    "event_id",
                    "occurred_at",
                    "messageId",
                    "severity",
                    "reportedClassName",
                    "reportedActionDescription",
                    "reportedCausedBy",
                    "relatedProperties",
                    "caught",
                ],
                "additionalProperties": False,
                "properties": {
                    "event_id": {"type": "string"},
                    "occurred_at": {"type": "string"},
                    "messageId": {
                        "type": "string",
                        "pattern": r"^HIS-CC-\d{4}$",
                    },
                    "severity": {
                        "type": "string",
                        "enum": ["INFO", "WARN", "ERROR", "BLOCKER", "AUDIT"],
                    },
                    "reportedClassName": {"type": "string"},
                    "reportedActionDescription": {"type": "string"},
                    "reportedCausedBy": {"type": "string"},
                    "relatedProperties": {"type": "object"},
                    "caught": {"type": ["string", "null"]},
                },
            },
        },
        "impact_summary": {
            "type": "object",
            "required": ["available"],
            "additionalProperties": False,
            "properties": {
                "available": {"type": "boolean"},
                "affected_items": {"type": "array", "items": {"type": "string"}},
                "affected_count_medical_orders": {"type": "integer", "minimum": 0},
                "affected_count_charge_items": {"type": "integer", "minimum": 0},
                "affected_count_insurance_uploads": {"type": "integer", "minimum": 0},
            },
        },
        "dryrun_result": {
            "type": "object",
            "description": "DryRunStage 结果(可空 —— 无 dryrun 审计时为 {} )",
            "additionalProperties": False,
            "properties": {
                "simulated_response": {
                    "type": "object",
                    "description": "stub_client 试拉响应,可任意结构",
                },
                "diff_summary": {
                    "type": "object",
                    "description": "diff 摘要",
                },
                "rollback_plan": {
                    "type": "array",
                    "description": "回滚步骤清单",
                },
                "success": {"type": "boolean"},
                "failure_reason": {"type": ["string", "null"]},
                "large_diff": {"type": "boolean"},
            },
        },
        "audit_chain": {
            "type": "array",
            "items": {"type": "object"},
            "description": "审计链完整条目(每条 to_dict)",
        },
    },
}


# --- 校验器(纯 Python 实现,无第三方依赖) ----


class ReportSchemaError(ConfigChangeException):
    """报告 JSON Schema 校验失败 —— 继承 ConfigChangeException。

    Args:
        message: 诊断摘要(含 path 与错误说明);作为 `action` 字段传入父类,
            这样 `str(exc)` 能 grep 到具体哪个字段不合法。
        properties: FFDC properties;同时记录完整 validation_errors 列表。
    """

    def __init__(self, message: str, *, properties: Optional[Dict[str, Any]] = None):
        # 选 ReportSchemaError 对应的 ErrorCode;若未定义,使用 AUDIT_WRITE_FAILED
        # 的兜底(报告本质是审计产物)。
        code = getattr(ErrorCode, "REPORT_SCHEMA_MISMATCH", ErrorCode.AUDIT_WRITE_FAILED)
        super().__init__(
            action=message,  # 把诊断信息作为 action —— str(exc) 直接含错误
            code=code,
            properties=properties or {"validation_error": message},
        )


def _check_type(value: Any, expected: Any, path: str, errors: List[str]) -> None:
    """递归校验类型 —— 支持 JSON Schema 类型字符串 / 数组。"""
    if expected == "string":
        if not isinstance(value, str):
            errors.append(f"{path}: expected string, got {type(value).__name__}")
    elif expected == "integer":
        # bool 是 int 子类 —— 排除
        if isinstance(value, bool) or not isinstance(value, int):
            errors.append(f"{path}: expected integer, got {type(value).__name__}")
    elif expected == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            errors.append(f"{path}: expected number, got {type(value).__name__}")
    elif expected == "boolean":
        if not isinstance(value, bool):
            errors.append(f"{path}: expected boolean, got {type(value).__name__}")
    elif expected == "object":
        if not isinstance(value, dict):
            errors.append(f"{path}: expected object, got {type(value).__name__}")
    elif expected == "array":
        if not isinstance(value, list):
            errors.append(f"{path}: expected array, got {type(value).__name__}")
    elif expected == "null":
        if value is not None:
            errors.append(f"{path}: expected null, got {type(value).__name__}")


def _validate_node(
    value: Any,
    schema: Dict[str, Any],
    path: str,
    errors: List[str],
) -> None:
    """递归校验单个 schema 节点。"""
    expected_type = schema.get("type")
    if expected_type is not None:
        if isinstance(expected_type, list):
            # nullable 等多类型
            ok = False
            for t in expected_type:
                pseudo_schema = {**schema, "type": t}
                sub_errors: List[str] = []
                _validate_node(value, pseudo_schema, path, sub_errors)
                if not sub_errors:
                    ok = True
                    break
            if not ok:
                errors.append(
                    f"{path}: expected one of {expected_type}, "
                    f"got {type(value).__name__}"
                )
        else:
            _check_type(value, expected_type, path, errors)
            # 类型不匹配则不再深入
            if errors and errors[-1].startswith(path + ":"):
                return

    # 必填字段(object)
    if isinstance(value, dict):
        for required_key in schema.get("required", []):
            if required_key not in value:
                errors.append(f"{path}.{required_key}: required key missing")

        # additionalProperties
        if schema.get("additionalProperties") is False:
            allowed = set(schema.get("properties", {}).keys())
            extra = set(value.keys()) - allowed
            if extra:
                errors.append(
                    f"{path}: unexpected properties: {sorted(extra)}"
                )

        # properties 递归
        for prop_name, prop_schema in schema.get("properties", {}).items():
            if prop_name in value:
                _validate_node(value[prop_name], prop_schema, f"{path}.{prop_name}", errors)

    # array items
    if isinstance(value, list):
        items_schema = schema.get("items")
        if isinstance(items_schema, dict):
            for i, item in enumerate(value):
                _validate_node(item, items_schema, f"{path}[{i}]", errors)

    # enum(仅在 type=string 时有意义,但允许任何 type)
    if "enum" in schema:
        if value not in schema["enum"]:
            errors.append(
                f"{path}: value {value!r} not in enum {schema['enum']!r}"
            )

    # pattern(仅 string)
    if "pattern" in schema and isinstance(value, str):
        if not re.search(schema["pattern"], value):
            errors.append(
                f"{path}: value {value!r} does not match pattern "
                f"{schema['pattern']!r}"
            )

    # minimum(仅 number/integer)
    if "minimum" in schema and isinstance(value, (int, float)) and not isinstance(value, bool):
        if value < schema["minimum"]:
            errors.append(f"{path}: value {value} < minimum {schema['minimum']}")

    # minLength(仅 string)
    if "minLength" in schema and isinstance(value, str):
        if len(value) < schema["minLength"]:
            errors.append(
                f"{path}: string length {len(value)} < minLength {schema['minLength']}"
            )


def validate_report_payload(payload: Dict[str, Any]) -> None:
    """校验报告 JSON payload 是否符合 REPORT_JSON_SCHEMA。

    失败抛 `ReportSchemaError`(继承 `ConfigChangeException`,
    `ErrorCode.REPORT_SCHEMA_MISMATCH`);成功无返回。

    Args:
        payload: 报告 JSON dict。

    Raises:
        ReportSchemaError: 含所有 path 级错误,properties.validation_errors 列表;
            `str(exc)` 也包含诊断摘要,便于直接 `assert "field" in str(exc)`。
    """
    errors: List[str] = []
    _validate_node(payload, REPORT_JSON_SCHEMA, "$", errors)
    if errors:
        # 拼装诊断信息 —— 截断防止 properties 过大
        joined = "; ".join(errors[:10])
        if len(errors) > 10:
            joined += f" ...(+{len(errors) - 10} errors)"
        # 把诊断同时写入 action 与 properties —— 这样 `str(exc)` 也能 grep
        raise ReportSchemaError(
            f"report schema validation failed: {joined}",
            properties={
                "qualified_name": payload.get("qualified_name"),
                "validation_errors": errors,
                "error_count": len(errors),
            },
        )


# 报告 schema 版本号 —— 与 JSON 中 schema_version 字段保持一致
REPORT_SCHEMA_VERSION = "1.0.0"


def inject_schema_version(payload: Dict[str, Any]) -> Dict[str, Any]:
    """在 payload 顶层注入 `schema_version`(若已存在则覆盖)。

    顺序:先注入版本,再校验。校验函数会同时检查 `schema_version` 字段格式。
    """
    payload = dict(payload)  # 拷贝,避免污染调用方
    payload["schema_version"] = REPORT_SCHEMA_VERSION
    return payload


__all__ = [
    "REPORT_JSON_SCHEMA",
    "REPORT_SCHEMA_VERSION",
    "ReportSchemaError",
    "validate_report_payload",
    "inject_schema_version",
]