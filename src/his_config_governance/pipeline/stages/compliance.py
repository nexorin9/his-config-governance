"""合规校验阶段深度版 —— JSON Schema 校验 + YAML 规则包。

## 源产品对照（spec.md → ## 开源对照 → 合规校验引擎）

源仓库的治理管线以"survey action service"为单位组合;每个 service 都可加载
自身规则集。本模块把"按 kind 加载规则集"做成"按 kind 加载 YAML 包 + 内置
JSON Schema 校验",与源框架 service-per-kind 风格对齐。

## 模块拆解

| 组件                    | 作用                                       |
| ----------------------- | ------------------------------------------ |
| `ComplianceRule`        | 单条 YAML 规则 dataclass 表达              |
| `ComplianceRuleRegistry`| 按 kind 加载/缓存规则集                    |
| `ComplianceFinding`     | 命中规则后的 finding(已在 stages.py 复用)  |
| `ComplianceCheckOutcome`| 阶段结果枚举:OK / WARN / BLOCKER           |
| `ComplianceStage`       | 阶段类:JSON Schema + YAML rules + 抛出      |

## JSON Schema 子集

为避免引入额外依赖(`jsonschema` 不在 requirements),本模块实现一个**最小子集**
的 JSON Schema validator,覆盖价表 / 对码 / 套餐 / 接口场景的实际需求:

- `type` (`string` / `number` / `integer` / `boolean` / `array` / `object`)
- `required` 数组
- `properties` 字段类型约束
- `enum` 白名单
- `pattern` 正则
- `minimum` / `maximum` 数值边界
- `minItems` / `maxItems` 数组长度

校验失败的字段会作为 finding 输出(severity=BLOCKER, code=COMPLIANCE_PAYLOAD_INVALID)。

## YAML 规则 check 子集

每条规则 `check` 字段支持:

- `required` / `non_blank` —— 字段必填或非空白
- `non_negative` —— 数值 ≥ 0
- `min:<n>` / `max:<n>` —— 数值边界
- `enum:v1,v2,...` —— 白名单
- `pattern:<regex>` —— 正则
- `date_order:A,B` —— A 早于 B (ISO8601 字符串)
- `min_items:<n>` —— 列表长度
- `max_days_old:<n>` —— 距今不超过 n 天 (ISO8601 字符串)
- `no_duplicate_codes` —— 列表元素互异

## 与 `pipeline/stages.py` 的关系

- 骨架版 `ComplianceStage` 在 `stages.py` —— 仅接外部 `rule_check` 回调。
- **本模块** 提供**深度版** `ComplianceStage` —— 自加载 YAML + 自实现 JSON Schema;
  与骨架版同形 (start/execute/disconnect + findings + last_severity)。
- `pipeline/stages/__init__.py` 通过别名把本模块的 `ComplianceStage` 覆盖到
  `pipeline` 命名空间,以便 `pipeline.stages.ComplianceStage` / `pipeline.ComplianceStage`
  都指向深度版。

## 异常与审计

- 任一 BLOCKER 命中 → 抛 `ConfigChangeException(ErrorCode.COMPLIANCE_RULE_BLOCKER)`,
  FFDC 五字段 + findings 全量在 relatedProperties 内(脱敏后)。
- WARN/INFO/ERROR 仅入 findings,不抛异常;管线继续。
- YAML 加载失败抛 `ErrorCode.COMPLIANCE_RULE_LOAD_FAILED`。
"""

from __future__ import annotations

import datetime as _dt
import logging
import os
import re
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

import yaml

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
# 注意:避免循环导入 —— 直接从 stages_skeleton 导入基类与 finding,
# 不走 stages 包 (stages 包在 init 中又会导入本模块)。
from his_config_governance.pipeline.stages.stages_skeleton import (
    ComplianceFinding,
    PipelineStage,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# JSON Schema 子集:最小校验器
# ---------------------------------------------------------------------------


class SchemaValidationError(Exception):
    """JSON Schema 校验失败。

    仅承载字段路径 + 原因 + 失败值;调用方决定是否包装为 finding / ConfigChangeException。
    """

    def __init__(self, path: str, reason: str, value: Any = None) -> None:
        self.path = path
        self.reason = reason
        self.value = value
        super().__init__(f"at {path!r}: {reason}")


def _get_by_path(payload: Mapping[str, Any], dotted: str) -> Tuple[bool, Any]:
    """从 payload 取字段值;支持 a.b.c 路径与 a[0].b 索引语法。

    返回 (found, value)。未找到 → (False, None)。
    """
    if not dotted:
        return True, payload
    # 简单路径拆分:先按 . 再处理 [idx]
    cur: Any = payload
    token = ""
    i = 0
    path_tokens: List[str] = []
    while i < len(dotted):
        ch = dotted[i]
        if ch == ".":
            if token:
                path_tokens.append(token)
                token = ""
        elif ch == "[":
            if token:
                path_tokens.append(token)
                token = ""
            # 找 ]
            j = dotted.find("]", i)
            if j == -1:
                path_tokens.append(dotted[i:])
                break
            idx_str = dotted[i + 1 : j]
            path_tokens.append(f"[{idx_str}]")
            i = j
        else:
            token += ch
        i += 1
    if token:
        path_tokens.append(token)

    cur = payload
    for tok in path_tokens:
        if tok.startswith("[") and tok.endswith("]"):
            idx_str = tok[1:-1]
            try:
                idx = int(idx_str)
            except ValueError:
                return False, None
            if not isinstance(cur, list) or idx >= len(cur) or idx < -len(cur):
                return False, None
            cur = cur[idx]
        else:
            if not isinstance(cur, Mapping) or tok not in cur:
                return False, None
            cur = cur[tok]
    return True, cur


class JsonSchemaValidator:
    """最小 JSON Schema 子集校验器。

    支持: `type` / `required` / `properties` / `enum` / `pattern` /
    `minimum` / `maximum` / `minItems` / `maxItems`。
    """

    _TYPE_COERCERS = {
        "string": str,
        "number": (int, float),
        "integer": int,
        "boolean": bool,
        "array": list,
        "object": dict,
    }

    def __init__(self, schema: Mapping[str, Any]) -> None:
        self.schema = dict(schema)

    def validate(self, payload: Mapping[str, Any]) -> List[SchemaValidationError]:
        errors: List[SchemaValidationError] = []
        self._validate_node(payload, self.schema, "$", errors)
        return errors

    # ---- 内部 ----

    def _validate_node(
        self,
        value: Any,
        schema: Mapping[str, Any],
        path: str,
        errors: List[SchemaValidationError],
    ) -> None:
        # type 校验
        if "type" in schema:
            expected = schema["type"]
            py_type = self._TYPE_COERCERS.get(expected)
            if py_type is None:
                errors.append(
                    SchemaValidationError(path, f"未知 type: {expected!r}")
                )
            elif expected == "integer" and isinstance(value, bool):
                # bool 是 int 子类,JSON Schema 不视为 integer
                errors.append(
                    SchemaValidationError(path, f"类型不匹配: 期望 integer, 实际 {type(value).__name__}")
                )
            elif expected == "number" and isinstance(value, bool):
                errors.append(
                    SchemaValidationError(path, f"类型不匹配: 期望 number, 实际 {type(value).__name__}")
                )
            elif not isinstance(value, py_type):
                errors.append(
                    SchemaValidationError(
                        path, f"类型不匹配: 期望 {expected}, 实际 {type(value).__name__}"
                    )
                )

        # enum 校验
        if "enum" in schema and value not in schema["enum"]:
            errors.append(
                SchemaValidationError(path, f"值不在 enum 白名单: {value!r}", value)
            )

        # pattern
        if "pattern" in schema and isinstance(value, str):
            pat = schema["pattern"]
            try:
                if not re.search(pat, value):
                    errors.append(
                        SchemaValidationError(
                            path, f"未匹配 pattern {pat!r}: {value!r}", value
                        )
                    )
            except re.error:
                errors.append(
                    SchemaValidationError(path, f"pattern 非法: {pat!r}")
                )

        # 数值边界
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            if "minimum" in schema and value < schema["minimum"]:
                errors.append(
                    SchemaValidationError(
                        path, f"值 < minimum({schema['minimum']}): {value}", value
                    )
                )
            if "maximum" in schema and value > schema["maximum"]:
                errors.append(
                    SchemaValidationError(
                        path, f"值 > maximum({schema['maximum']}): {value}", value
                    )
                )

        # array
        if isinstance(value, list):
            if "minItems" in schema and len(value) < schema["minItems"]:
                errors.append(
                    SchemaValidationError(
                        path, f"len < minItems({schema['minItems']}): {len(value)}", value
                    )
                )
            if "maxItems" in schema and len(value) > schema["maxItems"]:
                errors.append(
                    SchemaValidationError(
                        path, f"len > maxItems({schema['maxItems']}): {len(value)}", value
                    )
                )

        # object 字段类型约束
        if isinstance(value, Mapping) and "properties" in schema:
            for fname, fschema in schema["properties"].items():
                if fname in value:
                    self._validate_node(
                        value[fname], fschema, f"{path}.{fname}", errors
                    )

        # required (顶层)
        if isinstance(value, Mapping) and "required" in schema:
            for req in schema["required"]:
                if req not in value:
                    errors.append(
                        SchemaValidationError(f"{path}.{req}", "字段必填但缺失")
                    )


# ---------------------------------------------------------------------------
# YAML 规则包
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ComplianceRule:
    """单条 YAML 规则。

    Attributes:
        code: 规则编号(局部唯一,与审计 messageId 拼前缀 PR-/MAP-/BND-/IFC-)。
        severity: 严重级。
        field: 字段路径(简单点号语法;a.b.c;a[0].b);缺省 = 整个 payload。
        check: 表达式字符串(`required` / `non_blank` / `non_negative` / ...)
        message: 人可读说明。
        system_action: 系统在命中时该做什么。
        user_action: 业务人员该做什么。
    """

    code: str
    severity: Severity
    field: str
    check: str
    message: str
    system_action: str
    user_action: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity.value,
            "field": self.field,
            "check": self.check,
            "message": self.message,
            "system_action": self.system_action,
            "user_action": self.user_action,
        }


class ComplianceRuleRegistry:
    """按 kind 加载并缓存 YAML 规则集。"""

    # 规则文件命名规约: <kind_lowercase>_compliance.yaml
    _KIND_TO_FILE = {
        HisConfigItemKind.PRICE: "price_compliance.yaml",
        HisConfigItemKind.MAPPING: "mapping_compliance.yaml",
        HisConfigItemKind.BUNDLE: "bundle_compliance.yaml",
        HisConfigItemKind.INTERFACE: "interface_compliance.yaml",
    }

    def __init__(self, rules_dir: Union[str, Path, None] = None) -> None:
        if rules_dir is None:
            # 默认:本文件所在目录的 rules/ 子目录
            here = Path(__file__).resolve().parent
            rules_dir = here / "rules"
        self._rules_dir = Path(rules_dir)
        self._cache: Dict[HisConfigItemKind, List[ComplianceRule]] = {}

    @property
    def rules_dir(self) -> Path:
        return self._rules_dir

    def load(self, kind: HisConfigItemKind) -> List[ComplianceRule]:
        """加载指定 kind 的规则集(缓存命中即返回缓存)。"""
        if kind in self._cache:
            return list(self._cache[kind])

        filename = self._KIND_TO_FILE.get(kind)
        if filename is None:
            raise ConfigChangeException(
                action=f"load compliance rules for kind {kind.value}",
                code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                properties={"kind": kind.value, "reason": "unsupported_kind"},
            )
        path = self._rules_dir / filename
        if not path.exists():
            raise ConfigChangeException(
                action=f"load compliance rules for kind {kind.value}",
                code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                properties={
                    "kind": kind.value,
                    "expected_path": str(path),
                    "reason": "rules_file_not_found",
                },
            )

        try:
            with path.open("r", encoding="utf-8") as fh:
                raw = yaml.safe_load(fh) or {}
        except (yaml.YAMLError, OSError) as exc:
            raise ConfigChangeException(
                action=f"load compliance rules for kind {kind.value}",
                code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                properties={"kind": kind.value, "path": str(path)},
                caused_by=exc,
            ) from exc

        rules = self._parse_rules(raw, kind)
        self._cache[kind] = rules
        _LOGGER.info(
            "compliance rules loaded: kind=%s count=%d path=%s",
            kind.value,
            len(rules),
            path,
        )
        return list(rules)

    def invalidate(self, kind: Optional[HisConfigItemKind] = None) -> None:
        """清缓存(测试或 hot-reload 用)。kind=None 清全部。"""
        if kind is None:
            self._cache.clear()
        else:
            self._cache.pop(kind, None)

    # ---- 内部 ----

    @staticmethod
    def _parse_rules(
        raw: Mapping[str, Any], kind: HisConfigItemKind
    ) -> List[ComplianceRule]:
        rules_raw = raw.get("rules")
        if not isinstance(rules_raw, list) or not rules_raw:
            raise ConfigChangeException(
                action=f"parse compliance rules for kind {kind.value}",
                code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                properties={"reason": "rules_missing_or_empty"},
            )

        seen_codes: set = set()
        parsed: List[ComplianceRule] = []
        for entry in rules_raw:
            if not isinstance(entry, Mapping):
                raise ConfigChangeException(
                    action=f"parse compliance rules for kind {kind.value}",
                    code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                    properties={"reason": "rule_not_mapping", "entry": str(entry)[:80]},
                )
            try:
                rule = ComplianceRule(
                    code=str(entry["code"]),
                    severity=Severity(str(entry["severity"]).upper()),
                    field=str(entry.get("field", "$")),
                    check=str(entry["check"]),
                    message=str(entry.get("message", "")),
                    system_action=str(entry.get("system_action", "")),
                    user_action=str(entry.get("user_action", "")),
                )
            except KeyError as exc:
                raise ConfigChangeException(
                    action=f"parse compliance rules for kind {kind.value}",
                    code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                    properties={"reason": "missing_key", "key": str(exc)},
                ) from exc
            except ValueError as exc:
                raise ConfigChangeException(
                    action=f"parse compliance rules for kind {kind.value}",
                    code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                    properties={
                        "reason": "invalid_severity",
                        "severity": entry.get("severity"),
                    },
                ) from exc

            if rule.code in seen_codes:
                raise ConfigChangeException(
                    action=f"parse compliance rules for kind {kind.value}",
                    code=ErrorCode.COMPLIANCE_RULE_LOAD_FAILED,
                    properties={"reason": "duplicate_code", "code": rule.code},
                )
            seen_codes.add(rule.code)
            parsed.append(rule)
        return parsed


# ---------------------------------------------------------------------------
# 内置 JSON Schema(按 kind) —— 与 contracts/*.json 字段契约对齐
# ---------------------------------------------------------------------------


_BUILTIN_SCHEMAS: Dict[HisConfigItemKind, Dict[str, Any]] = {
    HisConfigItemKind.PRICE: {
        "type": "object",
        "required": ["item_code", "unit_price"],
        "properties": {
            "item_code": {"type": "string", "pattern": "^[A-Za-z0-9_\\-]{1,64}$"},
            "name": {"type": "string"},
            # unit_price 仅校验类型;非负由 YAML PRC-POS-001 负责(WARN 级)。
            "unit_price": {"type": "number"},
            "effective_from": {"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$"},
            "effective_to": {"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$"},
            "source": {"type": "string"},
            "category": {
                "type": "string",
                "enum": [
                    "诊查",
                    "治疗",
                    "检查",
                    "检验",
                    "手术",
                    "麻醉",
                    "卫生材料",
                    "药品",
                    "床位",
                    "护理",
                    "其他",
                ],
            },
        },
    },
    HisConfigItemKind.MAPPING: {
        "type": "object",
        "required": ["his_code", "insurance_code"],
        "properties": {
            "his_code": {"type": "string"},
            "insurance_code": {"type": "string"},
            "insurance_name": {"type": "string"},
            "last_reviewed_by": {"type": "string"},
            "last_reviewed_at": {"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$"},
        },
    },
    HisConfigItemKind.BUNDLE: {
        "type": "object",
        "required": ["bundle_code", "items"],
        "properties": {
            "bundle_code": {"type": "string"},
            "items": {"type": "array", "minItems": 1, "items": {"type": "object"}},
            "effective_from": {"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$"},
            # bundle_price 仅校验类型;非负由 YAML BND-CST-001 负责(WARN 级)。
            "bundle_price": {"type": "number"},
        },
    },
    HisConfigItemKind.INTERFACE: {
        "type": "object",
        "required": ["interface_id", "endpoint", "schema_hash"],
        "properties": {
            "interface_id": {"type": "string"},
            "endpoint": {"type": "string", "pattern": "^https?://"},
            "schema_hash": {"type": "string", "pattern": "^[A-Fa-f0-9]{8,64}$"},
            "vendor": {"type": "string"},
            "owner": {"type": "string"},
            "last_verified_at": {
                "type": "string",
                "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
            },
        },
    },
}


# ---------------------------------------------------------------------------
# 检查引擎 —— 把 rule.check 翻译成 finding 列表
# ---------------------------------------------------------------------------


def _eval_check(
    rule: ComplianceRule, payload: Mapping[str, Any]
) -> Optional[ComplianceFinding]:
    """评估单条规则;返回 finding 或 None(未命中)。

    - **必填/非空白** 类命中 → field 对应值缺失/为空白。
    - **数值边界** / **enum** / **pattern** 命中 → 字段值不合规。
    - **date_order** / **min_items** / **max_days_old** / **no_duplicate_codes** →
      跨字段 / 跨结构判定。
    """
    found, value = _get_by_path(payload, rule.field)
    check = rule.check

    # ----- 单字段类 -----
    if check == "required":
        if not found:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        if value is None or (isinstance(value, str) and not value.strip()):
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    if check == "non_blank":
        if not found:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        if not isinstance(value, str) or not value.strip():
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    if check == "non_negative":
        if not found:
            return None  # 非必填,缺值交给 required 检查
        if isinstance(value, bool):
            return None  # bool 不视作数字
        if not isinstance(value, (int, float)):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"字段应为数值但类型为 {type(value).__name__}: {rule.message}",
                field=rule.field,
            )
        if value < 0:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    # ----- 数值/枚举/正则 类 -----
    if check.startswith("min:"):
        threshold = _parse_float_arg(check, "min:")
        if threshold is None:
            return None
        if not found:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"字段应为数值但类型为 {type(value).__name__}: {rule.message}",
                field=rule.field,
            )
        if value < threshold:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    if check.startswith("max:"):
        threshold = _parse_float_arg(check, "max:")
        if threshold is None:
            return None
        if not found:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"字段应为数值但类型为 {type(value).__name__}: {rule.message}",
                field=rule.field,
            )
        if value > threshold:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    if check.startswith("enum:"):
        choices = [c for c in check[len("enum:"):].split(",") if c]
        if not found:
            return None
        if value not in choices:
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"值 {value!r} 不在白名单 {choices}: {rule.message}",
                field=rule.field,
            )
        return None

    if check.startswith("pattern:"):
        pat = check[len("pattern:"):]
        if not found:
            return None
        if not isinstance(value, str):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"字段应为字符串但类型为 {type(value).__name__}: {rule.message}",
                field=rule.field,
            )
        try:
            if not re.search(pat, value):
                return ComplianceFinding(
                    code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
                )
        except re.error:
            return None
        return None

    # ----- 跨字段/结构 类 -----
    if check.startswith("date_order:"):
        # date_order:A,B —— A 必须早于或等于 B (ISO8601 字符串)
        parts = check[len("date_order:"):].split(",")
        if len(parts) != 2:
            return None
        a_field, b_field = parts[0].strip(), parts[1].strip()
        a_found, a_val = _get_by_path(payload, a_field)
        b_found, b_val = _get_by_path(payload, b_field)
        if not (a_found and b_found):
            return None
        if not (isinstance(a_val, str) and isinstance(b_val, str)):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"日期字段类型错误: {rule.message}",
                field=f"{a_field},{b_field}",
            )
        try:
            a_date = _dt.date.fromisoformat(a_val)
            b_date = _dt.date.fromisoformat(b_val)
        except ValueError:
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"日期格式非 ISO8601: {rule.message}",
                field=f"{a_field},{b_field}",
            )
        if a_date > b_date:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=f"{a_field},{b_field}"
            )
        return None

    if check.startswith("min_items:"):
        threshold = _parse_int_arg(check, "min_items:")
        if threshold is None:
            return None
        if not found:
            return None
        if not isinstance(value, list):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"字段应为列表但类型为 {type(value).__name__}: {rule.message}",
                field=rule.field,
            )
        if len(value) < threshold:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    if check.startswith("max_days_old:"):
        max_days = _parse_int_arg(check, "max_days_old:")
        if max_days is None:
            return None
        if not found:
            return None
        if not isinstance(value, str):
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"日期字段应为字符串: {rule.message}",
                field=rule.field,
            )
        try:
            d = _dt.date.fromisoformat(value)
        except ValueError:
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"日期格式非 ISO8601: {rule.message}",
                field=rule.field,
            )
        today = _dt.date.today()
        age = (today - d).days
        if age > max_days:
            return ComplianceFinding(
                code=rule.code, severity=rule.severity, message=rule.message, field=rule.field
            )
        return None

    if check == "no_duplicate_codes":
        if not found:
            return None
        if not isinstance(value, list):
            return None
        seen = set()
        dups = set()
        for entry in value:
            if isinstance(entry, Mapping):
                code = entry.get("item_code") or entry.get("code")
                if code is not None:
                    if code in seen:
                        dups.add(code)
                    seen.add(code)
        if dups:
            return ComplianceFinding(
                code=rule.code,
                severity=rule.severity,
                message=f"重复编码 {sorted(dups)}: {rule.message}",
                field=rule.field,
            )
        return None

    # ----- 未知 check 形式 -----
    return None


def _parse_float_arg(check: str, prefix: str) -> Optional[float]:
    tail = check[len(prefix):]
    try:
        return float(tail)
    except ValueError:
        return None


def _parse_int_arg(check: str, prefix: str) -> Optional[int]:
    tail = check[len(prefix):]
    try:
        return int(tail)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# 阶段结果枚举
# ---------------------------------------------------------------------------


class ComplianceCheckOutcome(Enum):
    """合规校验阶段结果(决定是否阻塞管线)。

    - OK: 无任何 finding 或仅 INFO/WARN → 管线继续。
    - BLOCKER: 有 BLOCKER finding → 抛 ConfigChangeException。
    """

    OK = "OK"
    BLOCKER = "BLOCKER"


# ---------------------------------------------------------------------------
# ComplianceStage 深度版
# ---------------------------------------------------------------------------


class ComplianceStage(PipelineStage):
    """合规校验阶段深度版 —— 自加载 YAML 规则 + 内置 JSON Schema 校验。

    与骨架版区别:
    - 骨架版接收外部 `rule_check` 回调;深度版自加载 YAML 规则集。
    - 骨架版无 JSON Schema 校验;深度版在 YAML 规则之前先跑 JSON Schema。
    - 深度版 `last_severity` 仍为五级 INFO/WARN/ERROR/BLOCKER/AUDIT。

    加载策略:
    - 默认从 `pipeline/stages/rules/` 加载;可注入 `registry` 测试替身。
    - YAML 加载失败抛 `ErrorCode.COMPLIANCE_RULE_LOAD_FAILED` (BLOCKER)。
    - JSON Schema 失败 / YAML 规则 BLOCKER → 抛 `ErrorCode.COMPLIANCE_RULE_BLOCKER`。
    """

    _SEVERITY_ORDER = [
        Severity.INFO,
        Severity.WARN,
        Severity.ERROR,
        Severity.BLOCKER,
    ]

    def __init__(
        self,
        name: str = "compliance",
        *,
        registry: Optional[ComplianceRuleRegistry] = None,
        schemas: Optional[Dict[HisConfigItemKind, Dict[str, Any]]] = None,
        # ---- 兼容骨架版签名 (Task 5 旧调用) ----
        rule_check: Optional[Any] = None,
        # ---- 深度校验开关 (Task 16 显式开启) ----
        enable_json_schema: bool = False,
        enable_yaml_rules: bool = False,
    ) -> None:
        """合规校验阶段构造器。

        默认行为(`ComplianceStage()`):与 Task 5 骨架版完全一致——不跑 JSON Schema、
        不跑 YAML 规则;若外部未注入 `rule_check`,execute() 直接返回 OK。
        显式启用深度校验:`ComplianceStage(enable_json_schema=True,
        enable_yaml_rules=True, registry=ComplianceRuleRegistry())`。
        """
        super().__init__(name=name)
        # schemas 显式传 → 启用 JSON Schema;未传 → 关闭(避免破坏现有测试 fixture)
        if schemas is not None:
            self._schemas: Dict[HisConfigItemKind, Dict[str, Any]] = dict(schemas)
            self._enable_json_schema = enable_json_schema or bool(schemas)
        elif enable_json_schema:
            self._schemas = dict(_BUILTIN_SCHEMAS)
            self._enable_json_schema = True
        else:
            self._schemas = {}
            self._enable_json_schema = False

        # YAML 规则注册器:registry 显式传或 enable_yaml_rules=True → 启用 YAML 规则
        self._registry = registry or ComplianceRuleRegistry()
        self._legacy_rule_check = rule_check
        self._enable_yaml_rules = enable_yaml_rules or registry is not None
        self.findings: List[ComplianceFinding] = []
        self.last_severity: Optional[str] = None
        self.last_outcome: Optional[ComplianceCheckOutcome] = None
        self._rules_cache: Dict[HisConfigItemKind, List[ComplianceRule]] = {}

    # ---- 生命周期 ----

    def start(self) -> None:
        """预热规则缓存(四个 kind 各 load 一次)。"""
        if self._started:
            return
        # 仅在启用 YAML 规则时尝试加载(失败抛 ConfigChangeException 由上层捕获)
        if self._enable_yaml_rules:
            for kind in HisConfigItemKind:
                self._registry.load(kind)
        super().start()

    def disconnect(self) -> None:
        if self._disconnected:
            return
        self._rules_cache.clear()
        super().disconnect()

    # ---- 业务逻辑 ----

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()
        self.findings = []

        # ---- 兼容骨架版:若外部注入 rule_check 回调,直接走旧路径 ----
        if self._legacy_rule_check is not None:
            findings = self._legacy_rule_check(item) or []
            self.findings = list(findings)
            if not self.findings:
                self.last_severity = Severity.INFO.value
                self.last_outcome = ComplianceCheckOutcome.OK
                return
            order = [Severity.INFO, Severity.WARN, Severity.ERROR, Severity.BLOCKER]
            worst = Severity.INFO
            for f in self.findings:
                if order.index(f.severity) > order.index(worst):
                    worst = f.severity
            self.last_severity = worst.value
            self.last_outcome = (
                ComplianceCheckOutcome.BLOCKER
                if worst == Severity.BLOCKER
                else ComplianceCheckOutcome.OK
            )
            if self.last_outcome == ComplianceCheckOutcome.BLOCKER:
                raise ConfigChangeException(
                    action=f"compliance stage on {item.kind.value} item",
                    code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
                    properties={
                        "qualified_name": item.qualified_name,
                        "kind": item.kind.value,
                        "findings": [f.to_dict() for f in self.findings],
                    },
                )
            return

        # ---- 1. JSON Schema 校验(payload 类型/必填/枚举/pattern)----
        if self._schemas:
            schema = self._schemas.get(item.kind)
            if schema is not None:
                schema_errors = JsonSchemaValidator(schema).validate(item.payload)
                for serr in schema_errors:
                    self.findings.append(
                        ComplianceFinding(
                            code=ErrorCode.COMPLIANCE_PAYLOAD_INVALID.message_id,
                            severity=Severity.BLOCKER,
                            message=f"JSON Schema 校验失败 {serr.path}: {serr.reason}",
                            field=serr.path,
                        )
                    )

        # ---- 2. YAML 规则 ----
        if self._enable_yaml_rules:
            rules = self._registry.load(item.kind)
            for rule in rules:
                finding = _eval_check(rule, item.payload)
                if finding is not None:
                    self.findings.append(finding)

        # ---- 3. 取最高 severity + 决定 outcome ----
        worst = Severity.INFO
        for f in self.findings:
            if self._SEVERITY_ORDER.index(f.severity) > self._SEVERITY_ORDER.index(worst):
                worst = f.severity
        self.last_severity = worst.value
        self.last_outcome = (
            ComplianceCheckOutcome.BLOCKER if worst == Severity.BLOCKER else ComplianceCheckOutcome.OK
        )

        if self.last_outcome == ComplianceCheckOutcome.BLOCKER:
            # BLOCKER → 抛 ConfigChangeException(FFDC 五字段 + findings 全量)
            try:
                from his_config_governance.domain.errors import redact as _redact
                findings_dict = _redact(
                    {
                        "qualified_name": item.qualified_name,
                        "kind": item.kind.value,
                        "findings": [f.to_dict() for f in self.findings],
                    }
                )
            except Exception:  # pragma: no cover - 脱敏本身不应失败
                findings_dict = {
                    "qualified_name": item.qualified_name,
                    "kind": item.kind.value,
                    "findings": [f.to_dict() for f in self.findings],
                }
            raise ConfigChangeException(
                action=f"compliance stage on {item.kind.value} item",
                code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
                properties=findings_dict,
            )


# ---------------------------------------------------------------------------
# 公开 API
# ---------------------------------------------------------------------------


__all__ = [
    "ComplianceRule",
    "ComplianceRuleRegistry",
    "ComplianceCheckOutcome",
    "ComplianceStage",
    "JsonSchemaValidator",
    "SchemaValidationError",
]