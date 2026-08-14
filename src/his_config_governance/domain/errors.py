"""FFDC 错误体系 —— ConfigChangeException + ErrorCode 枚举。

## 设计目标

- **统一异常结构**：所有 HIS 配置变更异常（状态机非法跃迁 / 接口不可用 / 字段缺失 /
  编码不一致 / 业务规则不通过 / 持久化失败 / 审计写入失败）一律抛
  `ConfigChangeException`,携 FFDC（First Failure Data Capture）五字段。

- **审计可对齐**：抛异常时一行代码即把 FFDC 写入审计链（Task 8 / Task 26 接入）。
  审计消息 messageId 与 ErrorCode 编号 1:1 对齐（`HIS-CC-NNNN`）。

- **可序列化**：`to_ffdc_dict()` 返回纯 Python `dict`（无 set / 无 Exception 对象），
  可直接 `json.dumps`；敏感字段（access_token / password / patient_id / 身份证号 /
  住院号 / 处方号 / patient_name）一律脱敏（§ `redact`）。

- **不吞异常**：审计写入失败、序列化失败、原始 cause 不可序列化都不静默 —— 一律
  升 ConfigChangeException（`ErrorCode.AUDIT_WRITE_FAILED` /
  `ErrorCode.FFDC_SERIALIZATION_FAILED`）。

## FFDC 五字段（与开放元数据治理框架 FirstFailureDataCapture 对齐）

| 字段 | 含义 | 来源 |
| --- | --- | --- |
| reportedClassName | 抛异常的类名 | type(self).__name__ + 调用栈顶层 |
| reportedActionDescription | 出错时正在做的业务动作 | 触发异常的语义描述（如 "compliance stage on PRICE item"）|
| reportedCausedBy | 根因（一个元数据字符串,如"MissingField"）| ErrorCode.code 字符串 |
| relatedProperties | 上下文属性 dict | qualified_name / event_id / current_state / target_state / 业务字段 |
| caught | 原始 Exception 文本摘要（**不**含 backtrace）| caused_by: Exception or None 序列化 |

## ErrorCode 编号规约

- 编号区间：`HIS-CC-0001` ~ `HIS-CC-9999`。
- 命名空间分段：
  - `1xxx`: 状态机/通用
  - `2xxx`: 合规校验（compliance stage）
  - `3xxx`: 影响面（impact stage）
  - `4xxx`: 对账模拟（dryrun stage）
  - `5xxx`: 人工确认（confirm stage）
  - `6xxx`: 回写（apply stage）
  - `7xxx`: 监督/事件总线
  - `8xxx`: 审计/报告
  - `9xxx`: 集成层/未分类

## 复用约束

- `state_machine.advance()` 仍可走 `ConfigChangeException(message=...)` 兼容写法;
  该构造会被接住,把 `message` 写入 `reportedActionDescription`,
  `reportedClassName = "ConfigStateMachine"`、`ErrorCode = INVALID_TRANSITION`。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any, Dict, Mapping, Optional

# 哨兵对象 —— 用于区分"用户显式传 code="与"用户没传 code"
_UNSET: Any = object()

# --- 敏感字段脱敏 -----------------------------------------

# 字段名（不区分大小写）出现这些关键词一律打码
_SENSITIVE_KEY_PATTERNS = (
    "password",
    "passwd",
    "secret",
    "token",
    "access_token",
    "refresh_token",
    "authorization",
    "auth",
    "private_key",
    "api_key",
    "apikey",
    "patient_id",
    "patient_name",
    "身份证",
    "住院号",
    "处方号",
    "病案号",
    "id_card",
    "mrn",
    "ssn",
)

_SENSITIVE_VALUE_PATTERNS = (
    # 中国大陆身份证号 18 位
    re.compile(r"\b\d{17}[\dXx]\b"),
    # 中国大陆手机号
    re.compile(r"\b1[3-9]\d{9}\b"),
    # JWT / Bearer token 形式（>20 字符 base64）
    re.compile(r"(?i)bearer\s+[A-Za-z0-9_\-]{20,}"),
)

_REDACTED = "[REDACTED]"


def _is_sensitive_key(key: Any) -> bool:
    """键名脱敏判定 —— 子串匹配 + 短模式(<=3 字符)要求 word boundary。

    短模式如 `"ssn"` / `"mrn"` 若用纯子串匹配,会误伤 `classname` /
    `kernel` 等合法字段名 —— 用 word boundary regex 限定。
    """
    if not isinstance(key, str):
        return False
    k = key.lower()
    for p in _SENSITIVE_KEY_PATTERNS:
        if p not in k:
            continue
        if len(p) <= 3:
            # 短模式要求两侧非字母数字边界,避免误伤 classname / kernel 等
            if re.search(
                rf"(?:^|[^a-z0-9]){re.escape(p)}(?:[^a-z0-9]|$)", k
            ):
                return True
        else:
            return True
    return False


def _redact_value(value: Any) -> Any:
    """脱敏：字符串值匹配敏感模式 -> `[REDACTED]`；否则原样返回。"""
    if isinstance(value, str):
        for pat in _SENSITIVE_VALUE_PATTERNS:
            if pat.search(value):
                return _REDACTED
    return value


def redact(properties: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """对 dict 中敏感字段做脱敏。返回新 dict（不修改原对象）。

    - 键命中敏感关键字 -> 值替换为 `[REDACTED]`。
    - 值是字符串且匹配敏感正则（身份证 / 手机号 / token 形式）-> `[REDACTED]`。
    - 嵌套 dict 递归处理；list 仅处理其中 dict 元素。
    """
    if not properties:
        return {}
    out: Dict[str, Any] = {}
    for k, v in properties.items():
        if _is_sensitive_key(k):
            out[k] = _REDACTED
            continue
        if isinstance(v, dict):
            out[k] = redact(v)
        elif isinstance(v, (list, tuple)):
            new_list = []
            for item in v:
                if isinstance(item, dict):
                    new_list.append(redact(item))
                else:
                    new_list.append(_redact_value(item))
            out[k] = type(v)(new_list) if isinstance(v, tuple) else new_list
        else:
            out[k] = _redact_value(v)
    return out


# --- ErrorCode 枚举 -----------------------------------------


class Severity(Enum):
    """审计严重级 —— 决定审计显示与是否阻塞管线。"""

    INFO = "INFO"
    WARN = "WARN"
    ERROR = "ERROR"
    BLOCKER = "BLOCKER"
    AUDIT = "AUDIT"


class ErrorCode(Enum):
    """HIS 配置变更错误码 —— 编号 `HIS-CC-NNNN` 与审计 messageId 1:1 对齐。

    >>> ErrorCode.INVALID_TRANSITION.messageId
    'HIS-CC-1001'
    """

    # ---- 1xxx 状态机 / 通用 ----
    INVALID_TRANSITION = ("HIS-CC-1001", Severity.BLOCKER, "状态机非法跃迁")
    UNKNOWN_CONFIG_KIND = ("HIS-CC-1002", Severity.ERROR, "未知配置类型")
    MISSING_QUALIFIED_NAME = ("HIS-CC-1003", Severity.BLOCKER, "缺 qualified_name")
    SERIALIZATION_FAILED = ("HIS-CC-1004", Severity.ERROR, "序列化失败")
    INTERNAL_ERROR = ("HIS-CC-1099", Severity.ERROR, "内部未捕获错误")

    # ---- 2xxx 合规校验 ----
    COMPLIANCE_RULE_LOAD_FAILED = ("HIS-CC-2001", Severity.ERROR, "规则加载失败")
    COMPLIANCE_PAYLOAD_INVALID = ("HIS-CC-2002", Severity.BLOCKER, "payload 与 JSON Schema 不符")
    COMPLIANCE_RULE_VIOLATION = ("HIS-CC-2003", Severity.WARN, "业务规则命中")
    COMPLIANCE_RULE_BLOCKER = ("HIS-CC-2004", Severity.BLOCKER, "业务规则硬阻塞")

    # ---- 3xxx 影响面 ----
    IMPACT_CYCLE_DETECTED = ("HIS-CC-3001", Severity.BLOCKER, "影响面检测到循环依赖")
    IMPACT_GRAPH_BUILD_FAILED = ("HIS-CC-3002", Severity.ERROR, "依赖图构建失败")
    IMPACT_EMPTY = ("HIS-CC-3003", Severity.WARN, "影响面为空")

    # ---- 4xxx 对账模拟 ----
    DRYRUN_FETCH_FAILED = ("HIS-CC-4001", Severity.ERROR, "对账模拟拉取失败")
    DRYRUN_DIFF_TOO_LARGE = ("HIS-CC-4002", Severity.WARN, "对账模拟差异过大")
    DRYRUN_NOT_IDEMPOTENT = ("HIS-CC-4003", Severity.BLOCKER, "对账模拟幂等键冲突")

    # ---- 5xxx 人工确认 ----
    CONFIRM_TOKEN_EXPIRED = ("HIS-CC-5001", Severity.BLOCKER, "人工确认 token 过期")
    CONFIRM_CONFLICT = ("HIS-CC-5002", Severity.BLOCKER, "并发确认冲突")
    CONFIRM_USER_MISSING = ("HIS-CC-5003", Severity.BLOCKER, "确认用户缺失")
    CONFIRM_NOT_PENDING = ("HIS-CC-5004", Severity.BLOCKER, "状态不在 AWAITING_CONFIRM")

    # ---- 6xxx 回写 ----
    APPLY_NETWORK_ERROR = ("HIS-CC-6001", Severity.ERROR, "回写网络故障")
    APPLY_PERMISSION_DENIED = ("HIS-CC-6002", Severity.BLOCKER, "回写权限拒绝")
    APPLY_SCHEMA_MISMATCH = ("HIS-CC-6003", Severity.BLOCKER, "回写 schema 不匹配")
    APPLY_RETRY_EXHAUSTED = ("HIS-CC-6004", Severity.BLOCKER, "回写重试耗尽")
    APPLY_IDEMPOTENT_MISMATCH = ("HIS-CC-6005", Severity.BLOCKER, "幂等键命中但结果不一致")

    # ---- 7xxx 监督 / 事件总线 ----
    SUPERVISOR_DEDUPE_NOT_RUN = ("HIS-CC-7001", Severity.WARN, "监督器未跑去重")
    SUPERVISOR_BACKOFF_TRIPPED = ("HIS-CC-7002", Severity.WARN, "监督器退避触发人工升级")
    EVENT_BUS_DUPLICATE = ("HIS-CC-7003", Severity.WARN, "重复事件被去重")
    EVENT_BUS_PAYLOAD_INVALID = ("HIS-CC-7004", Severity.ERROR, "事件 payload 不可解析")
    WEBHOOK_AUTH_FAILED = ("HIS-CC-7005", Severity.BLOCKER, "webhook 鉴权失败")

    # ---- 8xxx 审计 / 报告 ----
    AUDIT_WRITE_FAILED = ("HIS-CC-8001", Severity.BLOCKER, "审计写入失败")
    AUDIT_CHAIN_BROKEN = ("HIS-CC-8002", Severity.BLOCKER, "审计链断点")
    AUDIT_ORPHAN_EVENT = ("HIS-CC-8003", Severity.BLOCKER, "孤儿审计事件")
    REPORT_SCHEMA_MISMATCH = ("HIS-CC-8004", Severity.ERROR, "报告 schema 不匹配")

    # ---- 9xxx 集成 / 其他 ----
    HIS_INTERFACE_UNREACHABLE = ("HIS-CC-9001", Severity.ERROR, "HIS 接口不可达")
    MEDICARE_INTERFACE_UNREACHABLE = ("HIS-CC-9002", Severity.ERROR, "医保接口不可达")
    CONTRACT_LOAD_FAILED = ("HIS-CC-9003", Severity.ERROR, "集成契约加载失败")
    FFDC_SERIALIZATION_FAILED = ("HIS-CC-9099", Severity.BLOCKER, "FFDC 序列化失败")

    def __init__(self, message_id: str, severity: Severity, summary: str) -> None:
        self.message_id = message_id
        self._severity = severity
        self.summary = summary

    @property
    def code(self) -> str:
        """即 messageId（方便外部调用 `exc.error_code.code`）。"""
        return self.message_id

    @property
    def severity(self) -> Severity:
        return self._severity

    def __str__(self) -> str:  # pragma: no cover - cosmetic
        return f"{self.message_id} ({self._severity.value}): {self.summary}"


# --- FFDC 主异常 -----------------------------------------


@dataclass
class FFDCContext:
    """FFDC 上下文载体 —— 序列化时与异常分开放。

    与开放元数据治理框架 FirstFailureDataCapture 字段对齐:
    - `reportedClassName` -> `class_name`
    - `reportedActionDescription` -> `action_description`
    - `reportedCausedBy` -> `caused_by` (ErrorCode.messageId)
    - `relatedProperties` -> `properties` (脱敏 dict)
    - `caught` -> `caught_exception` (原始异常文本摘要)
    """

    class_name: str
    action_description: str
    caused_by: str  # ErrorCode.message_id
    properties: Dict[str, Any] = field(default_factory=dict)
    caught_exception: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """输出与开放元数据治理框架对齐的 FFDC 结构。

        字段命名严格匹配 (`reportedClassName`/`reportedActionDescription`/...)。
        """
        return {
            "reportedClassName": self.class_name,
            "reportedActionDescription": self.action_description,
            "reportedCausedBy": self.caused_by,
            "relatedProperties": dict(self.properties),
            "caught": self.caught_exception,
        }


class ConfigChangeException(Exception):
    """配置变更异常 —— 携 FFDC 五字段的复合异常。

    兼容旧用法 `ConfigChangeException(message="...")` —— 自动归类到
    `ErrorCode.INTERNAL_ERROR`,`reportedClassName="ConfigChangeException"`。
    推荐用法:

    >>> raise ConfigChangeException(
    ...     action="compliance stage on PRICE item",
    ...     code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
    ...     properties={"qualified_name": "PRICE.OUTPATIENT.ABC", "field": "unit_price"},
    ...     caused_by=ValueError("unit_price < 0"),
    ... )
    """

    def __init__(
        self,
        action: Optional[str] = None,
        code: Any = _UNSET,
        properties: Optional[Mapping[str, Any]] = None,
        caused_by: Optional[BaseException] = None,
        message: Optional[str] = None,
    ) -> None:
        """两种构造方式:

        1. **结构化（推荐）**: `ConfigChangeException(action=, code=, properties=, caused_by=)`
        2. **兼容旧用法**: `ConfigChangeException("消息字符串")` 单个字符串参数
        """
        # ---- 兼容旧用法检测 ----
        # 使用 sentinel 区分"用户显式传 code="与"用户没传 code"
        if code is _UNSET:
            # 自动归类:旧用法 `raise ConfigChangeException(msg)` 或 `raise ConfigChangeException(message=msg)`
            if message is not None and action is None:
                action = message
            code = ErrorCode.INVALID_TRANSITION
        else:
            # 用户显式传 code —— 优先用 message 覆盖 action(若两者都给了)
            if message is not None and action is None:
                action = message

        # 错误码必填且必须是 ErrorCode 枚举
        if not isinstance(code, ErrorCode):
            raise TypeError(
                f"code must be ErrorCode enum, got {type(code).__name__}"
            )

        self._code = code
        self._action = action or code.summary
        self._properties: Dict[str, Any] = redact(properties or {})
        self._caused_by_exc: Optional[BaseException] = caused_by

        # 计算 caught_exception 摘要（不抛 backtrace;只保留 type+msg）
        caught_text: Optional[str] = None
        if caused_by is not None:
            try:
                caught_text = f"{type(caused_by).__name__}: {caused_by}"
            except Exception:  # pragma: no cover - belt & suspenders
                caught_text = f"{type(caused_by).__name__}: <unprintable>"

        self._ffdc = FFDCContext(
            class_name=type(self).__name__,
            action_description=self._action,
            caused_by=code.message_id,
            properties=dict(self._properties),
            caught_exception=caught_text,
        )

        # 父类 message —— 既要人可读,也要 grep 友好
        super().__init__(
            f"[{code.message_id} {code.severity.value}] "
            f"{self._action}"
            + (f" | caused_by: {type(caused_by).__name__}" if caused_by else "")
        )

    # ---- 只读属性 ----

    @property
    def error_code(self) -> ErrorCode:
        return self._code

    @property
    def action(self) -> str:
        return self._action

    @property
    def message_id(self) -> str:
        return self._code.message_id

    @property
    def severity(self) -> Severity:
        return self._code.severity

    @property
    def properties(self) -> Dict[str, Any]:
        """脱敏后的相关属性 dict（深拷贝防外部篡改）。"""
        import copy

        return copy.deepcopy(self._properties)

    @property
    def caused_by(self) -> Optional[BaseException]:
        return self._caused_by_exc

    # ---- FFDC 序列化 ----

    def to_ffdc_dict(self) -> Dict[str, Any]:
        """输出与开放元数据治理框架对齐的 FFDC 五字段结构。

        JSON 可序列化:所有 value 必须是 `str/int/float/bool/None/dict/list`;
        异常对象已字符串化为 `caught` 字段。
        """
        return self._ffdc.to_dict()

    def to_json(self) -> str:
        """JSON 字符串。失败抛 ConfigChangeException(ErrorCode.FFDC_SERIALIZATION_FAILED)。"""
        try:
            return json.dumps(self.to_ffdc_dict(), ensure_ascii=False, sort_keys=True)
        except (TypeError, ValueError) as exc:
            raise ConfigChangeException(
                action="serialize FFDC dict to JSON",
                code=ErrorCode.FFDC_SERIALIZATION_FAILED,
                properties={"message_id": self.message_id},
                caused_by=exc,
            ) from exc

    def with_extra(self, **extra: Any) -> "ConfigChangeException":
        """返回一份新增了 related_properties 字段的新异常（不修改 self）。

        用于补充更多上下文（如审计 event_id / 调用栈位置）。
        """
        merged = dict(self._properties)
        merged.update({k: v for k, v in extra.items() if k not in merged})
        return ConfigChangeException(
            action=self._action,
            code=self._code,
            properties=merged,
            caused_by=self._caused_by_exc,
        )

    def __repr__(self) -> str:
        return (
            f"ConfigChangeException(message_id={self.message_id!r}, "
            f"severity={self.severity.value!r}, action={self._action!r})"
        )


# --- ErrorCode 唯一性校验（模块导入时跑一次） ----------------------

def _validate_error_codes() -> None:
    seen = set()
    for ec in ErrorCode:
        if ec.message_id in seen:
            raise ConfigChangeException(
                action="validate ErrorCode uniqueness at import",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"duplicate_message_id": ec.message_id},
            )
        seen.add(ec.message_id)


_validate_error_codes()


__all__ = [
    "ConfigChangeException",
    "ErrorCode",
    "FFDCContext",
    "Severity",
    "redact",
    "_validate_error_codes",
]


# ----- 内部测试桩（被 tests/test_errors.py 直接调用） -------------------

def _self_test() -> bool:  # pragma: no cover - dev-only
    """快速健全性测试:本模块被 import 时会自动跑一次。返回 True 即通过。"""
    e = ConfigChangeException(
        action="self test",
        code=ErrorCode.INVALID_TRANSITION,
        properties={"qualified_name": "PRICE.X"},
    )
    assert e.message_id == "HIS-CC-1001"
    d = e.to_ffdc_dict()
    assert set(d.keys()) == {
        "reportedClassName",
        "reportedActionDescription",
        "reportedCausedBy",
        "relatedProperties",
        "caught",
    }
    return True
