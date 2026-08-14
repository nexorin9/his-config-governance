"""审计码注册中心 —— 对外暴露 `HisAuditCode` 目录的统一检索接口。

## 设计目标

`audit_code.py` 里的 `HisAuditCodeCatalog` 是**数据真源**(枚举条目);
`code_registry.py` 是**查询门面**(函数式 API),让监督器 / 管线 / 报告导出 /
通知等模块能用一致的接口查目录,而不必直接 `import` 枚举类。

## 与 `audit_code.py` 的关系

- 数据真源:`HisAuditCodeCatalog`(枚举,只读,启动期自检唯一)。
- 检索门面:本模块(`CodeRegistry`)封装:
  - `find_by_message_id(message_id)` —— 按编号精确查。
  - `find_by_event_type(event_type)` —— 按事件段(11/21/31/41/51/61/71/81/91/92)。
  - `find_by_severity(severity)` —— 按严重级(INFO/WARN/ERROR/BLOCKER/AUDIT)。
  - `count()` —— 目录条目数。
  - `assert_unique()` —— 启动期一次性校验,失败抛 `ValueError`。
- 反向映射:`Exception -> 审计码`(`exception_message_id` -> `audit_code_for_message_id`),
  让管线抛 `ConfigChangeException.message_id` 时,能查到对应的审计码并写入 AuditEntry。

## 检索语义稳定性

- `find_by_event_type` 与 `audit_code.codes_by_event_type` 完全等价(同一前缀规则)。
- `find_by_severity` 严格按 `Severity.value` 字符串匹配,大小写敏感(枚举已定)。
- `count` 返回 int,保证 ≥40(spec.md 硬约束)。
"""

from __future__ import annotations

from typing import Dict, Iterable, List, Optional

from his_config_governance.audit.audit_code import (
    HisAuditCode,
    HisAuditCodeCatalog,
    all_codes,
    assert_unique_codes,
    audit_code_for_message_id,
    codes_by_event_type,
    codes_by_severity,
)


# --- 事件段常量(与 audit_code.py 中 segments 字典一致) ----------------------

# 事件类型 -> messageId 前缀。修改时务必与 audit_code.py `codes_by_event_type`
# 保持同步,否则查询结果会偏差。
EVENT_TYPE_SEGMENTS: Dict[str, str] = {
    "state": "11",
    "compliance": "21",
    "impact": "31",
    "dryrun": "41",
    "confirm": "51",
    "apply": "61",
    "supervisor": "71",
    "audit": "81",
    "engine": "91",
    "notify": "92",
}

# 所有合法 severity(与 domain.errors.Severity 一致)。
VALID_SEVERITIES = frozenset({"INFO", "WARN", "ERROR", "BLOCKER", "AUDIT"})


# --- 注册中心门面 -----------------------------------------


class CodeRegistry:
    """审计码目录的统一查询门面。

    所有方法都是纯查询 + O(N) 复杂度,目录条数 < 100 时无需缓存。
    多个并发调用安全(只读)。
    """

    def __init__(self, catalog: Iterable[HisAuditCodeCatalog] = HisAuditCodeCatalog) -> None:
        self._catalog = catalog

    # ---- 基础查询 ----

    def all(self) -> List[HisAuditCode]:
        """返回目录中所有审计码(按 messageId 升序)。"""
        return all_codes()

    def count(self) -> int:
        """目录条目数 —— Task 24 验收硬约束 ≥40。"""
        return len(self.all())

    def find_by_message_id(self, message_id: str) -> Optional[HisAuditCode]:
        """按 messageId 精确查;找不到返回 None。"""
        entry = audit_code_for_message_id(message_id)
        return entry.code if entry is not None else None

    def find_by_severity(self, severity: str) -> List[HisAuditCode]:
        """按 severity 过滤(严格匹配,大小写敏感)。"""
        if severity not in VALID_SEVERITIES:
            raise ValueError(
                f"Invalid severity: {severity!r}. "
                f"Valid severities: {sorted(VALID_SEVERITIES)}"
            )
        return codes_by_severity(severity)

    def find_by_event_type(self, event_type: str) -> List[HisAuditCode]:
        """按事件类型查 —— `event_type` 见 `EVENT_TYPE_SEGMENTS`。"""
        if event_type not in EVENT_TYPE_SEGMENTS:
            raise ValueError(
                f"Unknown event_type: {event_type!r}. "
                f"Valid event types: {sorted(EVENT_TYPE_SEGMENTS)}"
            )
        return codes_by_event_type(event_type)

    # ---- 一致性校验 ----

    def assert_unique(self) -> None:
        """启动期唯一性校验 —— 失败抛 ValueError,不抛 ConfigChangeException。"""
        assert_unique_codes()

    # ---- 反向映射辅助 ----

    def has_message_id(self, message_id: str) -> bool:
        """messageId 是否在目录中。"""
        return self.find_by_message_id(message_id) is not None

    def count_by_severity(self, severity: str) -> int:
        """按 severity 分组计数 —— 用于监控/统计。"""
        return len(self.find_by_severity(severity))


# --- 模块级默认实例 -----------------------------------------


_DEFAULT_REGISTRY: Optional[CodeRegistry] = None


def get_default_registry() -> CodeRegistry:
    """获取默认注册中心 —— 首次调用惰性构造,后续复用。"""
    global _DEFAULT_REGISTRY
    if _DEFAULT_REGISTRY is None:
        _DEFAULT_REGISTRY = CodeRegistry()
    return _DEFAULT_REGISTRY


def reset_default_registry() -> None:
    """重置默认注册中心 —— 主要用于单元测试隔离。"""
    global _DEFAULT_REGISTRY
    _DEFAULT_REGISTRY = None