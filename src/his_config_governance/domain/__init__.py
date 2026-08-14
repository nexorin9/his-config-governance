"""领域层 —— 核心实体、状态机、FFDC 错误体系。

对外暴露:
- `ConfigItem`: HIS 配置类资产实例（frozen dataclass）。
- `HisConfigItemKind`: 资产类型枚举（PRICE / MAPPING / BUNDLE / INTERFACE）。
- `ConfigState`: 6 态状态枚举。
- `ConfigChangeException`: 含 FFDC 五字段的配置变更异常（Task 3 升级版）。
- `ErrorCode`: HIS-CC-NNNN 错误码枚举（与审计 messageId 1:1 对齐）。
- `Severity`: 错误严重级（INFO/WARN/ERROR/BLOCKER/AUDIT）。
- `FFDCContext`: FFDC 上下文载体。
- `redact`: 敏感字段脱敏工具。
- `ALLOWED_TRANSITIONS`: 状态机邻接表。
- `advance()`: 状态机唯一推进入口。
- `is_terminal()`: 终态判断。
"""

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    FFDCContext,
    Severity,
    redact,
)
from his_config_governance.domain.state_machine import (
    ALLOWED_TRANSITIONS,
    ConfigState,
    advance,
    is_terminal,
)

__all__ = [
    # entities
    "ConfigItem",
    "HisConfigItemKind",
    # state machine
    "ConfigState",
    "ALLOWED_TRANSITIONS",
    "advance",
    "is_terminal",
    # FFDC error system
    "ConfigChangeException",
    "ErrorCode",
    "FFDCContext",
    "Severity",
    "redact",
]
