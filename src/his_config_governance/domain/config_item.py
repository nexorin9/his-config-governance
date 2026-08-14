"""HIS 配置类资产（ConfigItem）数据模型。

`ConfigItem` 是治理管线流过的核心实体: 任意 HIS 配置（价格 / 对码 / 套餐 / 接口）
变更被监督器抓取后,先实例化为一个 `ConfigItem`,再走五段治理管线。

设计要点:
- `frozen=True` dataclass —— 不可变;更新只能通过 `with_state` / `with_payload` 返回新引用。
- `qualified_name` 是**持久 stable id**,跨子系统匹配键;不依赖业务字段名。
- `state` 由 `advance()` 单一入口推进;外部不允许直接写。
- `payload` 是业务字段 dict;字段必填与类型由 `integrations/his_rest/contracts/*.json` 校验。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Mapping

from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.state_machine import ConfigState


@dataclass(frozen=True)
class ConfigItem:
    """HIS 配置类资产实例。

    Attributes:
        qualified_name: 持久 stable id;跨子系统匹配键;registry/dedup 用。
        kind: 资产类型（PRICE / MAPPING / BUNDLE / INTERFACE）。
        state: 当前状态（DRAFT / COMPLIANCE_OK / IMPACT_OK / DRYRUN_OK / AWAITING_CONFIRM / APPLIED / REVOKED）。
        payload: 业务字段 dict;字段必填与类型由 contracts/*.json 校验。
    """

    qualified_name: str
    kind: HisConfigItemKind
    state: ConfigState
    payload: Mapping[str, Any] = field(default_factory=dict)

    def with_state(self, new_state: ConfigState) -> "ConfigItem":
        """返回一个新 ConfigItem,状态推进到 new_state（frozen 不能原地改）。"""
        return ConfigItem(
            qualified_name=self.qualified_name,
            kind=self.kind,
            state=new_state,
            payload=self.payload,
        )

    def with_payload(self, new_payload: Mapping[str, Any]) -> "ConfigItem":
        """返回一个新 ConfigItem,payload 替换。"""
        return ConfigItem(
            qualified_name=self.qualified_name,
            kind=self.kind,
            state=self.state,
            payload=dict(new_payload),
        )

    def to_dict(self) -> Dict[str, Any]:
        """序列化为 dict（kind/state 输出枚举字符串值）。"""
        return {
            "qualified_name": self.qualified_name,
            "kind": self.kind.value,
            "kind_display_name_zh": self.kind.display_name_zh,
            "kind_code_prefix": self.kind.code_prefix,
            "state": self.state.value,
            "payload": dict(self.payload),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ConfigItem":
        """从 dict 反序列化（kind/state 接受字符串或枚举实例）。"""
        kind_raw = data["kind"]
        if isinstance(kind_raw, str):
            kind = HisConfigItemKind(kind_raw)
        else:
            kind = kind_raw
        state_raw = data["state"]
        if isinstance(state_raw, str):
            state = ConfigState(state_raw)
        else:
            state = state_raw
        return cls(
            qualified_name=data["qualified_name"],
            kind=kind,
            state=state,
            payload=dict(data.get("payload", {})),
        )


__all__ = ["ConfigItem"]
