"""HIS 配置类资产类型枚举。

四类配置类资产（价格字典 / 医保对码 / 套餐 / 接口）—— 跨子系统、跨厂商、易错难追的活靶子。
对每类资产系统分别走独立的合规规则、影响面分析、对账模拟、人工确认和回写路径。
"""

from __future__ import annotations

from enum import Enum
from typing import Dict


class HisConfigItemKind(Enum):
    """HIS 配置类资产类型枚举。

    与 `ConfigItem.kind` 一一对应；`code_prefix` 用于审计 messageId / 命名空间拼接。
    """

    PRICE = "PRICE"
    MAPPING = "MAPPING"
    BUNDLE = "BUNDLE"
    INTERFACE = "INTERFACE"

    @property
    def display_name_zh(self) -> str:
        """中文显示名（科务会/微信可说）。"""
        names: Dict["HisConfigItemKind", str] = {
            HisConfigItemKind.PRICE: "价表",
            HisConfigItemKind.MAPPING: "医保对码",
            HisConfigItemKind.BUNDLE: "套餐",
            HisConfigItemKind.INTERFACE: "接口",
        }
        return names[self]

    @property
    def code_prefix(self) -> str:
        """code 前缀（用于审计 messageId / qualified_name 命名空间）。"""
        prefixes: Dict["HisConfigItemKind", str] = {
            HisConfigItemKind.PRICE: "PRC",
            HisConfigItemKind.MAPPING: "MAP",
            HisConfigItemKind.BUNDLE: "BND",
            HisConfigItemKind.INTERFACE: "IFC",
        }
        return prefixes[self]


__all__ = ["HisConfigItemKind"]
