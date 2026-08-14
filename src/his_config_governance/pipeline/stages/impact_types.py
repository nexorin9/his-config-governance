"""影响面分析结果数据类型 —— ImpactSummary。

供 ImpactStage / PipelineRunResult / report.py 等模块消费。
frozen=True dataclass;序列化用 to_dict()。

## 字段含义

- `root_qualified_name` —— 触发本次分析的 qualified_name(根节点)。
- `affected_items` —— 受影响的 qualified_name 列表(不含根)。
- `affected_count_medical_orders` —— 受影响的医嘱条目计数(派生自
  受影响项 kind × 子系统映射规则)。
- `affected_count_charge_items` —— 受影响的收费项计数。
- `affected_count_insurance_uploads` —— 受影响的医保上传计数。
- `edge_types_seen` —— 本次分析遍历到的边类型(去重、按首次出现顺序)。
- `traversal_order` —— BFS/DFS 展开顺序的 qualified_name 列表(以根开始)。
- `cycle_detected` —— 是否检测到循环依赖(只在抛异常路径上有用)。
- `note` —— 备注(骨架版默认 "no graph configured";深度版默认
  "traversal=bfs";兼容旧接口时为 "legacy analyzer")。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


@dataclass(frozen=True)
class ImpactSummary:
    """影响面分析结果 —— 不可变载体。

    Attributes:
        root_qualified_name: 触发本次分析的 qualified_name。
        affected_items: 受影响 qualified_name 列表(不含根)。
        affected_count_medical_orders: 受影响的医嘱条目计数。
        affected_count_charge_items: 受影响的收费项计数。
        affected_count_insurance_uploads: 受影响的医保上传计数。
        edge_types_seen: 触发本次分析的边类型集合(去重,有序)。
        traversal_order: BFS/DFS 遍历顺序的 qualified_name 列表。
        cycle_detected: 是否检测到循环依赖(抛异常路径上有用)。
        note: 备注(深度版默认 "traversal={bfs|dfs}";兼容旧接口时为
              "legacy analyzer")。
    """

    root_qualified_name: str
    affected_items: List[str] = field(default_factory=list)
    affected_count_medical_orders: int = 0
    affected_count_charge_items: int = 0
    affected_count_insurance_uploads: int = 0
    edge_types_seen: List[str] = field(default_factory=list)
    traversal_order: List[str] = field(default_factory=list)
    cycle_detected: bool = False
    note: str = ""

    @property
    def affected_count(self) -> int:
        """受影响项总数(不含根)。"""
        return len(self.affected_items)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "root_qualified_name": self.root_qualified_name,
            "affected_items": list(self.affected_items),
            "affected_count": self.affected_count,
            "affected_count_medical_orders": self.affected_count_medical_orders,
            "affected_count_charge_items": self.affected_count_charge_items,
            "affected_count_insurance_uploads": self.affected_count_insurance_uploads,
            "edge_types_seen": list(self.edge_types_seen),
            "traversal_order": list(self.traversal_order),
            "cycle_detected": self.cycle_detected,
            "note": self.note,
        }


__all__ = ["ImpactSummary"]