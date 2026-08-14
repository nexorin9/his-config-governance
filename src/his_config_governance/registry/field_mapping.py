"""字段映射中心 —— `ConfigFieldMapping` + `FieldMappingRegistry`。

把 **HIS 配置类资产**（price item / mapping item / interface item 等）映射到
**具体子系统字段路径**（医嘱条目、收费项、医保上传接口、库存 SKU 等）。

设计要点:

- **parent / child 双段命名**:
  - `parent` = `ConfigItem.qualified_name` —— 跨子系统匹配键。
  - `child` = 子系统具体字段路径（如 `"ORDER.ITEM.CHARGE_CODE"` / `"INSURANCE.UPLOAD.SHEET"`）。

- **多个子系统可同时映射同一父**: 一条 PRICE 可同时映射到 ORDER/CHARGE/INSURANCE 三子系统。

- **一致性约束**: 同一 `(parent, child)` 只能存在一条 mapping;重复注册抛异常。

- **resolve_mapping(parent, child=None)** —— 查全部 / 查单一;`child=None` 时返
  回该父的全部子系统映射（用于影响面分析）。

- **审计可接入**: `to_dict()` 输出便于审计链持久化。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from his_config_governance.domain.errors import ConfigChangeException, ErrorCode


@dataclass(frozen=True)
class ConfigFieldMapping:
    """ConfigItem 到子系统字段路径的映射条目。

    Attributes:
        parent: `ConfigItem.qualified_name`(HIS 配置 stable id)。
        child: 子系统具体字段路径(如 `"ORDER.ITEM.CHARGE_CODE"`)。
        subsystem: 子系统标签(`"ORDER"` / `"CHARGE"` / `"INSURANCE"` / `"INVENTORY"` 等)。
        direction: 数据流向(`"IN"` / `"OUT"` / `"BIDIRECTIONAL"`)。
        notes: 自由文本备注(供飞检/医保办申诉用)。
    """

    parent: str
    child: str
    subsystem: str
    direction: str = "OUT"
    notes: str = ""

    def __post_init__(self) -> None:
        if not self.parent or not self.parent.strip():
            raise ConfigChangeException(
                action="validate ConfigFieldMapping",
                code=ErrorCode.MISSING_QUALIFIED_NAME,
                properties={"parent": self.parent, "child": self.child},
            )
        if self.direction not in {"IN", "OUT", "BIDIRECTIONAL"}:
            raise ConfigChangeException(
                action="validate ConfigFieldMapping direction",
                code=ErrorCode.COMPLIANCE_PAYLOAD_INVALID,
                properties={
                    "parent": self.parent,
                    "child": self.child,
                    "direction": self.direction,
                },
            )

    def to_dict(self) -> Dict[str, object]:
        return {
            "parent": self.parent,
            "child": self.child,
            "subsystem": self.subsystem,
            "direction": self.direction,
            "notes": self.notes,
        }


class FieldMappingRegistry:
    """字段映射注册中心 —— 内存 fast path + 持久化钩子接口。

    - `add_mapping(mapping)` —— 新增一条;同 `(parent, child)` 重复则抛异常。
    - `resolve_mapping(parent, child=None)` —— 查一条 / 查全部。
    - `remove_mapping(parent, child)` —— 撤回一条。
    - `list_by_subsystem(subsystem)` —— 列某子系统全部映射(供子系统改造时的盘点)。
    - `list_by_parent(parent)` —— 列某父的全部子系统映射(供影响面分析)。
    """

    def __init__(self) -> None:
        # 双索引: (parent, child) -> mapping ; parent -> list[mapping]
        self._by_key: Dict[tuple, ConfigFieldMapping] = {}
        self._by_parent: Dict[str, List[ConfigFieldMapping]] = {}

    # ---- 写入 ----

    def add_mapping(self, mapping: ConfigFieldMapping) -> ConfigFieldMapping:
        """新增一条;重复 `(parent, child)` 抛 `ConfigChangeException`。"""
        key = (mapping.parent, mapping.child)
        if key in self._by_key:
            existing = self._by_key[key]
            raise ConfigChangeException(
                action="add duplicate ConfigFieldMapping",
                code=ErrorCode.COMPLIANCE_PAYLOAD_INVALID,
                properties={
                    "parent": mapping.parent,
                    "child": mapping.child,
                    "existing_subsystem": existing.subsystem,
                    "new_subsystem": mapping.subsystem,
                },
            )
        self._by_key[key] = mapping
        self._by_parent.setdefault(mapping.parent, []).append(mapping)
        return mapping

    # ---- 查询 ----

    def resolve_mapping(
        self,
        parent: str,
        child: Optional[str] = None,
    ) -> List[ConfigFieldMapping]:
        """查 mapping;`child=None` 时返该父全部映射。"""
        if child is None:
            return list(self._by_parent.get(parent, []))
        mp = self._by_key.get((parent, child))
        return [mp] if mp is not None else []

    def list_by_subsystem(self, subsystem: str) -> List[ConfigFieldMapping]:
        """列某子系统全部映射(子集扫描)。"""
        return [m for m in self._by_key.values() if m.subsystem == subsystem]

    def list_by_parent(self, parent: str) -> List[ConfigFieldMapping]:
        """列某父的全部子系统映射(影响面分析)。"""
        return list(self._by_parent.get(parent, []))

    def list_all(self) -> List[ConfigFieldMapping]:
        """列全部映射(按 parent 字典序 + child 字典序)。"""
        return sorted(
            self._by_key.values(),
            key=lambda m: (m.parent, m.child),
        )

    # ---- 撤回 ----

    def remove_mapping(self, parent: str, child: str) -> None:
        """撤回一条;不存在不报错(常用于配置撤回场景)。"""
        key = (parent, child)
        mp = self._by_key.pop(key, None)
        if mp is None:
            return
        bucket = self._by_parent.get(parent)
        if bucket:
            self._by_parent[parent] = [m for m in bucket if m.child != child]

    # ---- 一致性自检 ----

    def check_consistency(self) -> List[str]:
        """一致性自检 —— 返回不一致的描述列表(空列表表示一致)。

        当前检查项:
        - 同一父下 child 不可重复 → 已由 `add_mapping` 阻止;此处兜底扫描。
        - 同一父下 subsystem 不应过度集中(>20 条) —— 防止某子系统独大,但不阻断。
        """
        issues: List[str] = []
        for parent, items in self._by_parent.items():
            children = [m.child for m in items]
            if len(children) != len(set(children)):
                dup = sorted({c for c in children if children.count(c) > 1})
                issues.append(f"parent={parent} 重复 child: {dup}")
            # 子系统独大仅记 WARN,不阻断
            sub_counts: Dict[str, int] = {}
            for m in items:
                sub_counts[m.subsystem] = sub_counts.get(m.subsystem, 0) + 1
            for sub, cnt in sub_counts.items():
                if cnt > 20:
                    issues.append(
                        f"parent={parent} subsystem={sub} 映射条目过多 ({cnt});"
                        f" 考虑拆分"
                    )
        return issues

    def __len__(self) -> int:
        return len(self._by_key)


__all__ = [
    "ConfigFieldMapping",
    "FieldMappingRegistry",
]