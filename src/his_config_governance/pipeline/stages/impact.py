"""影响面分析阶段深度版 —— 依赖图算法 + 跨子系统影响计数。

## 源产品对照（spec.md → ## 开源对照 → 影响面分析引擎）

源仓库以"governance action service + snapshot"概念捕捉依赖关系,通过
BFS/DFS 找出受变更影响的资产。本模块把该机制实现为可注入 `DependencyGraph`:
监督器 / 管线在每次跑 impact 阶段时把当前已注册的 ConfigItem 加入图,ImpactStage
基于图做 BFS/DFS + 拓扑排序 + 受影响子系统计数。

## 模块拆解

| 组件               | 作用                                       |
| ------------------ | ------------------------------------------ |
| `EdgeType`         | 边类型枚举 (BUNDLE_HAS_PRICE 等)           |
| `Edge`             | 单条边 frozen dataclass                    |
| `DependencyGraph`  | 有向图(邻接表 + BFS/DFS + 拓扑排序 + 环检测) |
| `kind_subsystem_delta` | kind → 子系统计数增量映射函数         |
| `ImpactStage`      | 阶段类 —— 注入 graph + execute 计算 summary |

## 子系统映射规则

| kind      | medical_orders | charge_items | insurance_uploads |
| --------- | -------------- | ------------ | ----------------- |
| PRICE     | 1              | 1            | 1                 |
| MAPPING   | 0              | 0            | 1                 |
| BUNDLE    | 1              | 0            | 0                 |
| INTERFACE | 0              | 0            | 0                 |

实际计数 = 受影响项 kind 在三类子系统各 +1 的累加(根节点不计入)。
INTERFACE 不直接计入,只通过反向边把"依赖它的节点"暴露给上层。

## 与 `pipeline/stages.py` 的关系

- 骨架版 `ImpactStage` 在 `stages_skeleton.py` —— 仅接外部 `impact_analyzer` 回调。
- **本模块** 提供**深度版** `ImpactStage` + `DependencyGraph`,
  自管图 + 自实现 BFS/DFS + 自带循环检测;与骨架版同形
  (start/execute/disconnect + last_summary)。
- `pipeline/stages/__init__.py` 通过别名把本模块的 `ImpactStage` 覆盖到
  `pipeline` 命名空间。

## 异常与审计

- 循环依赖 → 抛 `ConfigChangeException(ErrorCode.IMPACT_CYCLE_DETECTED)`,
  FFDC 五字段 + cycle_nodes / cycle_path 在 relatedProperties 内。
- 图构建失败 / 节点缺失 → 抛 `ErrorCode.IMPACT_GRAPH_BUILD_FAILED`。
- 影响面为空 → 仅入 findings(WARN),**不**抛异常;管线继续推进。
- 自环(self_loop)→ `IMPACT_GRAPH_BUILD_FAILED`。
- 遍历策略非法 → `INTERNAL_ERROR`。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
)
from his_config_governance.pipeline.stages.impact_types import ImpactSummary
# 避免循环导入:从骨架子模块直接导入基类,不经过 stages 包(包 init 会反过来导入本模块)
from his_config_governance.pipeline.stages.stages_skeleton import PipelineStage


_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 边类型
# ---------------------------------------------------------------------------


class EdgeType(str, Enum):
    """依赖图边类型。

    命名规约: <SRC_KIND>_<VERB>_<DST_KIND>。
    边方向: src 表示"依赖方"(改动会传到的方向);dst 表示"被依赖方"。
    """

    BUNDLE_HAS_PRICE = "BUNDLE_HAS_PRICE"            # BUNDLE → PRICE
    MAPPING_FOR_PRICE = "MAPPING_FOR_PRICE"          # MAPPING → PRICE
    INTERFACE_FOR_MAPPING = "INTERFACE_FOR_MAPPING"  # INTERFACE → MAPPING
    INTERFACE_FOR_BUNDLE = "INTERFACE_FOR_BUNDLE"    # INTERFACE → BUNDLE
    PRICE_DEPENDS_ON_INTERFACE = "PRICE_DEPENDS_ON_INTERFACE"  # PRICE → INTERFACE

    @property
    def src_kind(self) -> HisConfigItemKind:
        head = self.value.split("_")[0]
        return HisConfigItemKind(head)

    @property
    def dst_kind(self) -> HisConfigItemKind:
        # 最后一个词是 dst kind
        parts = self.value.split("_")
        return HisConfigItemKind(parts[-1])


# ---------------------------------------------------------------------------
# 子系统计数映射(kind → 三类子系统各 +1)
# ---------------------------------------------------------------------------


_KIND_TO_SUBSYSTEM_COUNTS: Dict[HisConfigItemKind, Tuple[int, int, int]] = {
    # (medical_orders, charge_items, insurance_uploads)
    HisConfigItemKind.PRICE: (1, 1, 1),
    HisConfigItemKind.MAPPING: (0, 0, 1),
    HisConfigItemKind.BUNDLE: (1, 0, 0),
    HisConfigItemKind.INTERFACE: (0, 0, 0),
}


def kind_subsystem_delta(kind: HisConfigItemKind) -> Tuple[int, int, int]:
    """返回 (medical_orders, charge_items, insurance_uploads) 的增量。

    用于把受影响项映射到跨子系统计数。
    """
    return _KIND_TO_SUBSYSTEM_COUNTS.get(kind, (0, 0, 0))


# ---------------------------------------------------------------------------
# 依赖图
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Edge:
    """依赖图边 —— (src_qn, dst_qn, edge_type)。"""

    src: str
    dst: str
    edge_type: EdgeType

    def to_dict(self) -> Dict[str, Any]:
        return {"src": self.src, "dst": self.dst, "edge_type": self.edge_type.value}


class DependencyGraph:
    """HIS 配置依赖图 —— 节点 = ConfigItem.qualified_name,边 = (src, dst, EdgeType)。

    支持:
    - `add_node(item)` / `add_node_by_qn(qn, kind)` / `add_edge(src, dst, EdgeType)`
    - `bfs_from(root_qn)` / `dfs_from(root_qn)` / `reverse_bfs_to(leaf_qn)`
    - `topological_sort()` —— Kahn 算法,遇环抛 ConfigChangeException
    - `has_cycle()` —— DFS 颜色标记法,遇环返回 True(不抛)
    - `affected_summary(root_qn, traversal='bfs'|'dfs')` —— 完整 ImpactSummary
    """

    def __init__(self) -> None:
        # kind 索引(qualified_name → HisConfigItemKind)
        self._kinds: Dict[str, HisConfigItemKind] = {}
        # 正向邻接表: src_qualified_name → List[Edge]
        self._adj: Dict[str, List[Edge]] = {}
        # 反向邻接表: dst_qualified_name → List[Edge]
        self._rev_adj: Dict[str, List[Edge]] = {}
        # 所有节点集合
        self._nodes: Set[str] = set()
        # 全部边列表(用于拓扑排序 / has_cycle)
        self._all_edges: List[Edge] = []

    # ---- 节点 / 边管理 ----

    def add_node(self, item: ConfigItem) -> None:
        """加入一个 ConfigItem 节点;按 qualified_name 索引。"""
        self._kinds[item.qualified_name] = item.kind
        self._nodes.add(item.qualified_name)
        self._adj.setdefault(item.qualified_name, [])
        self._rev_adj.setdefault(item.qualified_name, [])

    def add_node_by_qn(self, qualified_name: str, kind: HisConfigItemKind) -> None:
        """按 qn + kind 加入节点(无完整 ConfigItem 时用)。"""
        self._kinds[qualified_name] = kind
        self._nodes.add(qualified_name)
        self._adj.setdefault(qualified_name, [])
        self._rev_adj.setdefault(qualified_name, [])

    def add_edge(
        self,
        src_qn: str,
        dst_qn: str,
        edge_type: EdgeType,
    ) -> None:
        """加入一条有向边 src → dst;自环抛 ConfigChangeException。"""
        if src_qn == dst_qn:
            raise ConfigChangeException(
                action="add edge to dependency graph",
                code=ErrorCode.IMPACT_GRAPH_BUILD_FAILED,
                properties={"src": src_qn, "dst": dst_qn, "reason": "self_loop"},
            )
        edge = Edge(src=src_qn, dst=dst_qn, edge_type=edge_type)
        self._adj.setdefault(src_qn, []).append(edge)
        self._rev_adj.setdefault(dst_qn, []).append(edge)
        self._nodes.add(src_qn)
        self._nodes.add(dst_qn)
        self._all_edges.append(edge)

    # ---- 查询 ----

    def has_node(self, qualified_name: str) -> bool:
        return qualified_name in self._nodes

    def kind_of(self, qualified_name: str) -> Optional[HisConfigItemKind]:
        return self._kinds.get(qualified_name)

    def edges_from(self, qualified_name: str) -> List[Edge]:
        return list(self._adj.get(qualified_name, []))

    def edges_to(self, qualified_name: str) -> List[Edge]:
        return list(self._rev_adj.get(qualified_name, []))

    def all_nodes(self) -> Set[str]:
        return set(self._nodes)

    def all_edges(self) -> List[Edge]:
        return list(self._all_edges)

    def node_count(self) -> int:
        return len(self._nodes)

    def edge_count(self) -> int:
        return len(self._all_edges)

    # ---- BFS / DFS ----

    def bfs_from(self, root_qn: str) -> List[str]:
        """从 root_qn 开始广度优先遍历;不含 root 自身。"""
        if root_qn not in self._nodes:
            return []
        visited: Set[str] = set()
        order: List[str] = []
        queue: List[Edge] = list(self._adj.get(root_qn, []))
        while queue:
            edge: Edge = queue.pop(0)
            if edge.dst in visited:
                continue
            visited.add(edge.dst)
            order.append(edge.dst)
            # 把后续边的 dst 顺序加入队列(按 adj 列表原顺序,稳定)
            for e in self._adj.get(edge.dst, []):
                if e.dst not in visited:
                    queue.append(e)
        return order

    def dfs_from(self, root_qn: str) -> List[str]:
        """从 root_qn 开始深度优先遍历;不含 root 自身。"""
        if root_qn not in self._nodes:
            return []
        visited: Set[str] = set()
        order: List[str] = []
        stack: List[Edge] = list(self._adj.get(root_qn, []))
        # DFS 通常先弹出最右;为保持一致性,反向入栈
        for e in reversed(self._adj.get(root_qn, [])):
            stack.append(e)
        while stack:
            edge = stack.pop()
            if edge.dst in visited:
                continue
            visited.add(edge.dst)
            order.append(edge.dst)
            for e in reversed(self._adj.get(edge.dst, [])):
                if e.dst not in visited:
                    stack.append(e)
        return order

    def reverse_bfs_to(self, leaf_qn: str) -> List[str]:
        """反向 BFS —— 找依赖 leaf_qn 的所有上游节点;不含 leaf 自身。"""
        if leaf_qn not in self._nodes:
            return []
        visited: Set[str] = set()
        order: List[str] = []
        queue: List[Edge] = list(self._rev_adj.get(leaf_qn, []))
        while queue:
            edge: Edge = queue.pop(0)
            if edge.src in visited:
                continue
            visited.add(edge.src)
            order.append(edge.src)
            for e in self._rev_adj.get(edge.src, []):
                if e.src not in visited:
                    queue.append(e)
        return order

    # ---- 拓扑排序 / 循环检测 ----

    def topological_sort(self) -> List[str]:
        """Kahn 算法拓扑排序;遇环抛 ConfigChangeException(IMPACT_CYCLE_DETECTED)。

        Returns:
            拓扑序(全图所有节点的线性序列)。
        """
        in_deg: Dict[str, int] = {qn: 0 for qn in self._nodes}
        for edge in self._all_edges:
            in_deg[edge.dst] = in_deg.get(edge.dst, 0) + 1
        # 入度 0 的节点,按字母序保证稳定
        queue: List[str] = sorted([qn for qn, deg in in_deg.items() if deg == 0])
        result: List[str] = []
        while queue:
            qn = queue.pop(0)
            result.append(qn)
            for edge in self._adj.get(qn, []):
                in_deg[edge.dst] -= 1
                if in_deg[edge.dst] == 0:
                    queue.append(edge.dst)
            queue.sort()
        if len(result) != len(self._nodes):
            cycle_nodes = sorted(set(self._nodes) - set(result))
            cycle_path = self._find_cycle_path(cycle_nodes)
            raise ConfigChangeException(
                action="topological sort on dependency graph",
                code=ErrorCode.IMPACT_CYCLE_DETECTED,
                properties={
                    "cycle_nodes": cycle_nodes,
                    "cycle_path": cycle_path,
                    "node_count": self.node_count(),
                    "edge_count": self.edge_count(),
                },
            )
        return result

    def has_cycle(self) -> bool:
        """DFS 颜色标记法检测是否有环(不抛异常)。"""
        WHITE, GRAY, BLACK = 0, 1, 2
        color: Dict[str, int] = {qn: WHITE for qn in self._nodes}

        def dfs(qn: str) -> bool:
            color[qn] = GRAY
            for edge in self._adj.get(qn, []):
                if color[edge.dst] == GRAY:
                    return True
                if color[edge.dst] == WHITE and dfs(edge.dst):
                    return True
            color[qn] = BLACK
            return False

        for qn in sorted(self._nodes):
            if color[qn] == WHITE and dfs(qn):
                return True
        return False

    def _find_cycle_path(self, cycle_nodes: Sequence[str]) -> List[str]:
        """在已知环节点集合的前提下,重建一条环路径(DFS 回溯)。"""
        for start in sorted(cycle_nodes):
            path: List[str] = [start]
            visited: Set[str] = {start}
            if self._dfs_cycle(start, start, visited, path):
                return path
        return list(cycle_nodes)

    def _dfs_cycle(
        self,
        start: str,
        current: str,
        visited: Set[str],
        path: List[str],
    ) -> bool:
        for edge in self._adj.get(current, []):
            if edge.dst == start and len(path) > 1:
                return True
            if edge.dst not in visited:
                visited.add(edge.dst)
                path.append(edge.dst)
                if self._dfs_cycle(start, edge.dst, visited, path):
                    return True
                path.pop()
                visited.discard(edge.dst)
        return False

    # ---- 影响面汇总 ----

    def affected_summary(
        self,
        root_qn: str,
        *,
        traversal: str = "bfs",
    ) -> ImpactSummary:
        """对 root_qn 做依赖图分析,返回 ImpactSummary。

        Args:
            root_qn: 触发本次分析的 qualified_name。
            traversal: 'bfs' 或 'dfs',决定 traversal_order 的展开顺序。

        Returns:
            ImpactSummary 含 affected_items + 子系统计数 + edge_types_seen +
            traversal_order。

        Raises:
            ConfigChangeException: root_qn 不在图内 / 图存在环 / 遍历策略非法。
        """
        if traversal not in ("bfs", "dfs"):
            raise ConfigChangeException(
                action=f"impact analysis on {root_qn}",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"reason": "invalid_traversal", "traversal": traversal},
            )
        if root_qn not in self._nodes:
            raise ConfigChangeException(
                action=f"impact analysis on {root_qn}",
                code=ErrorCode.IMPACT_GRAPH_BUILD_FAILED,
                properties={"root_qualified_name": root_qn, "reason": "not_in_graph"},
            )
        # 先做 has_cycle 检查 —— 若有环,先抛 cycle 异常(更具体)
        if self.has_cycle():
            cycle_nodes = sorted(self._nodes)
            cycle_path = self._find_cycle_path(cycle_nodes)
            raise ConfigChangeException(
                action=f"impact analysis on {root_qn}",
                code=ErrorCode.IMPACT_CYCLE_DETECTED,
                properties={
                    "root_qualified_name": root_qn,
                    "cycle_nodes": cycle_nodes,
                    "cycle_path": cycle_path,
                },
            )

        if traversal == "bfs":
            order = self.bfs_from(root_qn)
        else:
            order = self.dfs_from(root_qn)

        affected_items: List[str] = list(order)

        # 子系统计数累加
        mo = ci = iu = 0
        for qn in affected_items:
            kind = self._kinds.get(qn)
            if kind is None:
                continue
            d_mo, d_ci, d_iu = kind_subsystem_delta(kind)
            mo += d_mo
            ci += d_ci
            iu += d_iu

        # 涉及的边类型(去重 + 保留首次出现顺序)
        edge_types_seen: List[str] = []
        seen: Set[str] = set()
        for qn in [root_qn] + affected_items:
            for e in self._adj.get(qn, []):
                et = e.edge_type.value
                if et not in seen:
                    seen.add(et)
                    edge_types_seen.append(et)

        return ImpactSummary(
            root_qualified_name=root_qn,
            affected_items=affected_items,
            affected_count_medical_orders=mo,
            affected_count_charge_items=ci,
            affected_count_insurance_uploads=iu,
            edge_types_seen=edge_types_seen,
            traversal_order=[root_qn] + affected_items,
            cycle_detected=False,
            note=f"traversal={traversal}",
        )

    def to_dict(self) -> Dict[str, Any]:
        """图快照 dict;含节点 + 边 + kind 映射。"""
        return {
            "nodes": {
                qn: kind.value for qn, kind in sorted(self._kinds.items())
            },
            "edges": [e.to_dict() for e in self._all_edges],
            "node_count": self.node_count(),
            "edge_count": self.edge_count(),
        }


# ---------------------------------------------------------------------------
# ImpactStage 深度版
# ---------------------------------------------------------------------------


class ImpactStage(PipelineStage):
    """影响面分析阶段深度版 —— 依赖图算法 + 受影响子系统计数。

    与骨架版区别:
    - 骨架版接收外部 `impact_analyzer` 回调;深度版自维护 DependencyGraph。
    - 骨架版无循环检测;深度版在 `topological_sort()` 内抛
      `IMPACT_CYCLE_DETECTED`。
    - 深度版返回 `ImpactSummary` 而非 dict,字段名更稳定。

    加载策略:
    - 默认 `enable_graph=False`,行为与骨架版完全一致(仅 auto-add 根节点,
      无边 → 空 summary)。
    - 启用:`ImpactStage(graph=DependencyGraph(), enable_graph=True)`;
      调用方负责 `graph.add_node(...)` / `graph.add_edge(...)`。
    """

    def __init__(
        self,
        name: str = "impact",
        *,
        graph: Optional[DependencyGraph] = None,
        # ---- 兼容骨架版签名 (Task 5 旧调用) ----
        impact_analyzer: Optional[Callable[[ConfigItem], Dict[str, Any]]] = None,
        # ---- 深度版开关 ----
        enable_graph: bool = False,
        traversal: str = "bfs",
    ) -> None:
        """影响面分析阶段构造器。

        默认行为(`ImpactStage()`):与 Task 5 骨架版完全一致——若外部未注入
        `impact_analyzer`,execute() 返回空 summary。
        显式启用深度版:`ImpactStage(graph=my_graph, enable_graph=True)`。
        """
        super().__init__(name=name)
        self._graph = graph if graph is not None else DependencyGraph()
        self._enable_graph = enable_graph or graph is not None
        self._legacy_impact_analyzer = impact_analyzer
        if traversal not in ("bfs", "dfs"):
            raise ConfigChangeException(
                action="construct impact stage",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"reason": "invalid_traversal", "traversal": traversal},
            )
        self._traversal = traversal
        self.last_summary: Optional[ImpactSummary] = None

    @property
    def graph(self) -> DependencyGraph:
        return self._graph

    # ---- 生命周期 ----

    def start(self) -> None:
        if self._started:
            return
        # 深度版:此处不做预热 —— 图由调用方在 run() 之前填好
        super().start()

    def disconnect(self) -> None:
        if self._disconnected:
            return
        # 不强制清图(让上层复用);仅清 last_summary
        self.last_summary = None
        super().disconnect()

    # ---- 业务逻辑 ----

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()

        # ---- 兼容骨架版:若外部注入 impact_analyzer 回调,直接走旧路径 ----
        if self._legacy_impact_analyzer is not None:
            try:
                summary_dict = self._legacy_impact_analyzer(item) or {}
            except ConfigChangeException:
                raise
            except Exception as exc:
                raise ConfigChangeException(
                    action=f"impact stage on {item.kind.value} item",
                    code=ErrorCode.IMPACT_GRAPH_BUILD_FAILED,
                    properties={"qualified_name": item.qualified_name},
                    caused_by=exc,
                ) from exc
            self.last_summary = ImpactSummary(
                root_qualified_name=item.qualified_name,
                affected_items=list(summary_dict.get("affected_items", [])),
                affected_count_medical_orders=int(
                    summary_dict.get("affected_count_medical_orders", 0)
                ),
                affected_count_charge_items=int(
                    summary_dict.get("affected_count_charge_items", 0)
                ),
                affected_count_insurance_uploads=int(
                    summary_dict.get("affected_count_insurance_uploads", 0)
                ),
                edge_types_seen=list(summary_dict.get("edge_types_seen", [])),
                traversal_order=[item.qualified_name]
                + list(summary_dict.get("affected_items", [])),
                note=str(summary_dict.get("note", "legacy analyzer")),
            )
            return

        # ---- 1. 自动加入根节点(若用户未提前加入) ----
        if not self._graph.has_node(item.qualified_name):
            self._graph.add_node(item)

        # ---- 2. 计算 summary(has_cycle 内置抛 IMPACT_CYCLE_DETECTED)----
        try:
            summary = self._graph.affected_summary(
                item.qualified_name, traversal=self._traversal
            )
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"impact stage on {item.kind.value} item",
                code=ErrorCode.IMPACT_GRAPH_BUILD_FAILED,
                properties={"qualified_name": item.qualified_name},
                caused_by=exc,
            ) from exc

        self.last_summary = summary


__all__ = [
    "EdgeType",
    "Edge",
    "DependencyGraph",
    "ImpactStage",
    "kind_subsystem_delta",
]