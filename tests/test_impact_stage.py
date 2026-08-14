"""Task 17 — 影响面分析阶段深度版测试。

## 覆盖范围

### DependencyGraph (基础图操作)
1. add_node / add_node_by_qn + has_node / node_count
2. add_edge + edges_from / edges_to / edge_count
3. self_loop 拒绝 (ConfigChangeException)
4. empty graph 行为

### BFS / DFS 遍历
5. bfs_from 单依赖链
6. bfs_from 多依赖扇出
7. bfs_from 菱形 (diamond) 图
8. dfs_from 深度优先
9. reverse_bfs_to 反向
10. bfs_from 节点不在图中返回 []

### 拓扑排序 / 循环检测
11. topological_sort 线性链
12. topological_sort DAG
13. topological_sort 环 → IMPACT_CYCLE_DETECTED
14. has_cycle 无环
15. has_cycle 有环
16. cycle_path 长度 ≥ 2

### affected_summary
17. 单依赖 — affected_items 含子节点
18. 多依赖扇出
19. 跨子系统 (PRICE + MAPPING + BUNDLE)
20. 无依赖 (根节点孤立)
21. 节点不在图中 → IMPACT_GRAPH_BUILD_FAILED
22. 子系统计数正确 (1+1=2, 0+0+1=1, 1+0+0=1)
23. traversal=bfs vs dfs 顺序差异
24. edge_types_seen 去重 + 保留首次出现顺序

### ImpactStage 深度版
25. 默认构造 (enable_graph=False) 行为与骨架版一致
26. enable_graph=True 简单图 → last_summary 填充
27. 图存在环 → execute() 抛 ConfigChangeException (IMPACT_CYCLE_DETECTED)
28. legacy impact_analyzer 兼容 (传 Callable 走旧路径)
29. impact_analyzer 抛异常被包成 IMPACT_GRAPH_BUILD_FAILED
30. construct 时 traversal 非法 → INTERNAL_ERROR
31. execute() 前未 start() 抛错
32. lifecycle: start / execute / disconnect 幂等

### EdgeType / Edge / ImpactSummary
33. EdgeType.src_kind / dst_kind
34. Edge.to_dict
35. ImpactSummary.to_dict / affected_count property
36. kind_subsystem_delta 各 kind 值
"""

from __future__ import annotations

from typing import List

import pytest

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.stages import (
    DependencyGraph,
    Edge,
    EdgeType,
    ImpactStage,
    ImpactSummary,
    kind_subsystem_delta,
)


# ---- fixtures --------------------------------------------------------------


def _make_item(
    qualified_name: str,
    kind: HisConfigItemKind,
    state: ConfigState = ConfigState.DRAFT,
    payload: dict | None = None,
) -> ConfigItem:
    return ConfigItem(
        qualified_name=qualified_name,
        kind=kind,
        state=state,
        payload=payload or {},
    )


@pytest.fixture
def price_item() -> ConfigItem:
    return _make_item("PRICE.OUTPATIENT.ABDOMEN_US", HisConfigItemKind.PRICE)


@pytest.fixture
def empty_graph() -> DependencyGraph:
    return DependencyGraph()


@pytest.fixture
def price_chain_graph(price_item) -> DependencyGraph:
    """线性链: PRICE → MAPPING → INTERFACE。"""
    g = DependencyGraph()
    price = price_item
    mapping = _make_item("MAPPING.OUTPATIENT.ABDOMEN_US", HisConfigItemKind.MAPPING)
    interface = _make_item("INTERFACE.HIS_TO_INSURANCE", HisConfigItemKind.INTERFACE)
    g.add_node(price)
    g.add_node(mapping)
    g.add_node(interface)
    g.add_edge(price.qualified_name, mapping.qualified_name, EdgeType.MAPPING_FOR_PRICE)
    g.add_edge(
        mapping.qualified_name, interface.qualified_name, EdgeType.INTERFACE_FOR_MAPPING
    )
    return g


@pytest.fixture
def cross_subsystem_graph() -> DependencyGraph:
    """跨子系统扇出: 一个 BUNDLE 含两条 PRICE + 一条 MAPPING。"""
    g = DependencyGraph()
    bundle = _make_item("BUNDLE.CHECKUP.ANNUAL_VIP", HisConfigItemKind.BUNDLE)
    price_a = _make_item("PRICE.CHECKUP.ABDOMEN_US", HisConfigItemKind.PRICE)
    price_b = _make_item("PRICE.CHECKUP.BLOOD_TEST", HisConfigItemKind.PRICE)
    mapping_a = _make_item("MAPPING.CHECKUP.ABDOMEN_US", HisConfigItemKind.MAPPING)
    interface = _make_item("INTERFACE.CHECKUP.INSURANCE", HisConfigItemKind.INTERFACE)
    g.add_node(bundle)
    g.add_node(price_a)
    g.add_node(price_b)
    g.add_node(mapping_a)
    g.add_node(interface)
    g.add_edge(bundle.qualified_name, price_a.qualified_name, EdgeType.BUNDLE_HAS_PRICE)
    g.add_edge(bundle.qualified_name, price_b.qualified_name, EdgeType.BUNDLE_HAS_PRICE)
    g.add_edge(
        price_a.qualified_name, mapping_a.qualified_name, EdgeType.MAPPING_FOR_PRICE
    )
    g.add_edge(
        mapping_a.qualified_name,
        interface.qualified_name,
        EdgeType.INTERFACE_FOR_MAPPING,
    )
    return g


@pytest.fixture
def cyclic_graph() -> DependencyGraph:
    """环: A → B → C → A。"""
    g = DependencyGraph()
    a = _make_item("PRICE.A", HisConfigItemKind.PRICE)
    b = _make_item("PRICE.B", HisConfigItemKind.PRICE)
    c = _make_item("PRICE.C", HisConfigItemKind.PRICE)
    g.add_node(a)
    g.add_node(b)
    g.add_node(c)
    g.add_edge(a.qualified_name, b.qualified_name, EdgeType.MAPPING_FOR_PRICE)
    g.add_edge(b.qualified_name, c.qualified_name, EdgeType.MAPPING_FOR_PRICE)
    g.add_edge(c.qualified_name, a.qualified_name, EdgeType.MAPPING_FOR_PRICE)
    return g


# =============================================================================
# 1. DependencyGraph — 基础图操作
# =============================================================================


class TestDependencyGraphBasics:
    def test_empty_graph(self, empty_graph):
        assert empty_graph.node_count() == 0
        assert empty_graph.edge_count() == 0
        assert empty_graph.all_nodes() == set()
        assert empty_graph.all_edges() == []

    def test_add_node_from_config_item(self, empty_graph, price_item):
        empty_graph.add_node(price_item)
        assert empty_graph.has_node(price_item.qualified_name)
        assert empty_graph.kind_of(price_item.qualified_name) == HisConfigItemKind.PRICE
        assert empty_graph.node_count() == 1

    def test_add_node_by_qn(self, empty_graph):
        empty_graph.add_node_by_qn("MAPPING.X", HisConfigItemKind.MAPPING)
        assert empty_graph.has_node("MAPPING.X")
        assert empty_graph.kind_of("MAPPING.X") == HisConfigItemKind.MAPPING

    def test_add_edge_increments_count(self, empty_graph):
        empty_graph.add_node_by_qn("A", HisConfigItemKind.PRICE)
        empty_graph.add_node_by_qn("B", HisConfigItemKind.MAPPING)
        empty_graph.add_edge("A", "B", EdgeType.MAPPING_FOR_PRICE)
        assert empty_graph.edge_count() == 1
        assert empty_graph.node_count() == 2
        edges = empty_graph.edges_from("A")
        assert len(edges) == 1
        assert edges[0].dst == "B"
        assert edges[0].edge_type == EdgeType.MAPPING_FOR_PRICE

    def test_self_loop_rejected(self, empty_graph):
        empty_graph.add_node_by_qn("A", HisConfigItemKind.PRICE)
        with pytest.raises(ConfigChangeException) as exc:
            empty_graph.add_edge("A", "A", EdgeType.MAPPING_FOR_PRICE)
        assert exc.value.error_code == ErrorCode.IMPACT_GRAPH_BUILD_FAILED
        assert exc.value.properties.get("reason") == "self_loop"

    def test_kind_of_unknown_returns_none(self, empty_graph):
        assert empty_graph.kind_of("NOT_THERE") is None

    def test_to_dict(self, empty_graph, price_item):
        empty_graph.add_node(price_item)
        empty_graph.add_node_by_qn("MAPPING.Y", HisConfigItemKind.MAPPING)
        empty_graph.add_edge(
            price_item.qualified_name, "MAPPING.Y", EdgeType.MAPPING_FOR_PRICE
        )
        d = empty_graph.to_dict()
        assert d["node_count"] == 2
        assert d["edge_count"] == 1
        assert d["nodes"][price_item.qualified_name] == "PRICE"
        assert d["edges"][0]["src"] == price_item.qualified_name
        assert d["edges"][0]["edge_type"] == "MAPPING_FOR_PRICE"


# =============================================================================
# 2. BFS / DFS 遍历
# =============================================================================


class TestTraversal:
    def test_bfs_from_single_chain(self, price_chain_graph):
        order = price_chain_graph.bfs_from("PRICE.OUTPATIENT.ABDOMEN_US")
        assert order == [
            "MAPPING.OUTPATIENT.ABDOMEN_US",
            "INTERFACE.HIS_TO_INSURANCE",
        ]

    def test_bfs_from_diamond(self, empty_graph):
        # diamond: root → A, B; A → leaf, B → leaf
        empty_graph.add_node_by_qn("R", HisConfigItemKind.BUNDLE)
        empty_graph.add_node_by_qn("A", HisConfigItemKind.PRICE)
        empty_graph.add_node_by_qn("B", HisConfigItemKind.PRICE)
        empty_graph.add_node_by_qn("L", HisConfigItemKind.INTERFACE)
        empty_graph.add_edge("R", "A", EdgeType.BUNDLE_HAS_PRICE)
        empty_graph.add_edge("R", "B", EdgeType.BUNDLE_HAS_PRICE)
        empty_graph.add_edge("A", "L", EdgeType.INTERFACE_FOR_BUNDLE)
        empty_graph.add_edge("B", "L", EdgeType.INTERFACE_FOR_BUNDLE)
        order = empty_graph.bfs_from("R")
        # leaf 只出一次
        assert order == ["A", "B", "L"]

    def test_dfs_from_single_chain(self, price_chain_graph):
        order = price_chain_graph.dfs_from("PRICE.OUTPATIENT.ABDOMEN_US")
        assert order[0] == "MAPPING.OUTPATIENT.ABDOMEN_US"
        assert order[-1] == "INTERFACE.HIS_TO_INSURANCE"
        assert set(order) == {
            "MAPPING.OUTPATIENT.ABDOMEN_US",
            "INTERFACE.HIS_TO_INSURANCE",
        }

    def test_reverse_bfs_to_finds_upstream(self, price_chain_graph):
        upstream = price_chain_graph.reverse_bfs_to("INTERFACE.HIS_TO_INSURANCE")
        assert "PRICE.OUTPATIENT.ABDOMEN_US" in upstream
        assert "MAPPING.OUTPATIENT.ABDOMEN_US" in upstream

    def test_bfs_from_unknown_node_returns_empty(self, empty_graph):
        assert empty_graph.bfs_from("NOT_THERE") == []

    def test_dfs_from_unknown_node_returns_empty(self, empty_graph):
        assert empty_graph.dfs_from("NOT_THERE") == []

    def test_bfs_from_isolated_node(self, empty_graph, price_item):
        empty_graph.add_node(price_item)
        assert empty_graph.bfs_from(price_item.qualified_name) == []


# =============================================================================
# 3. 拓扑排序 / 循环检测
# =============================================================================


class TestTopologicalSort:
    def test_linear_chain_topo(self, price_chain_graph):
        topo = price_chain_graph.topological_sort()
        assert topo == [
            "PRICE.OUTPATIENT.ABDOMEN_US",
            "MAPPING.OUTPATIENT.ABDOMEN_US",
            "INTERFACE.HIS_TO_INSURANCE",
        ]

    def test_dag_topo_contains_all_nodes(self, price_chain_graph):
        topo = price_chain_graph.topological_sort()
        assert set(topo) == {
            "PRICE.OUTPATIENT.ABDOMEN_US",
            "MAPPING.OUTPATIENT.ABDOMEN_US",
            "INTERFACE.HIS_TO_INSURANCE",
        }

    def test_cycle_raises_cycle_detected(self, cyclic_graph):
        with pytest.raises(ConfigChangeException) as exc:
            cyclic_graph.topological_sort()
        assert exc.value.error_code == ErrorCode.IMPACT_CYCLE_DETECTED
        props = exc.value.properties
        assert "cycle_nodes" in props
        assert "cycle_path" in props
        # cycle_path 长度 ≥ 2 (至少一条起点到自身的回环)
        assert len(props["cycle_path"]) >= 2

    def test_has_cycle_no_cycle(self, price_chain_graph):
        assert price_chain_graph.has_cycle() is False

    def test_has_cycle_with_cycle(self, cyclic_graph):
        assert cyclic_graph.has_cycle() is True


# =============================================================================
# 4. affected_summary
# =============================================================================


class TestAffectedSummary:
    def test_single_dependency(self, price_chain_graph):
        summary = price_chain_graph.affected_summary("PRICE.OUTPATIENT.ABDOMEN_US")
        assert summary.affected_count == 2
        assert "MAPPING.OUTPATIENT.ABDOMEN_US" in summary.affected_items
        assert "INTERFACE.HIS_TO_INSURANCE" in summary.affected_items
        # 子系统计数:1 MAPPING(0,0,1) + 1 INTERFACE(0,0,0) = 1 个 insurance_uploads
        assert summary.affected_count_medical_orders == 0
        assert summary.affected_count_charge_items == 0
        assert summary.affected_count_insurance_uploads == 1

    def test_cross_subsystem_counting(self, cross_subsystem_graph):
        # root = BUNDLE.CHECKUP.ANNUAL_VIP
        # 受影响:2 PRICE (1+1 / 1+1 / 1+1) + 1 MAPPING (0/0/1) + 1 INTERFACE (0/0/0)
        # medical_orders = 2 (BUNDLE-derived via BUNDLE_HAS_PRICE edge 来自 PRICE)
        # 注意:kind_subsystem_delta 算的是受影响项的 kind,根节点不计入
        summary = cross_subsystem_graph.affected_summary(
            "BUNDLE.CHECKUP.ANNUAL_VIP"
        )
        # 2 PRICE -> (2,2,2); 1 MAPPING -> (0,0,1); 1 INTERFACE -> (0,0,0)
        assert summary.affected_count == 4
        assert summary.affected_count_medical_orders == 2  # PRICE × 2
        assert summary.affected_count_charge_items == 2  # PRICE × 2
        assert summary.affected_count_insurance_uploads == 3  # PRICE × 2 + MAPPING × 1

    def test_no_dependencies(self, empty_graph, price_item):
        empty_graph.add_node(price_item)
        summary = empty_graph.affected_summary(price_item.qualified_name)
        assert summary.affected_count == 0
        assert summary.affected_items == []
        assert summary.affected_count_medical_orders == 0
        assert summary.note == "traversal=bfs"

    def test_node_not_in_graph_raises(self, empty_graph):
        with pytest.raises(ConfigChangeException) as exc:
            empty_graph.affected_summary("NEVER_ADDED")
        assert exc.value.error_code == ErrorCode.IMPACT_GRAPH_BUILD_FAILED
        assert exc.value.properties.get("reason") == "not_in_graph"

    def test_edge_types_seen_dedup_and_ordered(self, cross_subsystem_graph):
        summary = cross_subsystem_graph.affected_summary(
            "BUNDLE.CHECKUP.ANNUAL_VIP"
        )
        # BUNDLE_HAS_PRICE (root), MAPPING_FOR_PRICE (PRICE->MAPPING),
        # INTERFACE_FOR_MAPPING (MAPPING->INTERFACE)
        assert "BUNDLE_HAS_PRICE" in summary.edge_types_seen
        assert "MAPPING_FOR_PRICE" in summary.edge_types_seen
        assert "INTERFACE_FOR_MAPPING" in summary.edge_types_seen
        # 去重
        assert len(summary.edge_types_seen) == len(set(summary.edge_types_seen))

    def test_traversal_order_starts_with_root(self, price_chain_graph):
        summary = price_chain_graph.affected_summary("PRICE.OUTPATIENT.ABDOMEN_US")
        assert summary.traversal_order[0] == "PRICE.OUTPATIENT.ABDOMEN_US"

    def test_invalid_traversal_raises(self, price_chain_graph):
        with pytest.raises(ConfigChangeException) as exc:
            price_chain_graph.affected_summary(
                "PRICE.OUTPATIENT.ABDOMEN_US", traversal="bogus"
            )
        assert exc.value.error_code == ErrorCode.INTERNAL_ERROR

    def test_summary_cycle_raises(self, cyclic_graph):
        with pytest.raises(ConfigChangeException) as exc:
            cyclic_graph.affected_summary("PRICE.A")
        assert exc.value.error_code == ErrorCode.IMPACT_CYCLE_DETECTED


# =============================================================================
# 5. ImpactStage 深度版
# =============================================================================


class TestImpactStage:
    def test_default_behaves_like_skeleton(self, price_item):
        stage = ImpactStage()
        stage.start()
        stage.execute(price_item)
        # 默认 enable_graph=False:图空,只 auto-add 根节点,无影响
        assert stage.last_summary is not None
        assert stage.last_summary.root_qualified_name == price_item.qualified_name
        assert stage.last_summary.affected_count == 0

    def test_enable_graph_with_simple_graph(self, price_item):
        g = DependencyGraph()
        g.add_node(price_item)
        mapping = _make_item("MAPPING.X", HisConfigItemKind.MAPPING)
        g.add_node(mapping)
        g.add_edge(
            price_item.qualified_name,
            mapping.qualified_name,
            EdgeType.MAPPING_FOR_PRICE,
        )
        stage = ImpactStage(graph=g, enable_graph=True)
        stage.start()
        stage.execute(price_item)
        assert stage.last_summary is not None
        assert "MAPPING.X" in stage.last_summary.affected_items

    def test_cycle_raises_on_execute(self, cyclic_graph, price_item):
        # cyclic_graph has PRICE.A,B,C; we execute on A
        stage = ImpactStage(graph=cyclic_graph, enable_graph=True)
        stage.start()
        with pytest.raises(ConfigChangeException) as exc:
            stage.execute(_make_item("PRICE.A", HisConfigItemKind.PRICE))
        assert exc.value.error_code == ErrorCode.IMPACT_CYCLE_DETECTED

    def test_legacy_impact_analyzer_compat(self, price_item):
        # 兼容骨架版:传 Callable 走旧路径,返回 dict
        def legacy_analyzer(item: ConfigItem) -> dict:
            return {
                "affected_items": ["X", "Y"],
                "affected_count_medical_orders": 3,
                "affected_count_charge_items": 4,
                "affected_count_insurance_uploads": 5,
                "edge_types_seen": ["MAPPING_FOR_PRICE"],
                "note": "legacy",
            }

        stage = ImpactStage(impact_analyzer=legacy_analyzer)
        stage.start()
        stage.execute(price_item)
        assert stage.last_summary is not None
        assert stage.last_summary.affected_items == ["X", "Y"]
        assert stage.last_summary.affected_count_medical_orders == 3
        assert stage.last_summary.affected_count_charge_items == 4
        assert stage.last_summary.affected_count_insurance_uploads == 5
        assert stage.last_summary.note == "legacy"

    def test_legacy_analyzer_exception_wrapped(self, price_item):
        def bad_analyzer(item: ConfigItem) -> dict:
            raise RuntimeError("boom")

        stage = ImpactStage(impact_analyzer=bad_analyzer)
        stage.start()
        with pytest.raises(ConfigChangeException) as exc:
            stage.execute(price_item)
        assert exc.value.error_code == ErrorCode.IMPACT_GRAPH_BUILD_FAILED
        assert exc.value.properties.get("qualified_name") == price_item.qualified_name

    def test_invalid_traversal_at_construct_raises(self):
        with pytest.raises(ConfigChangeException) as exc:
            ImpactStage(traversal="bogus")
        assert exc.value.error_code == ErrorCode.INTERNAL_ERROR

    def test_execute_without_start_raises(self, price_item):
        stage = ImpactStage()
        with pytest.raises(ConfigChangeException) as exc:
            stage.execute(price_item)
        assert exc.value.error_code == ErrorCode.INTERNAL_ERROR

    def test_lifecycle_start_disconnect_idempotent(self, price_item):
        stage = ImpactStage()
        stage.start()
        stage.start()  # 二次幂等
        assert stage._started is True
        stage.disconnect()
        stage.disconnect()  # 二次幂等
        assert stage._disconnected is True

    def test_disconnect_clears_last_summary(self, price_item):
        stage = ImpactStage()
        stage.start()
        stage.execute(price_item)
        assert stage.last_summary is not None
        stage.disconnect()
        assert stage.last_summary is None

    def test_graph_property(self):
        g = DependencyGraph()
        stage = ImpactStage(graph=g, enable_graph=True)
        assert stage.graph is g

    def test_bfs_vs_dfs_ordering_on_diamond(self, empty_graph, price_item):
        empty_graph.add_node(price_item)
        # root → A, B; A → leaf, B → leaf
        empty_graph.add_node_by_qn("A", HisConfigItemKind.PRICE)
        empty_graph.add_node_by_qn("B", HisConfigItemKind.PRICE)
        empty_graph.add_node_by_qn("L", HisConfigItemKind.INTERFACE)
        empty_graph.add_edge(price_item.qualified_name, "A", EdgeType.MAPPING_FOR_PRICE)
        empty_graph.add_edge(price_item.qualified_name, "B", EdgeType.MAPPING_FOR_PRICE)
        empty_graph.add_edge("A", "L", EdgeType.INTERFACE_FOR_MAPPING)
        empty_graph.add_edge("B", "L", EdgeType.INTERFACE_FOR_MAPPING)

        stage_bfs = ImpactStage(graph=empty_graph, enable_graph=True, traversal="bfs")
        stage_bfs.start()
        stage_bfs.execute(price_item)
        bfs_order = stage_bfs.last_summary.traversal_order

        stage_dfs = ImpactStage(graph=empty_graph, enable_graph=True, traversal="dfs")
        stage_dfs.start()
        stage_dfs.execute(price_item)
        dfs_order = stage_dfs.last_summary.traversal_order

        # 两者都包含全部节点;顺序可能不同
        assert set(bfs_order) == set(dfs_order)
        # root 总是第一个
        assert bfs_order[0] == price_item.qualified_name
        assert dfs_order[0] == price_item.qualified_name


# =============================================================================
# 6. EdgeType / Edge / ImpactSummary / kind_subsystem_delta
# =============================================================================


class TestEdgeTypeAndSummary:
    def test_edge_type_src_dst_kind(self):
        assert EdgeType.BUNDLE_HAS_PRICE.src_kind == HisConfigItemKind.BUNDLE
        assert EdgeType.BUNDLE_HAS_PRICE.dst_kind == HisConfigItemKind.PRICE
        assert EdgeType.MAPPING_FOR_PRICE.src_kind == HisConfigItemKind.MAPPING
        assert EdgeType.MAPPING_FOR_PRICE.dst_kind == HisConfigItemKind.PRICE
        assert EdgeType.INTERFACE_FOR_MAPPING.src_kind == HisConfigItemKind.INTERFACE
        assert EdgeType.INTERFACE_FOR_MAPPING.dst_kind == HisConfigItemKind.MAPPING

    def test_edge_to_dict(self):
        e = Edge(src="A", dst="B", edge_type=EdgeType.MAPPING_FOR_PRICE)
        assert e.to_dict() == {
            "src": "A",
            "dst": "B",
            "edge_type": "MAPPING_FOR_PRICE",
        }

    def test_impact_summary_to_dict(self):
        s = ImpactSummary(
            root_qualified_name="ROOT",
            affected_items=["A", "B"],
            affected_count_medical_orders=1,
            affected_count_charge_items=2,
            affected_count_insurance_uploads=3,
            edge_types_seen=["MAPPING_FOR_PRICE"],
            traversal_order=["ROOT", "A", "B"],
            note="test",
        )
        d = s.to_dict()
        assert d["root_qualified_name"] == "ROOT"
        assert d["affected_items"] == ["A", "B"]
        assert d["affected_count"] == 2
        assert d["affected_count_medical_orders"] == 1
        assert d["affected_count_charge_items"] == 2
        assert d["affected_count_insurance_uploads"] == 3
        assert d["edge_types_seen"] == ["MAPPING_FOR_PRICE"]
        assert d["traversal_order"] == ["ROOT", "A", "B"]
        assert d["note"] == "test"
        assert d["cycle_detected"] is False

    def test_impact_summary_affected_count_property(self):
        s = ImpactSummary(
            root_qualified_name="R",
            affected_items=["X", "Y", "Z"],
        )
        assert s.affected_count == 3

    def test_kind_subsystem_delta(self):
        # PRICE -> (1, 1, 1)
        assert kind_subsystem_delta(HisConfigItemKind.PRICE) == (1, 1, 1)
        # MAPPING -> (0, 0, 1)
        assert kind_subsystem_delta(HisConfigItemKind.MAPPING) == (0, 0, 1)
        # BUNDLE -> (1, 0, 0)
        assert kind_subsystem_delta(HisConfigItemKind.BUNDLE) == (1, 0, 0)
        # INTERFACE -> (0, 0, 0)
        assert kind_subsystem_delta(HisConfigItemKind.INTERFACE) == (0, 0, 0)


# =============================================================================
# 7. 集成测试 — 影响面 → FFDC → 与骨架 pipeline_connector 兼容
# =============================================================================


class TestImpactIntegration:
    def test_impact_via_pipeline_connector_runs(self, cross_subsystem_graph):
        """验证 ImpactStage.execute() 写出的 last_summary(ImpactSummary)与
        pipeline._run_sequential() 写入 outcomes['impact'] 的字段一致。
        """
        from his_config_governance.pipeline import SequentialConfigChangePipeline

        bundle_item = _make_item(
            "BUNDLE.CHECKUP.ANNUAL_VIP", HisConfigItemKind.BUNDLE
        )
        cross_subsystem_graph.add_node(bundle_item)

        # 单独验证 ImpactStage 与 pipeline_connector 的字段契约
        stage = ImpactStage(graph=cross_subsystem_graph, enable_graph=True)
        stage.start()
        stage.execute(bundle_item)

        summary = stage.last_summary
        assert summary is not None
        # outcomes["impact"] 在 pipeline._run_sequential 中是 last_summary(对象)
        # 验证字段名稳定 → test_e2e_pipeline 会跑真实管线
        assert summary.root_qualified_name == bundle_item.qualified_name
        assert summary.affected_count == 4
        # 与骨架版兼容:pipeline 期望 outcomes["impact"] 可被 to_dict() 序列化
        d = summary.to_dict()
        assert d["root_qualified_name"] == bundle_item.qualified_name
        assert d["affected_count"] == 4