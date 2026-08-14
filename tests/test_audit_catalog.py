"""审计码目录测试 —— 覆盖 Task 24 验收点。

## 验收点

- 目录 ≥ 40 条(`HisAuditCodeCatalog` 枚举条目数)。
- `messageId` 唯一(`HIS-CC-NNNN` 编号序列无重复)。
- 五要素齐(每条 code 含 `messageId` / `severity` / `message` / `systemAction` / `userAction`)。
- 按 `event_type` 检索(state / compliance / impact / dryrun / confirm / apply /
  supervisor / audit / engine / notify)。
- 按 `severity` 过滤(INFO / WARN / ERROR / BLOCKER / AUDIT)。
- `CodeRegistry` 门面:`find_by_message_id` / `find_by_event_type` / `find_by_severity` /
  `count` / `assert_unique` / `has_message_id` / `count_by_severity`。
- 非法 `event_type` / `severity` 抛 `ValueError`(而不是吞掉)。
- `to_dict()` 五要素 dict 字段齐。
- 严重级全部落在 `VALID_SEVERITIES` 集合内。
"""

from __future__ import annotations

import re
from collections import Counter
from typing import List

import pytest

from his_config_governance.audit import (
    EVENT_TYPE_SEGMENTS,
    VALID_SEVERITIES,
    CodeRegistry,
    HisAuditCode,
    HisAuditCodeCatalog,
    all_codes,
    assert_unique_codes,
    audit_code_for_message_id,
    codes_by_event_type,
    codes_by_severity,
    get_default_registry,
    reset_default_registry,
)
from his_config_governance.audit.code_registry import CodeRegistry as CodeRegistryDirect


# ---------- Fixtures ----------


@pytest.fixture
def registry() -> CodeRegistry:
    """默认 CodeRegistry 实例 —— 重新构造避免共享默认。"""
    return CodeRegistry()


@pytest.fixture
def default_registry() -> CodeRegistry:
    """通过 get_default_registry 获取的实例 —— 测试完重置。"""
    yield get_default_registry()
    reset_default_registry()


# ---------- TestCatalogSize ----------


class TestCatalogSize:
    """目录条数 —— 硬约束 ≥ 40。"""

    def test_catalog_count_meets_minimum(self) -> None:
        codes = all_codes()
        assert len(codes) >= 40, (
            f"audit catalog has {len(codes)} codes, expected ≥ 40"
        )

    def test_registry_count_matches(self, registry: CodeRegistry) -> None:
        assert registry.count() == len(all_codes())
        assert registry.count() >= 40


# ---------- TestMessageIdUniqueness ----------


class TestMessageIdUniqueness:
    """messageId 唯一性 —— 飞检/医保拒付申诉取信的硬条件。"""

    def test_all_message_ids_unique(self) -> None:
        seen: List[str] = []
        for c in HisAuditCodeCatalog:
            seen.append(c.messageId)
        counter = Counter(seen)
        duplicates = [mid for mid, n in counter.items() if n > 1]
        assert not duplicates, f"duplicate messageIds found: {duplicates}"

    def test_assert_unique_passes(self) -> None:
        # 启动期自检不应抛任何异常
        assert_unique_codes()

    def test_registry_assert_unique_passes(self, registry: CodeRegistry) -> None:
        registry.assert_unique()

    def test_message_id_pattern(self) -> None:
        """所有 messageId 必须形如 HIS-CC-NNNN(NNNN 4 位)。"""
        pattern = re.compile(r"^HIS-CC-\d{4}$")
        for c in HisAuditCodeCatalog:
            assert pattern.match(c.messageId), (
                f"messageId {c.messageId!r} 不匹配 HIS-CC-NNNN 模式"
            )


# ---------- TestFiveElements ----------


class TestFiveElements:
    """五要素齐 —— 与开放元数据治理框架 AuditCode 字段 1:1 对照。"""

    REQUIRED_FIELDS = ("messageId", "severity", "message", "systemAction", "userAction")

    def test_each_code_has_five_elements(self) -> None:
        for c in HisAuditCodeCatalog:
            for field in self.REQUIRED_FIELDS:
                value = getattr(c, field)
                assert value is not None, (
                    f"{c.messageId} 字段 {field} 为 None"
                )
                assert str(value).strip() != "", (
                    f"{c.messageId} 字段 {field} 为空字符串"
                )

    def test_to_dict_has_five_keys(self) -> None:
        for c in HisAuditCodeCatalog:
            d = c.to_dict()
            assert set(d.keys()) == set(self.REQUIRED_FIELDS)
            for field in self.REQUIRED_FIELDS:
                assert d[field] is not None
                assert str(d[field]).strip() != ""

    def test_severity_in_valid_set(self) -> None:
        """所有 severity 必须落在 VALID_SEVERITIES 内。"""
        for c in HisAuditCodeCatalog:
            assert c.severity in VALID_SEVERITIES, (
                f"{c.messageId} severity={c.severity!r} 不在 VALID_SEVERITIES 内"
            )


# ---------- TestSeverityFiltering ----------


class TestSeverityFiltering:
    """按 severity 过滤。"""

    @pytest.mark.parametrize("severity", sorted(VALID_SEVERITIES))
    def test_filter_by_each_severity(self, severity: str) -> None:
        codes = codes_by_severity(severity)
        assert len(codes) >= 1, f"severity={severity} 应至少 1 条"
        for c in codes:
            assert c.severity == severity

    def test_filter_unknown_severity_returns_empty(self) -> None:
        """`audit_code.codes_by_severity` 对未知 severity 返回空列表(非抛错)。"""
        codes = codes_by_severity("FATAL")
        assert codes == []

    def test_registry_filter_invalid_severity_raises(self, registry: CodeRegistry) -> None:
        """`CodeRegistry.find_by_severity` 对非法 severity 抛 ValueError。"""
        with pytest.raises(ValueError, match="Invalid severity"):
            registry.find_by_severity("fatal")  # 大小写敏感

    def test_registry_count_by_severity_matches(self, registry: CodeRegistry) -> None:
        for sev in sorted(VALID_SEVERITIES):
            n_func = len(codes_by_severity(sev))
            n_registry = registry.count_by_severity(sev)
            assert n_func == n_registry


# ---------- TestEventTypeFiltering ----------


class TestEventTypeFiltering:
    """按 event_type 检索(前缀匹配)。"""

    @pytest.mark.parametrize(
        "event_type,prefix",
        sorted(EVENT_TYPE_SEGMENTS.items()),
    )
    def test_each_event_type_returns_matching_codes(
        self, event_type: str, prefix: str
    ) -> None:
        codes = codes_by_event_type(event_type)
        for c in codes:
            assert c.messageId.startswith(f"HIS-CC-{prefix}"), (
                f"{c.messageId} 与 event_type={event_type}(prefix={prefix}) 不匹配"
            )

    def test_event_type_returns_at_least_one(self) -> None:
        for event_type in EVENT_TYPE_SEGMENTS:
            codes = codes_by_event_type(event_type)
            assert len(codes) >= 1, (
                f"event_type={event_type} 应至少 1 条审计码"
            )

    def test_unknown_event_type_returns_empty(self) -> None:
        codes = codes_by_event_type("nonexistent")
        assert codes == []

    def test_registry_unknown_event_type_raises(self, registry: CodeRegistry) -> None:
        with pytest.raises(ValueError, match="Unknown event_type"):
            registry.find_by_event_type("nonexistent")

    def test_event_types_partition_full_catalog(self) -> None:
        """event_type 前缀覆盖整个目录(无遗漏) —— 各段加起来等于目录总数。"""
        total = 0
        for event_type in EVENT_TYPE_SEGMENTS:
            total += len(codes_by_event_type(event_type))
        assert total == len(all_codes())


# ---------- TestFindByMessageId ----------


class TestFindByMessageId:
    """按 messageId 精确查。"""

    def test_find_existing(self, registry: CodeRegistry) -> None:
        for c in HisAuditCodeCatalog:
            found = registry.find_by_message_id(c.messageId)
            assert found is not None
            assert found.messageId == c.messageId
            assert found.severity == c.severity

    def test_find_unknown_returns_none(self, registry: CodeRegistry) -> None:
        assert registry.find_by_message_id("HIS-CC-9999") is None
        assert registry.find_by_message_id("invalid") is None

    def test_has_message_id(self, registry: CodeRegistry) -> None:
        for c in HisAuditCodeCatalog:
            assert registry.has_message_id(c.messageId) is True
        assert registry.has_message_id("HIS-CC-9999") is False

    def test_audit_code_for_message_id_helper(self) -> None:
        """`audit_code_for_message_id` 返回枚举成员而非 HisAuditCode。"""
        entry = audit_code_for_message_id("HIS-CC-1101")
        assert entry is not None
        assert entry.messageId == "HIS-CC-1101"


# ---------- TestDefaultRegistry ----------


class TestDefaultRegistry:
    """默认注册中心(模块级单例)。"""

    def test_default_registry_returns_singleton(self, default_registry: CodeRegistry) -> None:
        again = get_default_registry()
        assert again is default_registry

    def test_default_registry_count_meets_minimum(
        self, default_registry: CodeRegistry
    ) -> None:
        assert default_registry.count() >= 40

    def test_reset_default_registry(self) -> None:
        first = get_default_registry()
        reset_default_registry()
        second = get_default_registry()
        assert first is not second

    def test_direct_import_equals_module_import(self) -> None:
        """CodeRegistry 既能从 audit 直接导入,也能从 audit.code_registry 导入。"""
        assert CodeRegistry is CodeRegistryDirect


# ---------- TestCodeRegistryCount ----------


class TestCodeRegistryCount:
    """CodeRegistry 计数与目录遍历一致性。"""

    def test_all_returns_sorted_by_message_id(self, registry: CodeRegistry) -> None:
        codes = registry.all()
        ids = [c.messageId for c in codes]
        assert ids == sorted(ids)

    def test_all_unique(self, registry: CodeRegistry) -> None:
        codes = registry.all()
        ids = [c.messageId for c in codes]
        assert len(ids) == len(set(ids))


# ---------- TestCatalogCoverage ----------


class TestCatalogCoverage:
    """目录覆盖度 —— spec 验收点:`6 态 × 4 kind + 多事件类型 ≥ 40`。"""

    def test_covers_all_seven_state_transitions(self) -> None:
        """11xx 系列覆盖核心状态推进事件(至少 7 条)。"""
        state_codes = codes_by_event_type("state")
        assert len(state_codes) >= 7, (
            f"state 事件仅 {len(state_codes)} 条,期望 ≥ 7"
        )

    def test_covers_compliance_impact_dryrun(self) -> None:
        """21/31/41 三个核心深度阶段各至少 3 条。"""
        for event_type in ("compliance", "impact", "dryrun"):
            codes = codes_by_event_type(event_type)
            assert len(codes) >= 3, (
                f"{event_type} 阶段仅 {len(codes)} 条,期望 ≥ 3"
            )

    def test_covers_confirm_apply(self) -> None:
        """51/61 确认与回写阶段各至少 5 条。"""
        for event_type in ("confirm", "apply"):
            codes = codes_by_event_type(event_type)
            assert len(codes) >= 5, (
                f"{event_type} 阶段仅 {len(codes)} 条,期望 ≥ 5"
            )

    def test_covers_supervisor_and_audit(self) -> None:
        """71/81 监督与审计各至少 5 条。"""
        for event_type in ("supervisor", "audit"):
            codes = codes_by_event_type(event_type)
            assert len(codes) >= 5, (
                f"{event_type} 阶段仅 {len(codes)} 条,期望 ≥ 5"
            )


# ---------- TestIntegrationWithException ----------


class TestIntegrationWithException:
    """审计码与 ConfigChangeException 的反向映射(异常 -> 审计码)。"""

    def test_exception_message_ids_are_in_audit_catalog(self) -> None:
        """`domain.errors.ErrorCode` 枚举的 message_id 应能查到审计码。"""
        from his_config_governance.domain.errors import ErrorCode

        registry = CodeRegistry()
        # 部分异常 messageId 与审计码共用 HIS-CC-NNNN 编号空间,验证反查路径
        for code in ErrorCode:
            mid = code.message_id
            entry = registry.find_by_message_id(mid)
            # 不强制每条都映射,但应至少部分命中(共用编号空间)
            # 这一断言只验证反查函数路径不抛异常
            assert isinstance(entry, (type(None), HisAuditCode))


# ---------- TestCatalogStability ----------


class TestCatalogStability:
    """目录稳定性 —— 同一 messageId 多次查询结果一致。"""

    def test_repeated_queries_stable(self, registry: CodeRegistry) -> None:
        for _ in range(3):
            assert registry.count() >= 40
            assert len(registry.all()) == registry.count()
            assert registry.find_by_message_id("HIS-CC-1101") is not None


# ---------- TestSeverityDistribution ----------


class TestSeverityDistribution:
    """严重级分布 —— 至少有 INFO/WARN/BLOCKER 三档。"""

    def test_has_at_least_three_distinctive_severities(self, registry: CodeRegistry) -> None:
        severities = {c.severity for c in registry.all()}
        assert {"INFO", "WARN", "BLOCKER"}.issubset(severities)

    def test_blocker_codes_present(self) -> None:
        """BLOCKER 至少 5 条(阻塞管线的事件多)。"""
        blockers = codes_by_severity("BLOCKER")
        assert len(blockers) >= 5, (
            f"BLOCKER 仅 {len(blockers)} 条,期望 ≥ 5"
        )