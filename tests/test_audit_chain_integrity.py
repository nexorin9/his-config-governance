"""测试审计链完整性 + 跨事件链接 —— `AuditChain` 类。

覆盖点:
1. **链头允许 parent=None**:chain head 不要求前置。
2. **parent_event_id 链接**:链头后的事件必须 parent 指向已存在事件。
3. **孤儿事件被拒**:`write_audit(parent_event_id=<unknown>)` 抛
   `AUDIT_ORPHAN_EVENT` FFDC 五字段齐。
4. **链完整性自检**:`chain_integrity_check(qn)` 报告所有断点 + 重复 messageId。
5. **环检测**:parent 链闭环时报告 `CYCLE_DETECTED`。
6. **空 qn / 全库扫描**:边界情况不崩。
7. **assert_chain_integrity 抛 AUDIT_CHAIN_BROKEN**:有断点即升异常,FFDC 五字段齐。
8. **100 条审计无 messageId 重复**:跨 qn 全库扫描 messageId 唯一性。
9. **按 qualified_name 过滤完整链**:`chain_integrity_check(qn)` 只看该 qn 的事件。
10. **write_audit 集成**:parent_event_id 校验内嵌到写路径。
11. **跨 qn parent**:允许不同 qn 互相引用 parent_event_id(业务因果链)。
12. **ChainBreak / ChainIntegrityReport 序列化**:to_dict() 字段齐。
"""

from __future__ import annotations

import re

import pytest

from his_config_governance.audit import (
    AuditChain,
    ChainBreak,
    ChainIntegrityReport,
    InMemoryAuditLogBackend,
    get_default_backend,
    reset_default_backend,
    set_default_backend,
    write_audit,
)
from his_config_governance.domain import ConfigChangeException, ErrorCode


# ----- fixtures -------------------------------------------------------------


@pytest.fixture(autouse=True)
def _isolate_backend():
    """每个测试前重置默认后端 —— 避免测试间状态污染。"""
    reset_default_backend()
    yield
    reset_default_backend()


@pytest.fixture
def fresh_backend():
    """每次提供一个干净的内存后端(已设为全局默认)。"""
    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)
    return backend


# ===== 1. write_audit 集成:parent_event_id 校验 =============================


class TestWriteAuditParentValidation:
    def test_head_event_with_no_parent_succeeds(self, fresh_backend):
        """链头(parent=None)允许写入。"""
        entry = write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.A",
        )
        assert entry.parent_event_id is None
        assert entry.qualified_name == "PRICE.OUTPATIENT.A"

    def test_parent_event_must_exist(self, fresh_backend):
        """parent_event_id 指向不存在事件 → 抛 AUDIT_ORPHAN_EVENT。"""
        with pytest.raises(ConfigChangeException) as exc_info:
            write_audit(
                message_id="HIS-CC-1102",
                qualified_name="PRICE.OUTPATIENT.A",
                parent_event_id="00000000-0000-0000-0000-000000000000",
            )
        exc = exc_info.value
        # FFDC 五字段齐
        assert exc.message_id == ErrorCode.AUDIT_ORPHAN_EVENT.message_id
        ffdc = exc.to_ffdc_dict()
        assert ffdc["reportedClassName"]
        assert ffdc["reportedActionDescription"]
        assert ffdc["reportedCausedBy"] == ErrorCode.AUDIT_ORPHAN_EVENT.message_id
        assert ffdc["relatedProperties"]["parent_event_id"] == (
            "00000000-0000-0000-0000-000000000000"
        )
        assert ffdc["relatedProperties"]["qualified_name"] == "PRICE.OUTPATIENT.A"

    def test_parent_event_must_exist_cross_qualified_name(self, fresh_backend):
        """跨 qn parent 引用同样要求存在 —— 业务因果链可跨 qn。"""
        # qn1 写一条事件
        head = write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.A",
        )
        # qn2 引用 qn1 的事件作为 parent
        child = write_audit(
            message_id="HIS-CC-2101",
            qualified_name="MAPPING.OUTPATIENT.A",
            parent_event_id=head.event_id,
        )
        assert child.parent_event_id == head.event_id
        assert child.qualified_name == "MAPPING.OUTPATIENT.A"

    def test_empty_qualified_name_rejected(self, fresh_backend):
        """空 qn → 抛 MISSING_QUALIFIED_NAME。"""
        with pytest.raises(ConfigChangeException) as exc_info:
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="",
            )
        assert exc_info.value.message_id == ErrorCode.MISSING_QUALIFIED_NAME.message_id


# ===== 2. chain_integrity_check:基础完整链 =================================


class TestChainIntegrityBasic:

    def test_empty_chain_is_ok(self, fresh_backend):
        """空链视为完整。"""
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.OUTPATIENT.A")
        assert report.is_integrity_ok
        assert report.chain_size == 0
        assert report.breaks == []
        assert report.message_id_duplicates == {}

    def test_single_head_is_ok(self, fresh_backend):
        """单链头是合法链。"""
        write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.OUTPATIENT.A")
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.OUTPATIENT.A")
        assert report.is_integrity_ok
        assert report.chain_size == 1

    def test_linear_chain_is_ok(self, fresh_backend):
        """线性链(A → B → C)完整无断点。"""
        head = write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.OUTPATIENT.A")
        mid = write_audit(
            message_id="HIS-CC-2101",
            qualified_name="PRICE.OUTPATIENT.A",
            parent_event_id=head.event_id,
        )
        tail = write_audit(
            message_id="HIS-CC-6101",
            qualified_name="PRICE.OUTPATIENT.A",
            parent_event_id=mid.event_id,
        )
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.OUTPATIENT.A")
        assert report.is_integrity_ok
        assert report.chain_size == 3
        assert report.qualified_name == "PRICE.OUTPATIENT.A"
        # 引用方便测试观察
        assert tail.event_id

    def test_multiple_heads_allowed(self, fresh_backend):
        """多链头(并发触发)不视为断点 —— 业务上多管线并行可接受。"""
        head_a = write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.A")
        head_b = write_audit(
            message_id="HIS-CC-1102",
            qualified_name="PRICE.A",
        )
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.A")
        # 多 head 不计入断点
        assert report.is_integrity_ok
        assert report.chain_size == 2

    def test_branching_chain_ok(self, fresh_backend):
        """分支链(A → B, A → C)合法(同一 parent 多子事件)。"""
        head = write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.B")
        write_audit(
            message_id="HIS-CC-2101",
            qualified_name="PRICE.B",
            parent_event_id=head.event_id,
        )
        write_audit(
            message_id="HIS-CC-2102",
            qualified_name="PRICE.B",
            parent_event_id=head.event_id,
        )
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.B")
        assert report.is_integrity_ok
        assert report.chain_size == 3


# ===== 3. 孤儿事件被拒 =====================================================


class TestOrphanEventRejected:
    """直接调用 write_audit 时,parent_event_id 不存在即被拒。"""

    def test_orphan_with_invalid_uuid(self, fresh_backend):
        """非法 UUID 形式的 parent → 抛孤儿。"""
        with pytest.raises(ConfigChangeException) as exc_info:
            write_audit(
                message_id="HIS-CC-1102",
                qualified_name="PRICE.A",
                parent_event_id="not-a-uuid-but-not-empty",
            )
        assert exc_info.value.message_id == ErrorCode.AUDIT_ORPHAN_EVENT.message_id

    def test_orphan_does_not_persist(self, fresh_backend):
        """孤儿事件被拒后,后端无该事件。"""
        with pytest.raises(ConfigChangeException):
            write_audit(
                message_id="HIS-CC-1102",
                qualified_name="PRICE.A",
                parent_event_id="ghost-event-id",
            )
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.A")
        # 孤儿事件未被持久化 —— 链为空
        assert report.chain_size == 0

    def test_valid_chain_then_invalid_parent(self, fresh_backend):
        """合法链后写入孤儿 parent → 后者被拒,前者保留。"""
        head = write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.C")
        assert head.event_id
        # 合法子事件
        write_audit(
            message_id="HIS-CC-2101",
            qualified_name="PRICE.C",
            parent_event_id=head.event_id,
        )
        # 孤儿被拒
        with pytest.raises(ConfigChangeException):
            write_audit(
                message_id="HIS-CC-2102",
                qualified_name="PRICE.C",
                parent_event_id="ghost-id",
            )
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.C")
        assert report.is_integrity_ok
        assert report.chain_size == 2


# ===== 4. 链完整性自检:模拟"写后查" ========================================


class TestChainIntegrityReport:
    """`chain_integrity_check` 报告正确性 —— 通过 `_load_entries` 手动注入事件。"""

    def test_orphan_detected_via_direct_backend(self, fresh_backend):
        """直接后端 append 一条孤儿事件,自检应报告。"""
        from his_config_governance.audit.audit_log import AuditEntry
        import uuid

        orphan = AuditEntry(
            event_id=str(uuid.uuid4()),
            parent_event_id="00000000-0000-0000-0000-000000000000",
            qualified_name="PRICE.D",
            messageId="HIS-CC-1101",
            severity="INFO",
            message="孤儿",
            systemAction="sys",
            userAction="user",
            occurred_at="2026-08-14T00:00:00+00:00",
            properties={},
        )
        fresh_backend.append(orphan)
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.D")
        assert not report.is_integrity_ok
        assert len(report.breaks) == 1
        break_ = report.breaks[0]
        assert break_.kind == "ORPHAN_EVENT"
        assert break_.event_id == orphan.event_id
        assert break_.parent_event_id == "00000000-0000-0000-0000-000000000000"
        assert break_.qualified_name == "PRICE.D"

    def test_message_id_duplicates_reported(self, fresh_backend):
        """messageId 重复条目被报告(同 qn 同 messageId 多条)。"""
        from his_config_governance.audit.audit_log import AuditEntry
        import uuid

        for _ in range(3):
            e = AuditEntry(
                event_id=str(uuid.uuid4()),
                parent_event_id=None,
                qualified_name="PRICE.E",
                messageId="HIS-CC-1101",
                severity="INFO",
                message="dup",
                systemAction="sys",
                userAction="user",
                occurred_at="2026-08-14T00:00:00+00:00",
                properties={},
            )
            fresh_backend.append(e)
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.E")
        # 重复 messageId 不视为断点(is_integrity_ok 仍 True 因 breaks 为空)
        # 但 message_id_duplicates 非空
        assert "HIS-CC-1101" in report.message_id_duplicates
        assert len(report.message_id_duplicates["HIS-CC-1101"]) == 3

    def test_cycle_detected(self, fresh_backend):
        """parent 闭环被检测为 CYCLE_DETECTED。"""
        from his_config_governance.audit.audit_log import AuditEntry
        import uuid

        e1 = AuditEntry(
            event_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            parent_event_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            qualified_name="PRICE.F",
            messageId="HIS-CC-1101",
            severity="INFO",
            message="",
            systemAction="",
            userAction="",
            occurred_at="2026-08-14T00:00:00+00:00",
            properties={},
        )
        e2 = AuditEntry(
            event_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            parent_event_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            qualified_name="PRICE.F",
            messageId="HIS-CC-2101",
            severity="INFO",
            message="",
            systemAction="",
            userAction="",
            occurred_at="2026-08-14T00:00:01+00:00",
            properties={},
        )
        e3 = AuditEntry(
            event_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            parent_event_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            qualified_name="PRICE.F",
            messageId="HIS-CC-3101",
            severity="INFO",
            message="",
            systemAction="",
            userAction="",
            occurred_at="2026-08-14T00:00:02+00:00",
            properties={},
        )
        for e in (e1, e2, e3):
            fresh_backend.append(e)
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.F")
        cycle_breaks = [b for b in report.breaks if b.kind == "CYCLE_DETECTED"]
        assert len(cycle_breaks) >= 1


# ===== 5. assert_chain_integrity:抛 AUDIT_CHAIN_BROKEN ======================


class TestAssertChainIntegrity:
    def test_passes_when_chain_ok(self, fresh_backend):
        """链完整时通过校验。"""
        head = write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.G")
        write_audit(
            message_id="HIS-CC-2101",
            qualified_name="PRICE.G",
            parent_event_id=head.event_id,
        )
        chain = AuditChain()
        report = chain.assert_chain_integrity("PRICE.G")
        assert report.is_integrity_ok

    def test_raises_when_orphan_present(self, fresh_backend):
        """有孤儿事件时抛 AUDIT_CHAIN_BROKEN,FFDC 五字段齐。"""
        from his_config_governance.audit.audit_log import AuditEntry
        import uuid

        orphan = AuditEntry(
            event_id=str(uuid.uuid4()),
            parent_event_id="ghost-parent",
            qualified_name="PRICE.H",
            messageId="HIS-CC-1101",
            severity="INFO",
            message="",
            systemAction="",
            userAction="",
            occurred_at="2026-08-14T00:00:00+00:00",
            properties={},
        )
        fresh_backend.append(orphan)
        chain = AuditChain()
        with pytest.raises(ConfigChangeException) as exc_info:
            chain.assert_chain_integrity("PRICE.H")
        exc = exc_info.value
        assert exc.message_id == ErrorCode.AUDIT_CHAIN_BROKEN.message_id
        ffdc = exc.to_ffdc_dict()
        assert ffdc["relatedProperties"]["break_count"] == 1
        assert ffdc["relatedProperties"]["qualified_name"] == "PRICE.H"


# ===== 6. 全库扫描(无 qn) ================================================


class TestFullChainScan:
    def test_full_scan_returns_breaks_for_orphans(self, fresh_backend):
        """全库扫描跨 qn 检测孤儿。"""
        from his_config_governance.audit.audit_log import AuditEntry
        import uuid

        orphan = AuditEntry(
            event_id=str(uuid.uuid4()),
            parent_event_id="missing-parent",
            qualified_name="PRICE.I",
            messageId="HIS-CC-1101",
            severity="INFO",
            message="",
            systemAction="",
            userAction="",
            occurred_at="2026-08-14T00:00:00+00:00",
            properties={},
        )
        fresh_backend.append(orphan)
        chain = AuditChain()
        report = chain.chain_integrity_check()  # None → 全库
        assert not report.is_integrity_ok
        assert any(b.kind == "ORPHAN_EVENT" for b in report.breaks)

    def test_full_scan_empty_backend(self, fresh_backend):
        """空库全库扫描 OK。"""
        chain = AuditChain()
        report = chain.chain_integrity_check()
        assert report.is_integrity_ok
        assert report.chain_size == 0


# ===== 7. 100 条审计无 messageId 重复 ======================================


class TestScaleNoMessageIdDuplicate:
    """验证 Task 25 验收点:"写 100 条审计无 messageId 重复"。

    每个 messageId 在同 qn 下应仅出现一次(目录中每条编号定义唯一);
    跨 qn 可重复(每 qn 独立链)。
    """

    def test_100_events_unique_messageIds_per_qn(self, fresh_backend):
        qn = "PRICE.SCALE.A"
        seen_message_ids = []
        for i in range(100):
            # 故意用不同 messageId(目录内编号唯一)
            mid = f"HIS-CC-{1000 + i:04d}"  # 不在目录但格式合法
            # 非目录 messageId 需显式提供五要素字段
            entry = write_audit(
                message_id=mid,
                qualified_name=qn,
                message=f"event-{i}",
                system_action=f"sys-{i}",
                user_action=f"user-{i}",
            )
            seen_message_ids.append(entry.messageId)
        assert len(seen_message_ids) == 100
        assert len(set(seen_message_ids)) == 100  # 全唯一

        chain = AuditChain()
        report = chain.chain_integrity_check(qn)
        assert report.is_integrity_ok
        assert report.chain_size == 100
        assert report.message_id_duplicates == {}


# ===== 8. 按 qualified_name 过滤 =========================================


class TestQualifiedNameFiltering:

    def test_check_filters_by_qualified_name(self, fresh_backend):
        """chain_integrity_check(qn) 只看该 qn 的事件。"""
        write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.J")
        write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.K")
        chain = AuditChain()
        report_j = chain.chain_integrity_check("PRICE.J")
        report_k = chain.chain_integrity_check("PRICE.K")
        assert report_j.chain_size == 1
        assert report_k.chain_size == 1
        assert report_j.qualified_name == "PRICE.J"
        assert report_k.qualified_name == "PRICE.K"

    def test_list_message_ids_for_qualified_name(self, fresh_backend):
        """list_message_ids_for_qualified_name 顺序去重。"""
        head = write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.L")
        write_audit(
            message_id="HIS-CC-2101",
            qualified_name="PRICE.L",
            parent_event_id=head.event_id,
        )
        # 重复 messageId(同 qn 多次合规规则)
        write_audit(
            message_id="HIS-CC-2101",
            qualified_name="PRICE.L",
            parent_event_id=head.event_id,
        )
        chain = AuditChain()
        mids = chain.list_message_ids_for_qualified_name("PRICE.L")
        # 去重保持顺序:['HIS-CC-1101', 'HIS-CC-2101']
        assert list(mids) == ["HIS-CC-1101", "HIS-CC-2101"]


# ===== 9. 序列化 ==========================================================


class TestChainBreakAndReportSerialization:
    def test_chain_break_to_dict(self):
        break_ = ChainBreak(
            event_id="abc",
            parent_event_id="def",
            kind="ORPHAN_EVENT",
            qualified_name="PRICE.X",
            message_id="HIS-CC-1101",
            details="test",
        )
        d = break_.to_dict()
        assert d["event_id"] == "abc"
        assert d["parent_event_id"] == "def"
        assert d["kind"] == "ORPHAN_EVENT"
        assert d["qualified_name"] == "PRICE.X"
        assert d["message_id"] == "HIS-CC-1101"
        assert d["details"] == "test"

    def test_chain_integrity_report_to_dict(self, fresh_backend):
        write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.M")
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.M")
        d = report.to_dict()
        assert d["qualified_name"] == "PRICE.M"
        assert d["chain_size"] == 1
        assert d["is_integrity_ok"] is True
        assert d["breaks"] == []
        assert d["message_id_duplicates"] == {}
        assert "checked_at" in d
        # ISO 8601 校验
        assert re.match(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",
            d["checked_at"],
        )


# ===== 10. 后端注入 ======================================================


class TestBackendInjection:
    def test_explicit_backend(self):
        """显式传入 backend 不走默认。"""
        backend_a = InMemoryAuditLogBackend()
        backend_b = InMemoryAuditLogBackend()
        chain_a = AuditChain(backend=backend_a)
        chain_b = AuditChain(backend=backend_b)
        # 在 backend_a 写一条,在 backend_b 找应找不到
        head = write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.N",
            backend=backend_a,
        )
        assert chain_a.find_event(head.event_id) is not None
        assert chain_b.find_event(head.event_id) is None

    def test_default_backend_fallback(self, fresh_backend):
        """不传 backend 走默认。"""
        write_audit(message_id="HIS-CC-1101", qualified_name="PRICE.O")
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.O")
        assert report.chain_size == 1


# ===== 11. 边界情况 ======================================================


class TestEdgeCases:
    def test_chain_with_only_head_no_parent_validation_needed(self, fresh_backend):
        """单独 head 不需 parent 校验。"""
        # 用不同 messageId 避免重复告警(测试多 head 本身)
        for i in range(5):
            write_audit(
                message_id=f"HIS-CC-{1101 + i:04d}",
                qualified_name="PRICE.P",
                message=f"m{i}",
                system_action=f"s{i}",
                user_action=f"u{i}",
            )
        chain = AuditChain()
        report = chain.chain_integrity_check("PRICE.P")
        # 多 head 不视为断点
        assert report.is_integrity_ok
        assert report.chain_size == 5

    def test_find_event_returns_none_for_unknown(self, fresh_backend):
        chain = AuditChain()
        assert chain.find_event("does-not-exist") is None
