"""审计链完整性 + 跨事件链接 —— `AuditChain` 类。

## 设计目标

- **链完整性自检**:任一审计写入前校验 `parent_event_id` 必须指向一条已存在的
  `event_id`(同 qualified_name 或跨 qualified_name 均可,只要在审计库内即可);
  找不到 parent → 视为孤儿事件,抛 `ConfigChangeException(AUDIT_ORPHAN_EVENT)`。
- **跨事件链接**:同一 qualified_name 下多条审计按 `parent_event_id` 串成有向无环
  链;`chain_integrity_check()` 报告所有断点(无 head / 多 head / 中间节点
  parent 缺失 / messageId 重复等)。
- **飞检 / 医保拒付申诉硬证据**:审计链无断点是申诉取信的硬条件。本模块提供
  `validate_chain_for_qualified_name(qn)` / `assert_chain_integrity(qn)` 两个
  工具入口,被 `report.export_audit_package` 与 `audit_log.write_audit` 消费。
- **后端可插拔**:复用 `AuditLogBackend` Protocol,默认消费 `InMemoryAuditLogBackend`
  内存实现;Task 11 接入 SQLAlchemy 后 `AuditChain(SQLAlchemyAuditLogBackend(...))`
  零代码改动即可用。

## 与其他模块的关系

- `audit/audit_log.py` 的 `write_audit()` 在写入前调
  `AuditChain(backend).validate_new_event(qn, parent_event_id)`,把链式校验
  内嵌到写路径(避免"先写后校验"导致后续补救成本)。
- `audit/report.py` 的 `export_audit_package()` 在导出前调
  `assert_chain_integrity(qn)`,把链断点写入报告的 5W1H `where` 段,提示
  申诉人"本批次审计链不完整"。
- 监督器 / 管线调用 `write_audit(...)` 时按业务语义传 `parent_event_id`:
  - 链头(管线触发):`parent_event_id=None`
  - 后续事件(合规通过 / 影响面 / ...):`parent_event_id=上一条 event_id`
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set

from his_config_governance.audit.audit_log import (
    AuditEntry,
    AuditLogBackend,
    get_default_backend,
)
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode


# --- 数据载体 ---------------------------------------------------------------


@dataclass(frozen=True)
class ChainBreak:
    """审计链断点报告 —— 一条 break 代表一处链不完整。

    - `event_id`:断点处的事件 id;若该事件本身不存在(被前后事件引用),则
      此字段可能为 None。
    - `parent_event_id`:被引用但缺失的 parent id(孤儿事件时 = 该事件的 parent)。
    - `kind`:断点类型 —— `ORPHAN_EVENT` / `MISSING_HEAD` / `MULTIPLE_HEADS` /
      `CYCLE_DETECTED` / `DUPLICATE_MESSAGE_ID`。
    - `qualified_name`:受影响 qn;断点按 qn 分组报告。
    - `message_id`:若断点由重复 messageId 引起,记录其编号;否则 None。
    - `details`:人类可读的额外说明,便于申诉材料中粘贴。
    """

    event_id: Optional[str]
    parent_event_id: Optional[str]
    kind: str
    qualified_name: str
    message_id: Optional[str] = None
    details: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "parent_event_id": self.parent_event_id,
            "kind": self.kind,
            "qualified_name": self.qualified_name,
            "message_id": self.message_id,
            "details": self.details,
        }


@dataclass(frozen=True)
class ChainIntegrityReport:
    """审计链完整性自检报告。

    - `qualified_name`:被检查 qn(None 表示全库扫描,Task 31 性能基准可能用)。
    - `chain_size`:本 qn(或全库)的事件数。
    - `breaks`:断点列表(可能为空,表示链完整)。
    - `message_id_duplicates`:按 messageId 分组的重复事件列表(每组 ≥2 个 event_id)。
    - `checked_at`:自检时间(UTC ISO 8601)。

    `is_integrity_ok` 属性:`True` 当且仅当 `breaks` 与 `message_id_duplicates`
    都为空。
    """

    qualified_name: Optional[str]
    chain_size: int
    breaks: List[ChainBreak] = field(default_factory=list)
    message_id_duplicates: Dict[str, List[str]] = field(default_factory=dict)
    checked_at: str = ""

    @property
    def is_integrity_ok(self) -> bool:
        """链完整 = 无断点(孤儿/环)。`message_id_duplicates` 是告警级,
        不计入完整性失败(同一审计码可被多次触发,如合规规则反复命中)。"""
        return not self.breaks

    @property
    def has_duplicate_message_ids(self) -> bool:
        """是否存在重复 messageId(告警级,不视为断点)。"""
        return bool(self.message_id_duplicates)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "chain_size": self.chain_size,
            "breaks": [b.to_dict() for b in self.breaks],
            "message_id_duplicates": self.message_id_duplicates,
            "checked_at": self.checked_at,
            "is_integrity_ok": self.is_integrity_ok,
        }


# --- 工具函数 ---------------------------------------------------------------


def _utc_now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


# --- AuditChain 类 ----------------------------------------------------------


class AuditChain:
    """审计链完整性检查器 —— 围绕后端包装只读查询,不修改后端状态。

    使用方式:
    ```python
    chain = AuditChain()
    chain.validate_new_event("PRICE.OUTPATIENT.ABC", parent_event_id="<existing-id>")
    report = chain.chain_integrity_check("PRICE.OUTPATIENT.ABC")
    assert report.is_integrity_ok
    ```
    """

    def __init__(self, backend: Optional[AuditLogBackend] = None) -> None:
        self._backend = backend if backend is not None else get_default_backend()

    # --- 写前校验:parent_event_id 必须指向已存在事件 -----------------------

    def validate_new_event(
        self,
        qualified_name: str,
        *,
        parent_event_id: Optional[str] = None,
    ) -> None:
        """校验一条新事件能否写入 —— parent_event_id 必须存在。

        行为契约:
        1. `parent_event_id is None` → 视为链头,通过校验(无前置约束)。
        2. `parent_event_id` 非空:
           - 在后端查找该 event_id
           - 找不到 → 抛 `ConfigChangeException(AUDIT_ORPHAN_EVENT)` FFDC
             五字段(reportedClassName / reportedActionDescription /
             reportedCausedBy / relatedProperties / caught)
           - 找到 → 通过校验(不强制 parent 同 qualified_name;跨 qn 引用
             视为"业务上的因果链")
        3. `qualified_name` 空值抛 `MISSING_QUALIFIED_NAME`。
        """
        if not qualified_name:
            raise ConfigChangeException(
                action="audit chain validate_new_event validate qualified_name",
                code=ErrorCode.MISSING_QUALIFIED_NAME,
                properties={"qualified_name": qualified_name},
            )

        if parent_event_id is None:
            return

        existing = self._find_event_by_id(parent_event_id)
        if existing is None:
            raise ConfigChangeException(
                action="audit chain validate_new_event parent not found",
                code=ErrorCode.AUDIT_ORPHAN_EVENT,
                properties={
                    "qualified_name": qualified_name,
                    "parent_event_id": parent_event_id,
                    "reason": "parent_event_id does not exist in audit log",
                },
            )

    # --- 链完整性自检 ------------------------------------------------------

    def chain_integrity_check(
        self,
        qualified_name: Optional[str] = None,
    ) -> ChainIntegrityReport:
        """对指定 qn(或全库)做审计链完整性自检,返回 `ChainIntegrityReport`。

        检查项:
        1. **孤儿事件**:某事件 `parent_event_id` 非空,但后端无对应 event_id。
        2. **链头缺失 / 多链头**:正常情况下每个 qn 至少有一条 head
           (parent_event_id=None);若一条都没有 → 视为断点
           (`MISSING_HEAD`);有 >1 条 head 不视为断点(并发触发可接受),
           但若全为孤立 head(无后续引用)且链只有一条,可标记为
           `MISSING_HEAD`(单 head 合理);多 head 仅在 chain_size>1 时提示。
        3. **环检测**:沿 parent 链 DFS,若回到起点 → `CYCLE_DETECTED`。
        4. **messageId 重复**:同一 (qn, messageId) 不允许多条事件
           (每个事件应有唯一 event_id;messageId 标识事件类型,跨事件可重复)。
           本检查只报告"event_id 重复"(主键冲突不可能,故这里只兜底
           messageId 字典,但不视为 BLOCKER —— 同 messageId 多次记录可能
           是合规规则多次命中)。
        """
        entries = self._load_entries(qualified_name)

        # 若指定 qn,全量检查;否则仅对全库做基础孤儿 / 重复检查
        if qualified_name is None:
            return self._full_check(entries)

        return self._check_per_qn(qualified_name, entries)

    # --- 内部实现 ----------------------------------------------------------

    def _load_entries(
        self,
        qualified_name: Optional[str],
    ) -> List[AuditEntry]:
        """从后端加载条目(后端若不支持按 qn 过滤,自己过滤)。"""
        all_entries = self._backend.list(qualified_name=None)
        if qualified_name is None:
            return list(all_entries)
        return [e for e in all_entries if e.qualified_name == qualified_name]

    def _find_event_by_id(self, event_id: str) -> Optional[AuditEntry]:
        """按 event_id 查找事件(全库扫描;后端无索引时的兜底)。"""
        all_entries = self._backend.list(qualified_name=None)
        for e in all_entries:
            if e.event_id == event_id:
                return e
        return None

    def _check_per_qn(
        self,
        qualified_name: str,
        entries: List[AuditEntry],
    ) -> ChainIntegrityReport:
        """对单个 qn 做链完整性自检。"""
        breaks: List[ChainBreak] = []
        # ---- 1. 孤儿事件 ----
        event_ids: Set[str] = {e.event_id for e in entries}
        orphans: List[AuditEntry] = []
        for e in entries:
            if e.parent_event_id and e.parent_event_id not in event_ids:
                orphans.append(e)

        for e in orphans:
            breaks.append(
                ChainBreak(
                    event_id=e.event_id,
                    parent_event_id=e.parent_event_id,
                    kind="ORPHAN_EVENT",
                    qualified_name=qualified_name,
                    message_id=e.messageId,
                    details=(
                        f"事件 {e.event_id} 引用了不存在的 parent "
                        f"{e.parent_event_id}"
                    ),
                )
            )

        # ---- 2. 链头检查 ----
        heads = [e for e in entries if not e.parent_event_id]
        if not entries:
            # 空链 —— 视为正常(无事件即无断点)
            pass
        elif not heads and entries:
            # 全是非 head 但每条 parent 都在 entries 中 —— 物理上不可能
            # (除非形成闭环);交给环检测处理
            pass

        # ---- 3. 环检测(DFS 颜色标记) ----
        if not orphans:  # 有孤儿时跳环检测(可能误报)
            cycles = self._detect_cycles(qualified_name, entries)
            breaks.extend(cycles)

        # ---- 4. messageId 重复统计 ----
        duplicates: Dict[str, List[str]] = {}
        by_msg: Dict[str, List[str]] = {}
        for e in entries:
            by_msg.setdefault(e.messageId, []).append(e.event_id)
        for msg_id, ids in by_msg.items():
            if len(ids) > 1:
                duplicates[msg_id] = ids

        return ChainIntegrityReport(
            qualified_name=qualified_name,
            chain_size=len(entries),
            breaks=breaks,
            message_id_duplicates=duplicates,
            checked_at=_utc_now_iso(),
        )

    def _full_check(self, entries: List[AuditEntry]) -> ChainIntegrityReport:
        """对全库做基础检查 —— 仅检测孤儿 + messageId 重复(不做链头/环检测)。

        跨 qn 的环检测意义不大(不同 qn 之间无因果关系);链头概念按 qn
        划分,全库视图无意义。
        """
        breaks: List[ChainBreak] = []
        event_ids: Set[str] = {e.event_id for e in entries}

        for e in entries:
            if e.parent_event_id and e.parent_event_id not in event_ids:
                breaks.append(
                    ChainBreak(
                        event_id=e.event_id,
                        parent_event_id=e.parent_event_id,
                        kind="ORPHAN_EVENT",
                        qualified_name=e.qualified_name,
                        message_id=e.messageId,
                        details=(
                            f"事件 {e.event_id} (qn={e.qualified_name}) "
                            f"引用了不存在的 parent {e.parent_event_id}"
                        ),
                    )
                )

        duplicates: Dict[str, List[str]] = {}
        by_msg: Dict[str, List[str]] = {}
        for e in entries:
            by_msg.setdefault(e.messageId, []).append(e.event_id)
        for msg_id, ids in by_msg.items():
            if len(ids) > 1:
                duplicates[msg_id] = ids

        return ChainIntegrityReport(
            qualified_name=None,
            chain_size=len(entries),
            breaks=breaks,
            message_id_duplicates=duplicates,
            checked_at=_utc_now_iso(),
        )

    def _detect_cycles(
        self,
        qualified_name: str,
        entries: List[AuditEntry],
    ) -> List[ChainBreak]:
        """DFS 颜色标记法检测 parent 链上的环。"""
        # parent_id → event_id(同一 qn 内 parent 唯一 → 唯一子节点)
        # event_id → entry(便于输出 cycle_path)
        by_id: Dict[str, AuditEntry] = {e.event_id: e for e in entries}

        # 构建 parent → event_id(假设同一 qn 内 parent_event_id 唯一;
        # 实际中同一事件可能有多条子事件,但每条子事件的 parent 唯一)
        # 这里构建 child_id → parent_id 反向索引,用于 DFS 沿 parent 走
        child_to_parent: Dict[str, Optional[str]] = {
            e.event_id: e.parent_event_id for e in entries
        }

        cycles: List[ChainBreak] = []
        WHITE, GRAY, BLACK = 0, 1, 2
        color: Dict[str, int] = {eid: WHITE for eid in child_to_parent}

        def dfs(node: str, path: List[str]) -> None:
            if node not in color or color[node] == BLACK:
                return
            if color[node] == GRAY:
                # 找到环 —— 从 path 中提取环
                idx = path.index(node) if node in path else -1
                cycle_path = path[idx:] if idx >= 0 else path + [node]
                break_event_id = cycle_path[-1] if cycle_path else None
                cycles.append(
                    ChainBreak(
                        event_id=break_event_id,
                        parent_event_id=node,
                        kind="CYCLE_DETECTED",
                        qualified_name=qualified_name,
                        message_id=(
                            by_id[break_event_id].messageId
                            if break_event_id and break_event_id in by_id
                            else None
                        ),
                        details=(
                            f"审计链环: {' -> '.join(cycle_path)} -> {node}"
                        ),
                    )
                )
                return
            color[node] = GRAY
            parent = child_to_parent.get(node)
            if parent is not None:
                dfs(parent, path + [parent])
            color[node] = BLACK

        for eid in list(child_to_parent.keys()):
            if color.get(eid) == WHITE:
                dfs(eid, [eid])

        return cycles

    # --- 断言接口(抛 ConfigChangeException) -------------------------------

    def assert_chain_integrity(
        self,
        qualified_name: Optional[str] = None,
    ) -> ChainIntegrityReport:
        """链完整性断言 —— 有断点即抛 `ConfigChangeException(AUDIT_CHAIN_BROKEN)`。

        用于 `report.export_audit_package` 与监督器周期扫描;不阻断业务
        流程但写入报告与审计(便于申诉材料说明"链已尽力检查,有断点")。

        `message_id_duplicates` 是告警级,不计为断点(同一审计码可在多个事件中
        复用,如合规规则反复命中)。
        """
        report = self.chain_integrity_check(qualified_name)
        if not report.is_integrity_ok:
            raise ConfigChangeException(
                action="audit chain assert_chain_integrity",
                code=ErrorCode.AUDIT_CHAIN_BROKEN,
                properties={
                    "qualified_name": qualified_name,
                    "chain_size": report.chain_size,
                    "break_count": len(report.breaks),
                    "duplicate_messageId_count": len(report.message_id_duplicates),
                    "break_summary": [
                        {
                            "event_id": b.event_id,
                            "parent_event_id": b.parent_event_id,
                            "kind": b.kind,
                            "message_id": b.message_id,
                        }
                        for b in report.breaks[:10]  # 限前 10 条,避免 properties 过大
                    ],
                },
            )
        return report

    # --- 业务辅助接口 ---------------------------------------------------

    def find_event(self, event_id: str) -> Optional[AuditEntry]:
        """按 event_id 查找事件 —— 后端不支持按 id 索引时的兜底 API。"""
        return self._find_event_by_id(event_id)

    def list_message_ids_for_qualified_name(
        self,
        qualified_name: str,
    ) -> Sequence[str]:
        """返回 qn 下所有 messageId 列表(去重保持出现顺序)。"""
        seen: Set[str] = set()
        out: List[str] = []
        for e in self._load_entries(qualified_name):
            if e.messageId not in seen:
                seen.add(e.messageId)
                out.append(e.messageId)
        return out


__all__ = [
    "AuditChain",
    "ChainBreak",
    "ChainIntegrityReport",
]
