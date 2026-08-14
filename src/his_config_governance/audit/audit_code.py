"""审计码目录 —— `HisAuditCode` 五要素。

## 设计目标

- **可被 grep / 索引**:每条审计 `messageId` 形如 `HIS-CC-NNNN`,可直接进飞检 /
  医保拒付申诉材料的引用键。
- **五要素齐**:`messageId` / `severity` / `message` / `systemAction` /
  `userAction` 与开放元数据治理框架 `AuditCode` 对齐,任一缺失即视为不可写入
  审计链。
- **不可变**:审计码目录是只读枚举 —— 运行时只能查不能改;新增须改源码。
- **覆盖管线全事件**:`6 态 × 4 kind + 多事件类型` 至少 40 条,确保监督器 /
  管线 / 报告导出 / 通知都能拿到唯一 code。

## 与 `ErrorCode` 的关系

- `ErrorCode`(在 `domain/errors.py`)是**异常抛出**用的 code(出错才有);
- `HisAuditCode`(本模块)是**审计写入**用的 code(正常状态推进 + 异常也写)。
- 两者通过 `messageId`(`HIS-CC-NNNN`)对齐 —— 同一编号体系,但 `HisAuditCode`
  比 `ErrorCode` 多出 `systemAction` / `userAction` 两要素。
- 异常 -> 审计:`ConfigChangeException.message_id` 可直接关联一条
  `HisAuditCode`(通过 `audit_code_for_message_id()` 反查)。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional


# --- 审计码载体 -----------------------------------------


@dataclass(frozen=True)
class HisAuditCode:
    """单条审计码 —— 五要素不可变载体。

    - `messageId`:`HIS-CC-NNNN` 编号,与 `ErrorCode.message_id` 同一命名空间。
    - `severity`:`Severity` 枚举(INFO/WARN/ERROR/BLOCKER/AUDIT)。
    - `message`:人类可读摘要(可含占位如 `{qualified_name}`)。
    - `systemAction`:系统此时自动执行了什么(供申诉举证)。
    - `userAction`:此时人工应该做什么(供申诉举证)。
    """

    messageId: str
    severity: str  # Severity.value 字符串,避免此处反向 import
    message: str
    systemAction: str
    userAction: str

    def to_dict(self) -> Dict[str, str]:
        """五要素 dict(与开放元数据治理框架 AuditCode JSON 字段对齐)。"""
        return {
            "messageId": self.messageId,
            "severity": self.severity,
            "message": self.message,
            "systemAction": self.systemAction,
            "userAction": self.userAction,
        }


# --- 审计码目录(≥40 条) ---------------------------------


class HisAuditCodeCatalog(Enum):
    """HIS 配置变更审计码目录 —— 覆盖 6 态 × 4 kind + 多事件类型 = ≥40 codes。

    命名规约:
    - 编号区间 `HIS-CC-NNNN`,与 `ErrorCode` 共用同一命名空间。
    - `severity` 用字符串字面量,避免反向 import 引发循环。
    - `message` / `systemAction` / `userAction` 各一句话,可直接进飞检材料。
    """

    # ---- 1xxx 状态推进(与 kind 解耦) ----
    STATE_DRAFT_REGISTERED = HisAuditCode(
        "HIS-CC-1101",
        "INFO",
        "ConfigItem 已登记入类型注册中心",
        "在 ItemRegistry 创建一条记录,qualified_name 持久化为稳定键",
        "信息科可在 ItemRegistry.lookup(<qualified_name>) 反查",
    )
    STATE_COMPLIANCE_PASSED = HisAuditCode(
        "HIS-CC-1102",
        "INFO",
        "合规校验通过",
        "ComplianceStage 顺序跑完,无 BLOCKER/WARN 规则命中",
        "无需操作,可进入下一阶段",
    )
    STATE_IMPACT_PASSED = HisAuditCode(
        "HIS-CC-1103",
        "INFO",
        "影响面分析通过",
        "ImpactStage 完成依赖图遍历,无循环依赖",
        "物价员 / 医保办可在报告的 impact_summary 节查看 affected_items",
    )
    STATE_DRYRUN_PASSED = HisAuditCode(
        "HIS-CC-1104",
        "INFO",
        "对账模拟通过",
        "DryRunStage 调 stub_client 试拉一次,与本地 payload 对比 diff 在阈值内",
        "物价员可在 DryRun 表查看 diff_summary 与 rollback_plan",
    )
    STATE_AWAITING_CONFIRM = HisAuditCode(
        "HIS-CC-1105",
        "AUDIT",
        "等待人工确认",
        "状态推进至 AWAITING_CONFIRM,生成 ConfirmationToken 并落 Approval 表",
        "物价员 / 医保办在 CLI 敲 `his-cg confirm <qn> --event-id <id> --user <user>` 或在 API POST /changes/{qn}/confirm",
    )
    STATE_APPLIED = HisAuditCode(
        "HIS-CC-1106",
        "AUDIT",
        "已生效回写",
        "ApplyStage 写入目标系统成功,幂等键 (qualified_name + event_id) 落 AuditEntry",
        "信息科可在 report.audit_chain 查到写入时间戳与 written_at",
    )
    STATE_REVOKED = HisAuditCode(
        "HIS-CC-1107",
        "AUDIT",
        "已撤销/拒绝",
        "状态推进至 REVOKED,变更未生效",
        "物价员在 CLI 敲 `his-cg skip <qn>` 或 confirm 拒绝 / 五段任一阶段 BLOCKER 触发",
    )

    # ---- 2xxx 合规校验明细 ----
    COMPLIANCE_OK = HisAuditCode(
        "HIS-CC-2101",
        "INFO",
        "合规校验 OK",
        "rules/<kind>_compliance.yaml 全部规则加载并通过",
        "无需操作",
    )
    COMPLIANCE_WARN_RULE = HisAuditCode(
        "HIS-CC-2102",
        "WARN",
        "合规校验命中 WARN 规则",
        "规则包按 severity=WARN 命中,管线不阻塞但写 WARN 审计",
        "物价员在 report.compliance_findings 查看具体规则与字段,自评是否继续",
    )
    COMPLIANCE_BLOCKER_RULE = HisAuditCode(
        "HIS-CC-2103",
        "BLOCKER",
        "合规校验命中 BLOCKER 规则",
        "规则包按 severity=BLOCKER 命中,管线立即停,状态推进失败",
        "物价员修正 payload 后重新登记 ConfigItem;信息科检查规则包版本",
    )

    # ---- 3xxx 影响面明细 ----
    IMPACT_OK = HisAuditCode(
        "HIS-CC-3101",
        "INFO",
        "影响面分析 OK",
        "依赖图无环,BFS/DFS 完成,affected_items 列表落 ImpactSummary",
        "物价员 / 医保办可查 impact_summary",
    )
    IMPACT_AFFECTED = HisAuditCode(
        "HIS-CC-3102",
        "INFO",
        "检测到受影响项",
        "跨子系统受影响计数 (医嘱 / 收费 / 医保上传) 已写入 ImpactSummary",
        "物价员在 confirm 前评估影响面是否可接受",
    )
    IMPACT_CYCLE = HisAuditCode(
        "HIS-CC-3103",
        "BLOCKER",
        "影响面检测到循环依赖",
        "拓扑排序发现环,管线立即停,抛 IMPACT_CYCLE_DETECTED FFDC",
        "信息科修正依赖关系后重新登记",
    )

    # ---- 4xxx 对账模拟明细 ----
    DRYRUN_OK = HisAuditCode(
        "HIS-CC-4101",
        "INFO",
        "对账模拟 OK",
        "stub_client 试拉与本地 payload 差异在阈值内,DryRunResult 落表",
        "无需操作",
    )
    DRYRUN_DIFF = HisAuditCode(
        "HIS-CC-4102",
        "WARN",
        "对账模拟差异较大",
        "diff_summary 包含字段差异超过预设阈值,但未阻塞",
        "物价员在 dryrun_result.diff_summary 查看差异,人工判断是否继续",
    )
    DRYRUN_FAILED = HisAuditCode(
        "HIS-CC-4103",
        "ERROR",
        "对账模拟拉取失败",
        "stub_client 或目标接口返回错误,管线抛出 DRYRUN_FETCH_FAILED",
        "信息科检查 stub / 真实接口连通性",
    )

    # ---- 5xxx 人工确认明细 ----
    CONFIRM_ISSUED = HisAuditCode(
        "HIS-CC-5101",
        "INFO",
        "ConfirmationToken 已签发",
        "confirm 阶段签发 token,落 Approval 表,等待人工 confirm / expire",
        "物价员在 CLI / API 提交确认",
    )
    CONFIRM_APPROVED = HisAuditCode(
        "HIS-CC-5102",
        "AUDIT",
        "人工确认通过",
        "CLI/API 显式 confirm,user_id 与 confirmed_at 落 AuditEntry",
        "无需操作,管线进入 apply",
    )
    CONFIRM_REJECTED = HisAuditCode(
        "HIS-CC-5103",
        "AUDIT",
        "人工确认拒绝",
        "CLI/API 显式 confirm --reject 或 `his-cg skip`,状态推 REVOKED",
        "物价员评估后重新登记",
    )
    CONFIRM_EXPIRED = HisAuditCode(
        "HIS-CC-5104",
        "WARN",
        "ConfirmationToken 已过期",
        "token 超 expires_at 仍无 confirm,管线转 REVOKED",
        "物价员在 CLI 重新触发管线生成新 token",
    )
    CONFIRM_CONFLICT = HisAuditCode(
        "HIS-CC-5105",
        "BLOCKER",
        "并发确认冲突",
        "同一 qualified_name+event_id 第二次 confirm,数据库 unique 约束拒绝",
        "信息科检查 Approval 表唯一性,人工确认会话清理",
    )

    # ---- 6xxx 回写明细 ----
    APPLY_OK = HisAuditCode(
        "HIS-CC-6101",
        "INFO",
        "回写成功",
        "ApplyStage 调 stub/real_client 写入,ApplyResult 落 AuditEntry",
        "无需操作",
    )
    APPLY_RETRY = HisAuditCode(
        "HIS-CC-6102",
        "WARN",
        "回写重试中",
        "网络故障触发指数退避,当前 attempt < max_attempts",
        "信息科监控 in_flight_changes 指标,等待自动恢复",
    )
    APPLY_PERMISSION_DENIED = HisAuditCode(
        "HIS-CC-6103",
        "BLOCKER",
        "回写权限拒绝",
        "目标系统返回 403,管线立即停,升级人工",
        "信息科检查 HIS_TOKEN / MEDICARE_TOKEN 是否过期",
    )
    APPLY_RETRY_EXHAUSTED = HisAuditCode(
        "HIS-CC-6104",
        "BLOCKER",
        "回写重试耗尽",
        "max_attempts 已用尽,状态推 AWAITING_HUMAN_RETRY",
        "信息科在 CLI 敲 `his-cg retry <qn>` 手动重试",
    )
    APPLY_IDEMPOTENT_MISMATCH = HisAuditCode(
        "HIS-CC-6105",
        "BLOCKER",
        "幂等键命中但结果不一致",
        "同 qualified_name+event_id 第二次返回不同 written_at",
        "信息科立即排查,人工审计",
    )

    # ---- 7xxx 监督 / 事件总线 ----
    SUPERVISOR_SCAN_OK = HisAuditCode(
        "HIS-CC-7101",
        "INFO",
        "周期扫描完成",
        "ConfigChangeAuditor.scan_targets() 完成,last_scan_at 更新",
        "无需操作",
    )
    SUPERVISOR_DEDUP = HisAuditCode(
        "HIS-CC-7102",
        "INFO",
        "监督器去重生效",
        "同一 qualified_name 多次触发,只起一次 ConfigChangePipeline",
        "无需操作",
    )
    SUPERVISOR_ESCALATE = HisAuditCode(
        "HIS-CC-7103",
        "WARN",
        "监督器升级人工",
        "连续失败 N 次后转 AWAITING_HUMAN_RETRY",
        "信息科在 CLI 敲 `his-cg retry <qn>` 或 `his-cg skip <qn>`",
    )
    EVENT_RECEIVED = HisAuditCode(
        "HIS-CC-7104",
        "INFO",
        "事件总线收到变更事件",
        "in-process publish 或 webhook POST /webhook/config-change,event_id 入登记",
        "无需操作",
    )
    EVENT_DEDUP = HisAuditCode(
        "HIS-CC-7105",
        "WARN",
        "事件总线去重",
        "同 event_id 多次发布,只起一次管线",
        "无需操作",
    )
    WEBHOOK_AUTH_FAILED = HisAuditCode(
        "HIS-CC-7106",
        "BLOCKER",
        "webhook 鉴权失败",
        "Bearer token 校验失败,POST 拒绝",
        "信息科检查 .env 中 WEBHOOK_SECRET 是否一致",
    )

    # ---- 8xxx 审计 / 报告 ----
    AUDIT_WRITE_OK = HisAuditCode(
        "HIS-CC-8101",
        "INFO",
        "审计写入成功",
        "AuditEntry 落持久层,event_id + parent_event_id + qualified_name 索引生效",
        "无需操作",
    )
    AUDIT_WRITE_FAILED = HisAuditCode(
        "HIS-CC-8102",
        "BLOCKER",
        "审计写入失败",
        "持久层 IO 异常或事务失败,管线立即停,抛 AUDIT_WRITE_FAILED FFDC",
        "信息科检查 DB 连通性,排查 logs/audit_failed_*.log",
    )
    AUDIT_CHAIN_BROKEN = HisAuditCode(
        "HIS-CC-8103",
        "BLOCKER",
        "审计链断点",
        "parent_event_id 引用的上一条 event_id 不存在,链完整性失败",
        "信息科立即排查,人工补登",
    )
    REPORT_EXPORT_OK = HisAuditCode(
        "HIS-CC-8104",
        "INFO",
        "报告导出成功",
        "export_audit_package(qualified_name) 生成 .md/.json/.csv 三种格式",
        "医保办可在 docs/screenshots/sample_report.* 查看样例",
    )
    REPORT_SCHEMA_MISMATCH = HisAuditCode(
        "HIS-CC-8105",
        "ERROR",
        "报告 schema 不匹配",
        "report.json 校验 JSON Schema 失败,导出失败",
        "信息科排查数据完整性,人工补单",
    )

    # ---- 9xxx 集成层 / 引擎宿主 ----
    ENGINE_REGISTERED = HisAuditCode(
        "HIS-CC-9101",
        "INFO",
        "管线定义注册",
        "HisConfigEngineHost.register_pipeline 完成,init→audit→child instance 模板跑通",
        "无需操作",
    )
    ENGINE_REFRESHED = HisAuditCode(
        "HIS-CC-9102",
        "INFO",
        "管线定义刷新",
        "POST /governance/engines/refresh 重读最新管线定义",
        "无需操作",
    )
    ENGINE_SHUTDOWN = HisAuditCode(
        "HIS-CC-9103",
        "INFO",
        "引擎宿主 shutdown",
        "走 initialize→audit→child instance→shutdown 模板,审计写盘",
        "无需操作",
    )
    HIS_INTERFACE_UNREACHABLE = HisAuditCode(
        "HIS-CC-9104",
        "ERROR",
        "HIS 接口不可达",
        "real_client fetch_price_item / fetch_mapping_item 超时或连接失败",
        "信息科检查 HIS_BASE_URL / HIS_TOKEN,排查网络",
    )
    MEDICARE_INTERFACE_UNREACHABLE = HisAuditCode(
        "HIS-CC-9105",
        "ERROR",
        "医保接口不可达",
        "real_client 调医保平台返回错误",
        "信息科检查 MEDICARE_BASE_URL / MEDICARE_TOKEN",
    )
    CONTRACT_LOAD_FAILED = HisAuditCode(
        "HIS-CC-9106",
        "ERROR",
        "集成契约加载失败",
        "contracts/*.json 解析失败或字段缺失",
        "信息科排查 contracts 目录",
    )

    # ---- 通知钩子 ----
    NOTIFY_WEBHOOK_OK = HisAuditCode(
        "HIS-CC-9201",
        "INFO",
        "通知 webhook 触发成功",
        "状态推进到 APPLIED/REVOKED 时 webhook 投递成功,HMAC 签名校验通过",
        "无需操作",
    )
    NOTIFY_WEBHOOK_FAILED = HisAuditCode(
        "HIS-CC-9202",
        "WARN",
        "通知 webhook 重试耗尽",
        "webhook 投递失败 3 次,FFDC 入 audit",
        "信息科检查 WEBHOOK_URL 是否可达",
    )

    def __init__(self, code: HisAuditCode) -> None:
        self._code = code

    @property
    def code(self) -> HisAuditCode:
        return self._code

    @property
    def messageId(self) -> str:
        return self._code.messageId

    @property
    def severity(self) -> str:
        return self._code.severity

    @property
    def message(self) -> str:
        return self._code.message

    @property
    def systemAction(self) -> str:
        return self._code.systemAction

    @property
    def userAction(self) -> str:
        return self._code.userAction

    def to_dict(self) -> Dict[str, str]:
        return self._code.to_dict()


# --- 检索辅助 -----------------------------------------


# 按 messageId 索引(用于异常 -> 审计反查)
_BY_MESSAGE_ID: Dict[str, HisAuditCodeCatalog] = {c.messageId: c for c in HisAuditCodeCatalog}


def audit_code_for_message_id(message_id: str) -> Optional[HisAuditCodeCatalog]:
    """根据 messageId 反查审计码 —— 用于异常抛出后审计写入。

    >>> audit_code_for_message_id("HIS-CC-1001") is None  # 异常编号不在审计目录(异常和审计分开)
    True
    >>> audit_code_for_message_id("HIS-CC-1101").messageId
    'HIS-CC-1101'
    """
    return _BY_MESSAGE_ID.get(message_id)


def all_codes() -> List[HisAuditCode]:
    """目录中所有审计码(按 messageId 升序)。"""
    return sorted(
        (c.code for c in HisAuditCodeCatalog),
        key=lambda c: c.messageId,
    )


def codes_by_severity(severity: str) -> List[HisAuditCode]:
    """按 severity 过滤(`INFO` / `WARN` / `ERROR` / `BLOCKER` / `AUDIT`)。"""
    return [c.code for c in HisAuditCodeCatalog if c.severity == severity]


def codes_by_event_type(event_type: str) -> List[HisAuditCode]:
    """按事件类型过滤 —— `event_type` 与 messageId 前缀的语义段匹配。

    例子:
    - `event_type="state"` -> `11xx` 状态推进相关
    - `event_type="compliance"` -> `21xx` 合规相关
    - `event_type="impact"` -> `31xx` 影响面相关
    - `event_type="dryrun"` -> `41xx` 对账模拟相关
    - `event_type="confirm"` -> `51xx` 确认相关
    - `event_type="apply"` -> `61xx` 回写相关
    - `event_type="supervisor"` -> `71xx` 监督相关
    - `event_type="audit"` -> `81xx` 审计相关
    - `event_type="engine"` -> `91xx` 引擎宿主相关
    - `event_type="notify"` -> `92xx` 通知相关
    """
    segments = {
        "state": "11",
        "compliance": "21",
        "impact": "31",
        "dryrun": "41",
        "confirm": "51",
        "apply": "61",
        "supervisor": "71",
        "audit": "81",
        "engine": "91",
        "notify": "92",
    }
    prefix = segments.get(event_type.lower())
    if prefix is None:
        return []
    return [c.code for c in HisAuditCodeCatalog if c.messageId.startswith(f"HIS-CC-{prefix}")]


def assert_unique_codes() -> None:
    """断言目录中所有 messageId 唯一 —— 用于单元测试与启动期自检。

    重复时抛 `ValueError`,**不**抛 `ConfigChangeException`(此函数是纯校验)。
    """
    seen: Dict[str, HisAuditCode] = {}
    for c in HisAuditCodeCatalog:
        if c.messageId in seen:
            raise ValueError(
                f"Duplicate audit messageId: {c.messageId} "
                f"(also defined as {seen[c.messageId].message})"
            )
        seen[c.messageId] = c.code
