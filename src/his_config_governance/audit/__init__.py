"""审计模块 —— `HisAuditCode` 目录 + `audit_log` 服务 + `report` 报告导出 + `tail_guard` 守护。

对外暴露:
- `HisAuditCode`:审计码五要素载体。
- `HisAuditCodeCatalog`:≥40 条审计码枚举(覆盖 6 态 × 4 kind + 多事件类型)。
- `audit_code_for_message_id`:按编号反查审计码。
- `all_codes` / `codes_by_severity` / `codes_by_event_type`:目录检索。
- `assert_unique_codes`:目录唯一性自检。
- `AuditEntry`:单条审计条目。
- `AuditLogBackend`:`Protocol`,可插拔后端(Task 11 接入 SQLAlchemy)。
- `InMemoryAuditLogBackend`:默认内存后端。
- `get_default_backend` / `set_default_backend` / `reset_default_backend`:后端切换。
- `write_audit` / `tail_audit` / `export_audit_json` / `get_audit_chain`:服务入口。
- `startup_self_check`:启动期唯一性自检。
- `AuditChain` / `ChainBreak` / `ChainIntegrityReport`:链完整性(Task 25)。
- `ReportPackage`:报告包数据载体(Task 9 + Task 27,飞检 / 医保拒付申诉材料)。
- `export_audit_package`:报告导出主入口 —— Markdown + JSON + CSV 三格式(Task 27)。
- `REPORT_JSON_SCHEMA` / `validate_report_payload` / `ReportSchemaError`:JSON
  Schema 校验(Task 27)。
- `SUMMARY_COLUMNS` / `AUDIT_CHAIN_COLUMNS` / `write_summary_csv` /
  `write_audit_chain_csv`:CSV 导出(Task 27)。
- `AuditTailGuard` / `PendingAuditEntry` / `TailGuardHealth`:tail 守护(Task 26)。
- `install_default_guard` / `get_default_guard` / `clear_default_guard`:守护默认单例。
- `health_dict_for_api`:API 层健康端点助手。
"""

from his_config_governance.audit.audit_code import (
    HisAuditCode,
    HisAuditCodeCatalog,
    all_codes,
    assert_unique_codes,
    audit_code_for_message_id,
    codes_by_event_type,
    codes_by_severity,
)
from his_config_governance.audit.code_registry import (
    EVENT_TYPE_SEGMENTS,
    VALID_SEVERITIES,
    CodeRegistry,
    get_default_registry,
    reset_default_registry,
)
from his_config_governance.audit.audit_log import (
    AuditEntry,
    AuditLogBackend,
    InMemoryAuditLogBackend,
    export_audit_json,
    get_audit_chain,
    get_default_backend,
    reset_default_backend,
    set_default_backend,
    startup_self_check,
    tail_audit,
    write_audit,
)
from his_config_governance.audit.chain import (
    AuditChain,
    ChainBreak,
    ChainIntegrityReport,
)
from his_config_governance.audit.report import (
    ReportPackage,
    export_audit_package,
)
from his_config_governance.audit.report_csv import (
    AUDIT_CHAIN_COLUMNS,
    SUMMARY_COLUMNS,
    build_audit_chain_rows,
    build_summary_row,
    write_audit_chain_csv,
    write_summary_csv,
)
from his_config_governance.audit.report_schemas import (
    REPORT_JSON_SCHEMA,
    REPORT_SCHEMA_VERSION,
    ReportSchemaError,
    inject_schema_version,
    validate_report_payload,
)
from his_config_governance.audit.tail_guard import (
    AuditTailGuard,
    PendingAuditEntry,
    TailGuardBackendError,
    TailGuardConfigError,
    TailGuardHealth,
    clear_default_guard,
    get_default_guard,
    health_dict_for_api,
    install_default_guard,
)

__all__ = [
    # 审计码目录
    "HisAuditCode",
    "HisAuditCodeCatalog",
    "audit_code_for_message_id",
    "all_codes",
    "codes_by_severity",
    "codes_by_event_type",
    "assert_unique_codes",
    "CodeRegistry",
    "get_default_registry",
    "reset_default_registry",
    "EVENT_TYPE_SEGMENTS",
    "VALID_SEVERITIES",
    # 审计条目
    "AuditEntry",
    # 后端
    "AuditLogBackend",
    "InMemoryAuditLogBackend",
    "get_default_backend",
    "set_default_backend",
    "reset_default_backend",
    # 服务入口
    "write_audit",
    "tail_audit",
    "export_audit_json",
    "get_audit_chain",
    "startup_self_check",
    # 链完整性(Task 25)
    "AuditChain",
    "ChainBreak",
    "ChainIntegrityReport",
    # 报告导出(Task 9 + Task 27)
    "ReportPackage",
    "export_audit_package",
    # 报告 JSON Schema(Task 27)
    "REPORT_JSON_SCHEMA",
    "REPORT_SCHEMA_VERSION",
    "ReportSchemaError",
    "validate_report_payload",
    "inject_schema_version",
    # 报告 CSV 导出(Task 27)
    "SUMMARY_COLUMNS",
    "AUDIT_CHAIN_COLUMNS",
    "build_summary_row",
    "build_audit_chain_rows",
    "write_summary_csv",
    "write_audit_chain_csv",
    # tail 守护(Task 26)
    "AuditTailGuard",
    "PendingAuditEntry",
    "TailGuardHealth",
    "TailGuardConfigError",
    "TailGuardBackendError",
    "install_default_guard",
    "get_default_guard",
    "clear_default_guard",
    "health_dict_for_api",
]
