"""HTTP API 交付面 —— FastAPI 工厂 + 路由 + 鉴权占位。

对外暴露:
- `create_app(...)`: FastAPI 应用工厂,可注入 registry/engine_host/auditor/pipeline。
- `build_default_state()`: 默认应用状态构造器(注册中心 + 引擎宿主 + 监督器)。
- `app`: 单例 FastAPI app(uvicorn 启动用)。
- Pydantic 模型:`ChangeRequest` / `ChangeResponse` / `AuditTailResponse` /
  `ReportResponse` / `EngineRefreshResponse` / `ErrorResponse`。
- `bearer_token_dependency`: 占位 Bearer token 鉴权依赖。
"""

from his_config_governance.api.app import (
    AuditTailEntry,
    AuditTailResponse,
    ChangeRequest,
    ChangeResponse,
    EngineRefreshResponse,
    ErrorResponse,
    ReportResponse,
    app,
    bearer_token_dependency,
    build_default_state,
    create_app,
)

__all__ = [
    # 工厂
    "create_app",
    "build_default_state",
    "app",
    # Pydantic 模型
    "ChangeRequest",
    "ChangeResponse",
    "AuditTailEntry",
    "AuditTailResponse",
    "ReportResponse",
    "EngineRefreshResponse",
    "ErrorResponse",
    # 鉴权
    "bearer_token_dependency",
]