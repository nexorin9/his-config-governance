"""FastAPI HTTP 交付面 —— 医保办申诉 / 信息科健康扫描 / 物价员内嵌三类岗位的入口。

## 路由

| Method | Path                                  | 用途                                  | 消费方          |
|--------|---------------------------------------|---------------------------------------|-----------------|
| POST   | `/changes`                            | 触发一次五段管线                     | 物价员/医保办   |
| GET    | `/audit`                              | 按 qualified_name 查审计链           | 医保办申诉岗    |
| GET    | `/report`                             | 导出报告(Markdown + JSON)            | 医保办/飞检员   |
| POST   | `/governance/engines/refresh`         | 引擎宿主热刷新管线                   | 信息科运维      |
| POST   | `/changes/{qn}/confirm`               | 人工确认 AWAITING_CONFIRM → APPLIED   | 物价员/医保办   |
| POST   | `/changes/{qn}/reject`                | 人工拒绝 AWAITING_CONFIRM → REVOKED   | 物价员/医保办   |

## 鉴权(占位)

`Authorization: Bearer <token>` 通过 `bearer_token_dependency` 校验。
当前为**占位实现** —— 任意非空字符串即可通过;无 OAuth 流程,生产替换为
对接 HIS / 医保 IdP 的真实校验逻辑(接口形状已确定)。

## 状态

FastAPI `app.state` 持有:

- `registry` —— `ItemRegistry`(HIS 配置资产注册中心)
- `engine_host` —— `HisConfigEngineHost`(管线注册 + 生命周期)
- `auditor` —— `ConfigChangeAuditor`(监督器,触发源)
- `audit_backend` —— `AuditLogBackend`(审计后端)
- `confirm_stage` —— `ConfirmStage`(人工确认阶段 + 锁 + 持久化)

`create_app(...)` 工厂可注入以上依赖,便于测试与生产切换。
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from his_config_governance.audit.audit_log import (
    AuditEntry,
    tail_audit,
)
from his_config_governance.audit.report import export_audit_package
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.engine_host import HisConfigEngineHost
from his_config_governance.pipeline.pipeline_connector import (
    PipelineRunResult,
    SequentialConfigChangePipeline,
)
from his_config_governance.pipeline.stages.confirm import ConfirmStage
from his_config_governance.registry.item_registry import ItemRegistry
from his_config_governance.supervisor.auditor import ConfigChangeAuditor
from his_config_governance.supervisor.event_bus import Event, EventBus, EventType

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Pydantic 请求 / 响应模型
# ---------------------------------------------------------------------------


class ChangeRequest(BaseModel):
    """POST /changes 请求体 —— 触发一次五段管线。

    Attributes:
        qualified_name: 持久 stable id;注册中心匹配键。
        kind: 资产类型(PRICE / MAPPING / BUNDLE / INTERFACE)。
        payload: 业务字段 dict;与对应 kind 的契约一致(price_items / mapping_items / interface_items)。
        confirm: 是否在管线 AWAITING_CONFIRM 闸口处直接确认(默认 False —— 留给人工)。
    """

    qualified_name: str = Field(..., min_length=1)
    kind: str = Field(..., min_length=1)  # kind 合法性由 handler 校验(便于返 400)
    payload: Dict[str, Any] = Field(default_factory=dict)
    confirm: bool = False


class ChangeResponse(BaseModel):
    """POST /changes 响应体 —— 管线执行结果摘要。"""

    qualified_name: str
    final_state: str
    state_timeline: List[str]
    stage_outcomes: Dict[str, Any]
    ffdc: Optional[Dict[str, Any]] = None


class AuditTailEntry(BaseModel):
    """GET /audit 单条响应 —— AuditEntry 摘要。"""

    event_id: str
    qualified_name: str
    messageId: str = Field(..., alias="messageId")  # 对齐 AuditEntry 字段名
    severity: str
    message: str
    occurred_at: str

    model_config = {"populate_by_name": True}


class AuditTailResponse(BaseModel):
    """GET /audit 响应体 —— 审计链(最近 N 条)。"""

    qualified_name: str
    entries: List[AuditTailEntry]
    entry_count: int


class ReportResponse(BaseModel):
    """GET /report 响应体 —— 报告导出路径与字段。"""

    qualified_name: str
    markdown_path: str
    json_path: str
    generated_at: str
    audit_chain_size: int
    report_kind: Optional[str] = None
    summary_csv_path: Optional[str] = None
    audit_chain_csv_path: Optional[str] = None
    formats: List[str] = []


class EngineRefreshResponse(BaseModel):
    """POST /governance/engines/refresh 响应体 —— 已刷新的管线列表。"""

    refreshed: List[str]
    server_name: str


class ConfirmRequest(BaseModel):
    """POST /changes/{qn}/confirm 与 /changes/{qn}/reject 请求体 —— 人工确认/拒绝。

    Attributes:
        event_id: 关联的事件 id(必填)。
        token_id: ConfirmationToken.id(可选 —— 留空则按 event_id 自动查)。
        user: 操作者标识(必填,非空字符串)。
        reason: 拒绝原因(仅 reject 用)。
    """

    event_id: str = Field(..., min_length=1)
    token_id: Optional[str] = None
    user: str = Field(..., min_length=1)
    reason: Optional[str] = None


class ConfirmResponse(BaseModel):
    """POST /changes/{qn}/confirm 与 /changes/{qn}/reject 响应体。"""

    qualified_name: str
    new_state: str
    confirmed_by: Optional[str] = None
    confirmed_at: Optional[str] = None
    token_id: Optional[str] = None
    event_id: str


class ErrorResponse(BaseModel):
    """统一错误响应 —— ConfigChangeException FFDC 五字段 + HTTP 状态码。"""

    error_code: str
    message: str
    ffdc: Dict[str, Any]


class WebhookConfigChangeRequest(BaseModel):
    """POST /webhook/config-change 请求体 —— 外部系统推送配置变更事件。

    Attributes:
        event_id: 事件唯一 id(可选 —— 留空则由系统生成 UUID4)。
        qualified_name: `ConfigItem.qualified_name`;监督器按它去重并查 registry。
        event_type: 事件类型(CREATE / UPDATE / REVOKE)。
        source: 事件来源(HIS / MEDICARE / INTERFACE / BUNDLE);FFDC 必含。
        payload: 业务字段 dict(可选)。
    """

    event_id: Optional[str] = None
    qualified_name: str = Field(..., min_length=1)
    event_type: str = Field(..., min_length=1)
    source: str = "HIS"
    payload: Dict[str, Any] = Field(default_factory=dict)


class WebhookConfigChangeResponse(BaseModel):
    """POST /webhook/config-change 响应体 —— 事件分发结果摘要。

    Attributes:
        event_id: 入登记的事件 id(若留空则由系统生成并回填)。
        qualified_name: 与请求一致。
        event_type: 与请求一致(枚举字符串)。
        source: 与请求一致。
        triggered_subscribers: 实际触发的订阅者数量(0 表示重复 / 无订阅者)。
        duplicated: 是否被去重(EVENT_BUS_DUPLICATE);True 时 triggered_subscribers=0。
    """

    event_id: str
    qualified_name: str
    event_type: str
    source: str
    triggered_subscribers: int
    duplicated: bool = False


# ---------------------------------------------------------------------------
# 鉴权(占位 Bearer token)
# ---------------------------------------------------------------------------


def bearer_token_dependency(request: Request) -> str:
    """校验 `Authorization: Bearer <token>` —— 当前为占位实现。

    占位策略:
    - 头不存在 → 401
    - 头格式错 → 401
    - token 非空 → 通过(返回 token 字符串)

    生产替换:对接 HIS / 医保 IdP 的真实校验(OAuth / SSO);接口形状不变。
    """
    auth_header = request.headers.get("Authorization", "")
    if not auth_header:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing Authorization header",
            headers={"WWW-Authenticate": "Bearer"},
        )
    parts = auth_header.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid Authorization header format (expected 'Bearer <token>')",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = parts[1].strip()
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="empty bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return token


# ---------------------------------------------------------------------------
# 共享状态(注入)
# ---------------------------------------------------------------------------


def build_default_state() -> Dict[str, Any]:
    """构造默认应用状态 —— 注册中心 + 引擎宿主 + 监督器 + 默认管线 + confirm。

    Returns:
        dict —— 可直接赋给 `app.state.*` 或作为 CLI 的状态容器。
    """
    registry = ItemRegistry()
    pipeline = SequentialConfigChangePipeline(name="default")
    # 注册审计 hook —— 把 state_transition 等事件写入审计链
    pipeline.register_audit_hook(_state_transition_audit_hook)

    engine_host = HisConfigEngineHost(
        server_name="his-config-governance",
        audit_callback=None,  # 默认无回调;接入持久化时再补
    )
    engine_host.register_pipeline(pipeline.name, pipeline)
    auditor = ConfigChangeAuditor(registry=registry, pipeline=pipeline)
    confirm_stage = ConfirmStage(
        name="confirm-api",
        audit_hook=_state_transition_audit_hook,
    )
    confirm_stage.start()
    return {
        "registry": registry,
        "engine_host": engine_host,
        "auditor": auditor,
        "pipeline": pipeline,
        "confirm_stage": confirm_stage,
    }


def _state_transition_audit_hook(item, payload: Dict[str, Any]) -> None:
    """把管线 state_transition 事件写入审计链。

    把 ConfigState 映射到 HisAuditCode 11xx 段(状态推进明细)。
    失败时不抛异常 —— 审计 hook 失败仅记录日志,避免污染管线主路径
    (与 `_fire_audit_hook` 兜底一致)。
    """
    if payload.get("event") != "state_transition":
        return
    from his_config_governance.audit.audit_log import write_audit
    from his_config_governance.audit.audit_code import codes_by_event_type

    target_state = payload.get("to", "")
    # 11xx 状态推进;找到对应 code
    candidates = codes_by_event_type("state")
    msg_id = None
    summary = f"state_transition -> {target_state}"
    for code in candidates:
        # code.messageId 末位与 target_state 哈希对齐(粗略映射)
        # 简单按字面量匹配:HisAuditCodeCatalog 11xx 段每个 code.message 对应 state 名
        if target_state.lower() in code.message.lower():
            msg_id = code.messageId
            summary = code.message
            break
    if msg_id is None:
        msg_id = "HIS-CC-1101"  # 兜底 DRAFT
    try:
        write_audit(
            message_id=msg_id,
            qualified_name=item.qualified_name,
            properties={"new_state": target_state},
            message=summary,
        )
    except Exception:  # pragma: no cover - 兜底
        pass


def _write_event_dedup_audit(event, exc: ConfigChangeException) -> None:
    """写 EVENT_DEDUP 审计(HIS-CC-7105)—— webhook 收到重复 event_id 时。

    失败不抛异常(审计 hook 失败仅记日志,避免污染 webhook 主路径)。
    """
    try:
        from his_config_governance.audit.audit_log import write_audit

        write_audit(
            message_id="HIS-CC-7105",
            qualified_name=event.qualified_name,
            properties={
                "event_id": event.event_id,
                "event_type": event.event_type.value,
                "source": event.source,
                "dedupe_reason": "event_id_already_seen",
                "ffdc_message_id": exc.message_id,
            },
        )
    except Exception:  # pragma: no cover - 兜底
        pass


# ---------------------------------------------------------------------------
# FastAPI 应用工厂
# ---------------------------------------------------------------------------


def create_app(
    *,
    registry: Optional[ItemRegistry] = None,
    engine_host: Optional[HisConfigEngineHost] = None,
    auditor: Optional[ConfigChangeAuditor] = None,
    pipeline: Optional[SequentialConfigChangePipeline] = None,
) -> FastAPI:
    """FastAPI 应用工厂 —— 可注入依赖,便于测试。

    Args:
        registry: HIS 配置资产注册中心(默认新建空 registry)。
        engine_host: 引擎宿主(默认新建 + 注册 default pipeline)。
        auditor: 监督器(默认基于 registry + pipeline 新建)。
        pipeline: 默认管线(默认 SequentialConfigChangePipeline)。

    Returns:
        FastAPI app。
    """
    app = FastAPI(
        title="HIS 配置接入与治理系统",
        version="0.1.0",
        description=(
            "类型化注册 + 顺序治理管线 + 周期/事件监督 + 审计五要素。"
            "对接物价员、医保办、信息科三类岗位的日常配置治理工作。"
        ),
    )

    # ---- 注入默认状态(允许外部覆盖) ----
    state = build_default_state()
    if registry is not None:
        state["registry"] = registry
        # 同步覆盖 auditor 引用(若 auditor 未显式传入,重建)
        if auditor is None:
            auditor = ConfigChangeAuditor(registry=registry, pipeline=state["pipeline"])
            state["auditor"] = auditor
    if engine_host is not None:
        state["engine_host"] = engine_host
    if pipeline is not None:
        state["pipeline"] = pipeline
        if auditor is not None:
            auditor._pipeline = pipeline  # noqa: SLF001 (测试可控)
    if auditor is not None:
        state["auditor"] = auditor

    app.state.registry = state["registry"]
    app.state.engine_host = state["engine_host"]
    app.state.auditor = state["auditor"]
    app.state.pipeline = state["pipeline"]
    app.state.confirm_stage = state["confirm_stage"]
    app.state.event_bus = state["auditor"].event_bus

    # ---- 路由注册 ----
    _register_routes(app)

    return app


def _register_routes(app: FastAPI) -> None:
    """注册所有 HTTP 路由 —— 在 `create_app` 内部调用。"""

    # ---- Task 28: 健康/就绪/指标端点(无鉴权,k8s 探针语义) ----

    @app.get(
        "/healthz",
        summary="存活探针(liveness probe)",
        response_class=JSONResponse,
    )
    def get_healthz() -> Dict[str, Any]:
        """存活探针 —— 进程在跑就 200,不依赖外部系统。

        适用:k8s livenessProbe / 监控系统"实例是否还活着"。
        不读 DB、不调管线、不查 supervisor;只确认 app 进程在响应。
        """
        return {"status": "ok", "service": "his-config-governance"}

    @app.get(
        "/readyz",
        summary="就绪探针(readiness probe)",
        response_class=JSONResponse,
        responses={503: {"model": ErrorResponse}},
    )
    def get_readyz() -> JSONResponse:
        """就绪探针 —— DB / supervisor 都在就绪态才 200,否则 503。

        适用:k8s readinessProbe / 监控系统"实例能不能接活"。
        - DB 连通性:SQLite 走 `PRAGMA quick_check`;其他走 `SELECT 1`
        - 监督器状态:auditor 内部 `list_targets` 正常返回
        - in_flight 计数:暴露给 Prometheus 同一数据源
        """
        checks: Dict[str, Any] = {}
        overall_ok = True

        # 1) DB 连通性
        try:
            from his_config_governance.persistence.database import get_engine
            from sqlalchemy import text

            engine = get_engine()
            url = str(engine.url)
            with engine.connect() as conn:
                if url.startswith("sqlite"):
                    row = conn.execute(text("PRAGMA quick_check")).fetchone()
                    db_ok = bool(row) and str(row[0]).lower() == "ok"
                    checks["db"] = {
                        "status": "ok" if db_ok else "error",
                        "url": url,
                        "detail": str(row[0]) if row else "no_result",
                    }
                else:
                    conn.execute(text("SELECT 1"))
                    checks["db"] = {"status": "ok", "url": url}
        except Exception as exc:  # pragma: no cover - DB 故障
            checks["db"] = {"status": "error", "error": str(exc)}
            overall_ok = False

        # 2) 监督器状态 + in_flight 计数
        try:
            auditor: ConfigChangeAuditor = app.state.auditor
            targets = auditor.list_targets()
            in_flight = sum(
                1 for t in targets if t.state.value == "PROCESSING"
            )
            # 把 in_flight 推给 Prometheus Gauge
            try:
                from his_config_governance.observability.metrics import (
                    set_in_flight_changes,
                )
                set_in_flight_changes(in_flight)
            except Exception:  # pragma: no cover
                pass
            checks["supervisor"] = {
                "status": "ok",
                "target_count": len(targets),
                "in_flight": in_flight,
            }
        except Exception as exc:  # pragma: no cover
            checks["supervisor"] = {"status": "error", "error": str(exc)}
            overall_ok = False

        # 3) 审计后端健康
        try:
            from his_config_governance.audit.audit_log import get_default_backend
            from his_config_governance.audit.tail_guard import get_default_guard

            backend = get_default_backend()
            guard = get_default_guard()
            checks["audit"] = {
                "status": "ok",
                "backend": type(backend).__name__,
                "tail_guard_running": guard.is_running() if guard else False,
            }
        except Exception as exc:  # pragma: no cover
            checks["audit"] = {"status": "error", "error": str(exc)}
            overall_ok = False

        body = {
            "status": "ok" if overall_ok else "error",
            "service": "his-config-governance",
            "checks": checks,
        }
        status_code = (
            status.HTTP_200_OK if overall_ok else status.HTTP_503_SERVICE_UNAVAILABLE
        )
        return JSONResponse(content=body, status_code=status_code)

    @app.get(
        "/metrics",
        summary="Prometheus 文本指标",
        response_class=PlainTextResponse,
    )
    def get_metrics() -> PlainTextResponse:
        """Prometheus 文本格式 —— 监控/Prometheus 抓取。

        输出至少含四条线:
        - `his_cg_pipeline_runs_total` —— 五段管线累计运行
        - `his_cg_audit_entries_total` —— 审计条目累计写入
        - `his_cg_in_flight_changes` —— 监督器 PROCESSING 计数
        - `his_cg_events_deduplicated_total` —— 事件总线去重累计
        """
        try:
            from his_config_governance.observability.metrics import (
                render_prometheus,
            )
            from his_config_governance.supervisor.auditor import (
                ConfigChangeAuditor,
            )

            # /metrics 触发时刷新 in_flight gauge —— 与 /readyz 共用同一来源
            auditor: ConfigChangeAuditor = app.state.auditor
            targets = auditor.list_targets()
            in_flight = sum(
                1 for t in targets if t.state.value == "PROCESSING"
            )
            from his_config_governance.observability.metrics import (
                set_in_flight_changes,
            )
            set_in_flight_changes(in_flight)
        except Exception:  # pragma: no cover - 指标层失败不能拖垮端点
            pass

        body = render_prometheus()
        return PlainTextResponse(content=body, media_type="text/plain; version=0.0.4")

    @app.post(
        "/changes",
        response_model=ChangeResponse,
        responses={400: {"model": ErrorResponse}, 500: {"model": ErrorResponse}},
    )
    def post_changes(
        body: ChangeRequest,
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001 - 鉴权占位
    ) -> ChangeResponse:
        """触发一次五段治理管线 —— 物价员/医保办内嵌入口。

        流程:
        1. 校验 + 注册 ConfigItem(state=DRAFT)
        2. 调用监督器 `enqueue_pipeline(qualified_name)`
        3. 五段管线自动顺序跑;若 AWAITING_CONFIRM 且 body.confirm=True 则直接推 APPLIED
        4. 返回 PipelineRunResult 摘要
        """
        registry: ItemRegistry = app.state.registry
        auditor: ConfigChangeAuditor = app.state.auditor

        try:
            kind_enum = HisConfigItemKind(body.kind)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"unknown kind: {body.kind}",
            ) from exc

        item = ConfigItem(
            qualified_name=body.qualified_name,
            kind=kind_enum,
            state=ConfigState.DRAFT,
            payload=body.payload,
        )
        registry.register(item)

        # 若 body.confirm=True,在监督器 enqueue 之前给 pipeline 注入 confirm_callback
        pipeline = auditor.pipeline
        if body.confirm:
            _confirm_token = {"called": False}

            def _confirm(item: ConfigItem) -> bool:  # noqa: ARG001
                _confirm_token["called"] = True
                return True

            pipeline._confirm_callback = _confirm  # noqa: SLF001 - 测试/CLI 可控

        try:
            result: PipelineRunResult = auditor.enqueue_pipeline(
                body.qualified_name, event_id=None
            )
        except ConfigChangeException as exc:
            # 失败 N 次后 SUPERVISOR_BACKOFF_TRIPPED —— escalate
            raise _to_http_exception(exc) from exc

        # 还原 confirm_callback(防止后续请求误用)
        if body.confirm:
            pipeline._confirm_callback = None  # noqa: SLF001

        # 关键:把管线跑完的最新 item 写回注册中心 —— 后续 GET /audit / GET /report
        # 才能看到 APPLIED 状态而非 DRAFT
        registry.register(result.item)

        final_state = result.item.state.value
        # state_timeline 至少含初始 DRAFT
        return ChangeResponse(
            qualified_name=result.item.qualified_name,
            final_state=final_state,
            state_timeline=list(result.state_timeline),
            stage_outcomes=result.stage_outcomes,
            ffdc=result.ffdc,
        )

    @app.get(
        "/audit",
        response_model=AuditTailResponse,
    )
    def get_audit(
        qualified_name: str,
        limit: int = 50,
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001
    ) -> AuditTailResponse:
        """按 qualified_name 取最近 N 条审计 —— 医保办申诉岗使用。"""
        if limit <= 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="limit must be > 0",
            )
        entries = tail_audit(limit=limit, qualified_name=qualified_name)
        return AuditTailResponse(
            qualified_name=qualified_name,
            entries=[
                AuditTailEntry(
                    event_id=e.event_id,
                    qualified_name=e.qualified_name,
                    messageId=e.messageId,
                    severity=e.severity,
                    message=e.message,
                    occurred_at=e.occurred_at,
                )
                for e in entries
            ],
            entry_count=len(entries),
        )

    @app.get(
        "/report",
        response_model=ReportResponse,
    )
    def get_report(
        qualified_name: str,
        output_dir: Optional[str] = None,
        formats: Optional[str] = None,
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001
    ) -> ReportResponse:
        """导出报告(Markdown + JSON + CSV) —— 飞检/医保拒付申诉材料。

        `formats` 为可选逗号分隔字符串,元素 ∈ {"markdown","json","csv"}。
        留空或不传则默认三种格式都生成。
        """
        # 解析 formats 字符串为列表;留空 = 三种全要
        requested_formats: Optional[List[str]] = None
        if formats:
            requested_formats = [
                f.strip() for f in formats.split(",") if f.strip()
            ]
        try:
            package = export_audit_package(
                qualified_name,
                output_dir=output_dir,
                formats=requested_formats,
            )
        except ConfigChangeException as exc:
            raise _to_http_exception(exc) from exc

        return ReportResponse(
            qualified_name=package.qualified_name,
            markdown_path=str(package.markdown_path),
            json_path=str(package.json_path),
            generated_at=package.generated_at,
            audit_chain_size=package.audit_chain_size,
            report_kind=package.report_kind,
            summary_csv_path=(
                str(package.summary_csv_path)
                if package.summary_csv_path is not None
                else None
            ),
            audit_chain_csv_path=(
                str(package.audit_chain_csv_path)
                if package.audit_chain_csv_path is not None
                else None
            ),
            formats=requested_formats or ["markdown", "json", "csv"],
        )

    @app.post(
        "/governance/engines/refresh",
        response_model=EngineRefreshResponse,
    )
    def post_engines_refresh(
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001
    ) -> EngineRefreshResponse:
        """引擎宿主热刷新管线(不重启进程) —— 信息科运维入口。"""
        engine_host: HisConfigEngineHost = app.state.engine_host
        try:
            refreshed = engine_host.refresh(name=None)
        except ConfigChangeException as exc:
            raise _to_http_exception(exc) from exc

        return EngineRefreshResponse(
            refreshed=refreshed,
            server_name=engine_host.server_name,
        )

    @app.post(
        "/changes/{qualified_name}/confirm",
        response_model=ConfirmResponse,
        responses={
            400: {"model": ErrorResponse},
            404: {"model": ErrorResponse},
            409: {"model": ErrorResponse},
        },
    )
    def post_confirm_change(
        qualified_name: str,
        body: ConfirmRequest,
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001
    ) -> ConfirmResponse:
        """人工确认 —— 把 AWAITING_CONFIRM 状态的 ConfigItem 推到 APPLIED。

        409 Conflict 表示并发确认冲突或状态非法跃迁。
        """
        registry: ItemRegistry = app.state.registry
        confirm_stage: ConfirmStage = app.state.confirm_stage
        item = registry.lookup(qualified_name)
        if item is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"qualified_name not registered: {qualified_name}",
            )
        # 若 token_id 留空,按 (qn, event_id) 自动取
        token_id = body.token_id
        if token_id is None:
            existing = confirm_stage.backend.fetch(qualified_name, body.event_id)
            if existing is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"no ConfirmationToken for {qualified_name} event_id={body.event_id}",
                )
            token_id = existing.token_id

        try:
            new_item = confirm_stage.confirm(
                item,
                event_id=body.event_id,
                token_id=token_id,
                user=body.user,
            )
        except ConfigChangeException as exc:
            raise _to_http_exception(exc) from exc

        registry.register(new_item)

        return ConfirmResponse(
            qualified_name=qualified_name,
            new_state=new_item.state.value,
            confirmed_by=confirm_stage.last_token_id and body.user,
            confirmed_at=confirm_stage.last_confirmed_at,
            token_id=confirm_stage.last_token_id,
            event_id=body.event_id,
        )

    @app.post(
        "/changes/{qualified_name}/reject",
        response_model=ConfirmResponse,
        responses={
            400: {"model": ErrorResponse},
            404: {"model": ErrorResponse},
            409: {"model": ErrorResponse},
        },
    )
    def post_reject_change(
        qualified_name: str,
        body: ConfirmRequest,
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001
    ) -> ConfirmResponse:
        """人工拒绝 —— 把 AWAITING_CONFIRM 状态的 ConfigItem 推到 REVOKED。"""
        registry: ItemRegistry = app.state.registry
        confirm_stage: ConfirmStage = app.state.confirm_stage
        item = registry.lookup(qualified_name)
        if item is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"qualified_name not registered: {qualified_name}",
            )
        token_id = body.token_id
        if token_id is None:
            existing = confirm_stage.backend.fetch(qualified_name, body.event_id)
            if existing is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"no ConfirmationToken for {qualified_name} event_id={body.event_id}",
                )
            token_id = existing.token_id

        try:
            new_item = confirm_stage.reject(
                item,
                event_id=body.event_id,
                token_id=token_id,
                user=body.user,
                reason=body.reason,
            )
        except ConfigChangeException as exc:
            raise _to_http_exception(exc) from exc

        registry.register(new_item)

        return ConfirmResponse(
            qualified_name=qualified_name,
            new_state=new_item.state.value,
            confirmed_by=body.user,
            confirmed_at=confirm_stage.last_confirmed_at,
            token_id=token_id,
            event_id=body.event_id,
        )

    @app.post(
        "/webhook/config-change",
        response_model=WebhookConfigChangeResponse,
        responses={
            400: {"model": ErrorResponse},
            401: {"model": ErrorResponse},
            409: {"model": ErrorResponse},
        },
    )
    def post_webhook_config_change(
        body: WebhookConfigChangeRequest,
        token: str = Depends(bearer_token_dependency),  # noqa: ARG001
    ) -> WebhookConfigChangeResponse:
        """webhook 入口 —— 外部系统(HIS / 医保平台)推送配置变更事件。

        流程:
        1. 校验 `event_type` 与 `source` 合法性(白名单)
        2. 构造 `Event` 对象(event_id 留空则系统自动生成 UUID4)
        3. 调 `event_bus.dispatch_sync(event)` 同步触发订阅者
        4. 监督器订阅者负责去重 + 写 EVENT_RECEIVED 审计(HIS-CC-7104)
        5. 触发管线 —— 五段顺序跑,与 POST /changes 共享管线路径

        鉴权失败 → 401;event_type / source 不合法 → 400;event_id 重复
        → 200 + duplicated=True(去重约定);其他异常 → _to_http_exception 映射
        """
        auditor: ConfigChangeAuditor = app.state.auditor
        event_bus: EventBus = auditor.event_bus

        # 1) 校验 event_type
        try:
            event_type_enum = EventType(body.event_type)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(
                    f"invalid event_type: {body.event_type!r}; "
                    f"expected one of CREATE / UPDATE / REVOKE"
                ),
            ) from exc

        # 2) 校验 source
        if body.source not in EventBus.VALID_SOURCES:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(
                    f"invalid source: {body.source!r}; "
                    f"expected one of {sorted(EventBus.VALID_SOURCES)}"
                ),
            )

        # 3) 构造 Event
        event = Event.create(
            qualified_name=body.qualified_name,
            event_type=event_type_enum,
            source=body.source,
            payload=body.payload,
            event_id=body.event_id,
        )

        # 4) 同步分发 —— 监督器订阅者负责去重 + 审计 + 管线触发
        try:
            triggered = event_bus.dispatch_sync(event)
            return WebhookConfigChangeResponse(
                event_id=event.event_id,
                qualified_name=event.qualified_name,
                event_type=event.event_type.value,
                source=event.source,
                triggered_subscribers=triggered,
                duplicated=False,
            )
        except ConfigChangeException as exc:
            # event_id 重复 —— 去重约定 → 200 + duplicated=True
            # + 写 EVENT_DEDUP 审计(HIS-CC-7105)供飞检/申诉链溯源
            if exc.message_id == "HIS-CC-7003":
                _write_event_dedup_audit(event, exc)
                return WebhookConfigChangeResponse(
                    event_id=event.event_id,
                    qualified_name=event.qualified_name,
                    event_type=event.event_type.value,
                    source=event.source,
                    triggered_subscribers=0,
                    duplicated=True,
                )
            raise _to_http_exception(exc) from exc


# ---------------------------------------------------------------------------
# 异常 → HTTP 状态码映射
# ---------------------------------------------------------------------------


def _to_http_exception(exc: ConfigChangeException) -> HTTPException:
    """ConfigChangeException → HTTPException;FFDC 五字段透传。"""
    # 状态码策略:
    # - 1xxx 状态机 / 2xxx 合规 / 3xxx 影响 / 4xxx dryrun / 5xxx confirm
    # - 6xxx apply / 7xxx 监督 / 8xxx 审计 / 9xxx 集成
    code_str = getattr(exc, "message_id", None) or "HIS-CC-9999"
    prefix = code_str.split("-")[-1][0] if code_str.startswith("HIS-CC-") else "9"

    status_code = status.HTTP_400_BAD_REQUEST
    if prefix in ("5", "7"):
        # 5xxx 人工确认冲突 / 7xxx 监督器冲突 → 409 Conflict
        status_code = status.HTTP_409_CONFLICT
    elif prefix == "8":
        # 审计写入失败 → 500
        status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    elif prefix == "9":
        # 集成层 → 502 Bad Gateway
        status_code = status.HTTP_502_BAD_GATEWAY

    ffdc = exc.to_ffdc_dict()
    return HTTPException(
        status_code=status_code,
        detail={
            "error_code": code_str,
            "message": exc.action,
            "ffdc": ffdc,
        },
    )


__all__ = [
    # 工厂
    "create_app",
    "build_default_state",
    # 路由模型
    "ChangeRequest",
    "ChangeResponse",
    "AuditTailEntry",
    "AuditTailResponse",
    "ReportResponse",
    "EngineRefreshResponse",
    "ConfirmRequest",
    "ConfirmResponse",
    "WebhookConfigChangeRequest",
    "WebhookConfigChangeResponse",
    "ErrorResponse",
    # 鉴权
    "bearer_token_dependency",
    # 工具
    "_to_http_exception",
]


# ---- 模块级便捷入口(uvicorn 启动用) ----------------------------------------


# 单例 app —— uvicorn 启动命令直接挂载;测试用 `create_app()` 注入依赖。
app = create_app()


if __name__ == "__main__":  # pragma: no cover - CLI 启动入口
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8000)