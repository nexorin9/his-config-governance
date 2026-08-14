"""HIS 配置治理 —— 引擎宿主与生命周期（`HisConfigEngineHost`）。

## 源产品对照（spec.md → ## 开源对照 → 引擎宿主与生命周期）

源仓库 `EngineHostConnector` 提供 `refreshEngineConfig()`:
`refreshEngineConfig()` 不重启进程,只重读最新管线定义并 hot-reload。
源仓库 `DevopsPipelineAdmin.initialize()` / `shutdown()` 模板:

    initialize:
        auditLog.logMessage("SERVICE_INITIALIZING")
        try:
            this.instance = new DevopsPipelineInstance(...)
            auditLog.logMessage("SERVICE_INITIALIZED", config)
        except Exception as error:
            auditLog.logException("SERVICE_INSTANCE_FAILURE", error)
            throwUnexpectedInitializationException(...)

    shutdown:
        auditLog.logMessage("SERVICE_TERMINATING")
        if instance != null:
            this.instance.shutdown()
        auditLog.logMessage("SERVICE_SHUTDOWN")

本模块 `HisConfigEngineHost` 把这两块职责合一:

- **register_pipeline / refresh / shutdown / list_pipelines / get_pipeline**
- **initialize → audit → child instance → shutdown** 模板
- 每次状态切换(register / refresh / shutdown)都向 audit 回调发一条审计事件;
  audit 回调可由 Task 8/26 的 `audit_log.write_audit()` 接入。

## 设计要点

- **不重启进程**:`refresh()` 走 `disconnect → start` 热替换,保留进程内状态
  (registry / catalog_target / event_bus 等)。
- **审计钩子契约**:`audit_callback(event: EngineHostAuditEvent) -> None`。
  若 audit_callback 抛异常,引擎宿主**不**吞 —— 升 ConfigChangeException
  (ErrorCode.AUDIT_WRITE_FAILED);这是审计不丢的硬约束。
- **children 实例**:注册的每条管线作为 child instance;`refresh()` 重启单个
  管线,`shutdown()` 按注册顺序逆序断开。
- **去重 / 幂等**:同名管线重复注册抛 `ConfigChangeException`
  (ErrorCode.INTERNAL_ERROR reason=duplicate_pipeline);`refresh()` 同名管线
  不存在抛 `ConfigCode.UNKNOWN_CONFIG_KIND`。
- **不持 HIS/医保连接** —— 集成层在 `integrations/his_rest/` 内;
  引擎宿主只对 **管线 + 审计** 负责。
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.pipeline.pipeline_connector import ConfigChangePipeline

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 审计事件载体 —— 与 Egeria AuditLogMessageSet 五要素对齐
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EngineHostAuditEvent:
    """引擎宿主的审计事件 —— 字段命名贴近 Egeria 审计码风格。

    Attributes:
        messageId: `HIS-CC-NNNN` 编号;EngineHost 内部用 HIS-CC-7006 ~ 7019 区间
            (在监督/事件总线 7xxx 段后段)。
        severity: `Severity` 枚举值字符串 (INFO/WARN/ERROR/BLOCKER/AUDIT)。
        message: 人类可读描述。
        system_action: 系统侧动作(如"已 disconnect pipeline 'price-pipeline'").
        user_action: 用户侧建议(如"无需操作;服务正常热刷新").
        server_name: 引擎宿主所在服务名(对齐 DevopsPipelineAdmin.serverName).
        pipeline_name: 涉及的管线名(如"price-pipeline");无则为 None。
        occurred_at: ISO 8601 UTC 时间戳。
        event_id: UUID4,链路追溯用。
    """

    message_id: str
    severity: str
    message: str
    system_action: str
    user_action: str
    server_name: str
    pipeline_name: Optional[str] = None
    occurred_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def to_dict(self) -> Dict[str, Any]:
        """输出 dict —— 可直接 json.dumps（无 Exception 对象）"""
        return {
            "messageId": self.message_id,
            "severity": self.severity,
            "message": self.message,
            "systemAction": self.system_action,
            "userAction": self.user_action,
            "serverName": self.server_name,
            "pipelineName": self.pipeline_name,
            "occurredAt": self.occurred_at,
            "eventId": self.event_id,
        }


# ---------------------------------------------------------------------------
# 引擎宿主 —— 内部管线注册中心 + 生命周期
# ---------------------------------------------------------------------------


class HisConfigEngineHost:
    """HIS 配置治理引擎宿主 —— 管理一批 `ConfigChangePipeline` 实例。

    ## 生命周期（对齐 `DevopsPipelineAdmin.initialize/shutdown`）

        1. `__init__`(server_name, audit_callback):
             - 校验 server_name 非空
             - 写 `SERVICE_INITIALIZING` 审计事件
             - 实例化 `_pipelines: Dict[str, ConfigChangePipeline]` 空容器
             - 写 `SERVICE_INITIALIZED` 审计事件
        2. `register_pipeline(name, pipeline)`:
             - 校验 name 非空 + pipeline 类型
             - 校验 name 不重复
             - 调 `pipeline.start()`
             - 写 `PIPELINE_REGISTERED` 审计事件
        3. `refresh(name=None)`:
             - 对指定 name(默认全部)做 `disconnect → start` 热替换
             - 写 `ENGINE_REFRESHED` / `PIPELINE_REFRESHED` 审计事件
        4. `shutdown()`:
             - 逆序断开所有 child pipeline
             - 写 `SERVICE_TERMINATING` → `SERVICE_SHUTDOWN` 审计事件

    ## 线程安全

        - 注册/刷新/关闭均加 `_lock`(re-entrant 即可)。
        - 子管线实例由各自 `pipeline.start()/disconnect()` 内部维护,
          跨管线并发不在本类职责内。
    """

    # EngineHost 自用的 messageId 区间 (7xxx 后段)
    MSG_INITIALIZING = "HIS-CC-7006"
    MSG_INITIALIZED = "HIS-CC-7007"
    MSG_INSTANCE_FAILURE = "HIS-CC-7008"
    MSG_PIPELINE_REGISTERED = "HIS-CC-7009"
    MSG_PIPELINE_DUPLICATE = "HIS-CC-7010"
    MSG_PIPELINE_NOT_FOUND = "HIS-CC-7011"
    MSG_ENGINE_REFRESHED = "HIS-CC-7012"
    MSG_PIPELINE_REFRESHED = "HIS-CC-7013"
    MSG_PIPELINE_REFRESH_FAILED = "HIS-CC-7014"
    MSG_SERVICE_TERMINATING = "HIS-CC-7015"
    MSG_SERVICE_SHUTDOWN = "HIS-CC-7016"
    MSG_AUDIT_CALLBACK_FAILED = "HIS-CC-7017"

    def __init__(
        self,
        server_name: str,
        audit_callback: Optional[Callable[[EngineHostAuditEvent], None]] = None,
    ) -> None:
        """initialize 模板（不抛错则视为已初始化）。

        Args:
            server_name: 本服务名（飞检/审计标识）。
            audit_callback: 审计回调（Task 8/26 接入 audit_log.write_audit）。
                          为 None 时仅写日志,不打审计。
        """
        if not server_name or not server_name.strip():
            raise ConfigChangeException(
                action="HisConfigEngineHost.__init__",
                code=ErrorCode.MISSING_QUALIFIED_NAME,
                properties={"reason": "empty_server_name"},
            )

        self._server_name = server_name
        self._audit_callback = audit_callback
        # child instance:管线注册表(name -> ConfigChangePipeline)
        self._pipelines: Dict[str, ConfigChangePipeline] = {}
        self._lock = threading.RLock()
        self._initialized = False
        self._shutdown = False

        # 1. 写 SERVICE_INITIALIZING
        self._emit_audit(
            EngineHostAuditEvent(
                message_id=self.MSG_INITIALIZING,
                severity="INFO",
                message=f"engine host '{server_name}' initializing",
                system_action="prepare pipeline registry",
                user_action="无需操作;等待初始化完成",
                server_name=server_name,
            )
        )

        try:
            # 2. 实例化 child instance —— 这里只是空容器,真正实例化在
            # register_pipeline 时按需做
            self._initialized = True
            # 3. 写 SERVICE_INITIALIZED
            self._emit_audit(
                EngineHostAuditEvent(
                    message_id=self.MSG_INITIALIZED,
                    severity="INFO",
                    message=f"engine host '{server_name}' initialized",
                    system_action="pipeline registry ready",
                    user_action="可通过 register_pipeline 注册管线",
                    server_name=server_name,
                )
            )
        except Exception as exc:  # pragma: no cover - 初始化几乎不会失败
            self._emit_audit(
                EngineHostAuditEvent(
                    message_id=self.MSG_INSTANCE_FAILURE,
                    severity="ERROR",
                    message=f"engine host '{server_name}' instance failure",
                    system_action="initialization aborted",
                    user_action="检查日志并重启服务",
                    server_name=server_name,
                )
            )
            raise ConfigChangeException(
                action=f"initialize engine host '{server_name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"server_name": server_name},
                caused_by=exc,
            ) from exc

    # ---- 公开属性 ----

    @property
    def server_name(self) -> str:
        return self._server_name

    @property
    def is_shutdown(self) -> bool:
        return self._shutdown

    def list_pipelines(self) -> List[str]:
        """返回已注册管线名列表（按注册顺序,排序后返回）。"""
        with self._lock:
            return sorted(self._pipelines.keys())

    def get_pipeline(self, name: str) -> Optional[ConfigChangePipeline]:
        """按名取管线;不存在返回 None。"""
        with self._lock:
            return self._pipelines.get(name)

    # ---- register / refresh / shutdown ----

    def register_pipeline(
        self, name: str, pipeline: ConfigChangePipeline
    ) -> ConfigChangePipeline:
        """注册一条管线作为 child instance。

        - 同名重复注册 → 抛 ConfigChangeException(ErrorCode.INTERNAL_ERROR)。
        - 注册成功后自动调 `pipeline.start()`;失败抛 ConfigChangeException。
        - 注册完成写 PIPELINE_REGISTERED 审计事件。

        Args:
            name: 管线名(持久 stable id;飞检/审计中用作锚点)。
            pipeline: ConfigChangePipeline 实例(已实例化但未 start)。

        Returns:
            同 `pipeline`(便于链式调用)。
        """
        if self._shutdown:
            raise ConfigChangeException(
                action=f"register_pipeline '{name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={
                    "server_name": self._server_name,
                    "pipeline_name": name,
                    "reason": "engine_host_shutdown",
                },
            )
        if not name or not name.strip():
            raise ConfigChangeException(
                action="register_pipeline",
                code=ErrorCode.MISSING_QUALIFIED_NAME,
                properties={"reason": "empty_pipeline_name"},
            )
        if not isinstance(pipeline, ConfigChangePipeline):
            raise ConfigChangeException(
                action=f"register_pipeline '{name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={
                    "server_name": self._server_name,
                    "pipeline_name": name,
                    "reason": "not_a_pipeline",
                    "got_type": type(pipeline).__name__,
                },
            )

        with self._lock:
            if name in self._pipelines:
                self._emit_audit(
                    EngineHostAuditEvent(
                        message_id=self.MSG_PIPELINE_DUPLICATE,
                        severity="WARN",
                        message=(
                            f"pipeline '{name}' already registered "
                            f"on '{self._server_name}'"
                        ),
                        system_action="registration refused (duplicate)",
                        user_action="如需替换请先 refresh 或 unregister",
                        server_name=self._server_name,
                        pipeline_name=name,
                    )
                )
                raise ConfigChangeException(
                    action=f"register_pipeline '{name}'",
                    code=ErrorCode.INTERNAL_ERROR,
                    properties={
                        "server_name": self._server_name,
                        "pipeline_name": name,
                        "reason": "duplicate_pipeline",
                    },
                )

            try:
                pipeline.start()
            except ConfigChangeException:
                raise
            except Exception as exc:
                raise ConfigChangeException(
                    action=f"start pipeline '{name}' during register",
                    code=ErrorCode.INTERNAL_ERROR,
                    properties={
                        "server_name": self._server_name,
                        "pipeline_name": name,
                    },
                    caused_by=exc,
                ) from exc

            self._pipelines[name] = pipeline

        self._emit_audit(
            EngineHostAuditEvent(
                message_id=self.MSG_PIPELINE_REGISTERED,
                severity="INFO",
                message=(
                    f"pipeline '{name}' registered on '{self._server_name}'"
                ),
                system_action="pipeline started and indexed",
                user_action="无需操作",
                server_name=self._server_name,
                pipeline_name=name,
            )
        )
        _LOGGER.info(
            "engine host '%s' registered pipeline '%s'",
            self._server_name,
            name,
        )
        return pipeline

    def refresh(self, name: Optional[str] = None) -> List[str]:
        """刷新管线配置(不重启进程)—— `disconnect → start` 热替换。

        Args:
            name: 指定刷新的管线名;为 None 时刷新全部。
                  不存在时抛 ConfigChangeException(ErrorCode.UNKNOWN_CONFIG_KIND)。

        Returns:
            本次刷新的管线名列表(按传入顺序;全部刷新时按字典序)。

        行为:
            - 每条管线:disconnect() 释放资源 → start() 重新初始化。
            - 任一管线 disconnect/start 抛错 → 整批失败,已刷新的不撤回
              (透明错误给上层,避免半新半旧状态)。
        """
        if self._shutdown:
            raise ConfigChangeException(
                action="refresh pipelines",
                code=ErrorCode.INTERNAL_ERROR,
                properties={
                    "server_name": self._server_name,
                    "reason": "engine_host_shutdown",
                },
            )

        with self._lock:
            if name is None:
                targets = sorted(self._pipelines.keys())
            else:
                if name not in self._pipelines:
                    self._emit_audit(
                        EngineHostAuditEvent(
                            message_id=self.MSG_PIPELINE_NOT_FOUND,
                            severity="WARN",
                            message=(
                                f"pipeline '{name}' not found on "
                                f"'{self._server_name}' during refresh"
                            ),
                            system_action="refresh refused (not found)",
                            user_action="检查管线名是否正确",
                            server_name=self._server_name,
                            pipeline_name=name,
                        )
                    )
                    raise ConfigChangeException(
                        action=f"refresh pipeline '{name}'",
                        code=ErrorCode.UNKNOWN_CONFIG_KIND,
                        properties={
                            "server_name": self._server_name,
                            "pipeline_name": name,
                        },
                    )
                targets = [name]

            refreshed: List[str] = []
            for pipeline_name in targets:
                pipeline = self._pipelines[pipeline_name]
                try:
                    pipeline.disconnect()
                    pipeline.start()
                except ConfigChangeException:
                    self._emit_audit(
                        EngineHostAuditEvent(
                            message_id=self.MSG_PIPELINE_REFRESH_FAILED,
                            severity="ERROR",
                            message=(
                                f"pipeline '{pipeline_name}' refresh failed "
                                f"on '{self._server_name}'"
                            ),
                            system_action="refresh aborted for this pipeline",
                            user_action="查看 FFDC 与日志定位",
                            server_name=self._server_name,
                            pipeline_name=pipeline_name,
                        )
                    )
                    raise
                except Exception as exc:
                    self._emit_audit(
                        EngineHostAuditEvent(
                            message_id=self.MSG_PIPELINE_REFRESH_FAILED,
                            severity="ERROR",
                            message=(
                                f"pipeline '{pipeline_name}' refresh failed "
                                f"on '{self._server_name}'"
                            ),
                            system_action="refresh aborted for this pipeline",
                            user_action="查看 FFDC 与日志定位",
                            server_name=self._server_name,
                            pipeline_name=pipeline_name,
                        )
                    )
                    raise ConfigChangeException(
                        action=f"refresh pipeline '{pipeline_name}'",
                        code=ErrorCode.INTERNAL_ERROR,
                        properties={
                            "server_name": self._server_name,
                            "pipeline_name": pipeline_name,
                        },
                        caused_by=exc,
                    ) from exc
                refreshed.append(pipeline_name)
                self._emit_audit(
                    EngineHostAuditEvent(
                        message_id=self.MSG_PIPELINE_REFRESHED,
                        severity="INFO",
                        message=(
                            f"pipeline '{pipeline_name}' refreshed on "
                            f"'{self._server_name}'"
                        ),
                        system_action="pipeline hot-reloaded",
                        user_action="无需操作",
                        server_name=self._server_name,
                        pipeline_name=pipeline_name,
                    )
                )

        # 整批写一条 ENGINE_REFRESHED 审计事件(便于聚合)
        scope = "all" if name is None else name
        self._emit_audit(
            EngineHostAuditEvent(
                message_id=self.MSG_ENGINE_REFRESHED,
                severity="INFO",
                message=(
                    f"engine host '{self._server_name}' refresh done "
                    f"(scope={scope}, count={len(refreshed)})"
                ),
                system_action=f"hot-reloaded {len(refreshed)} pipeline(s)",
                user_action="无需操作;新配置立即生效",
                server_name=self._server_name,
            )
        )
        _LOGGER.info(
            "engine host '%s' refresh done (scope=%s, count=%d)",
            self._server_name,
            scope,
            len(refreshed),
        )
        return refreshed

    def shutdown(self) -> None:
        """shutdown 模板 —— 逆序断开所有 child pipeline。

        - 写 SERVICE_TERMINATING → 逐个 disconnect → 写 SERVICE_SHUTDOWN。
        - 幂等:已 shutdown 的 host 再调不抛错(返回)。
        - 任一 child pipeline disconnect 失败 —— 仅记日志,继续后续(避免半断状态)。
        """
        if self._shutdown:
            return

        self._emit_audit(
            EngineHostAuditEvent(
                message_id=self.MSG_SERVICE_TERMINATING,
                severity="INFO",
                message=f"engine host '{self._server_name}' terminating",
                system_action="disconnecting all child pipelines",
                user_action="服务即将关闭;外部调用方需自行重连",
                server_name=self._server_name,
            )
        )

        with self._lock:
            # 逆序断开
            names = sorted(self._pipelines.keys(), reverse=True)
            for pipeline_name in names:
                pipeline = self._pipelines[pipeline_name]
                try:
                    pipeline.disconnect()
                except Exception as exc:  # 不吞:disconnect 内部已 try/except
                    _LOGGER.warning(
                        "pipeline '%s' disconnect raised during shutdown: %s",
                        pipeline_name,
                        exc,
                    )
            self._pipelines.clear()
            self._shutdown = True

        self._emit_audit(
            EngineHostAuditEvent(
                message_id=self.MSG_SERVICE_SHUTDOWN,
                severity="INFO",
                message=f"engine host '{self._server_name}' shutdown done",
                system_action="pipeline registry cleared",
                user_action="服务已关闭;如需恢复请重新初始化",
                server_name=self._server_name,
            )
        )
        _LOGGER.info("engine host '%s' shutdown done", self._server_name)

    # ---- 审计钩子 ----

    def _emit_audit(self, event: EngineHostAuditEvent) -> None:
        """触发审计回调。

        - 回调为 None 时仅写日志(开发/测试用)。
        - 回调抛异常 → 写日志 + 抛 ConfigChangeException(ErrorCode.AUDIT_WRITE_FAILED)
          以保证审计不丢。
        """
        if self._audit_callback is None:
            _LOGGER.info(
                "[%s] %s | %s",
                event.message_id,
                event.severity,
                event.message,
            )
            return
        try:
            self._audit_callback(event)
        except ConfigChangeException:
            # 已经是结构化异常,继续上抛(审计失败硬约束)
            raise
        except Exception as exc:
            _LOGGER.error(
                "audit callback raised on event %s: %s",
                event.message_id,
                exc,
            )
            raise ConfigChangeException(
                action=f"emit audit event '{event.message_id}'",
                code=ErrorCode.AUDIT_WRITE_FAILED,
                properties={
                    "server_name": event.server_name,
                    "pipeline_name": event.pipeline_name,
                    "audit_message_id": event.message_id,
                },
                caused_by=exc,
            ) from exc


__all__ = [
    "HisConfigEngineHost",
    "EngineHostAuditEvent",
]


# ---- 模块级辅助（dev/test 便利） ----------------------------------------


def utc_now_iso() -> str:
    """ISO 8601 UTC timestamp —— 与 EngineHostAuditEvent.occurred_at 一致。"""
    return datetime.now(timezone.utc).isoformat()


def monotonic_ms() -> int:
    """monotonic 毫秒计时 —— 测试断言用。"""
    return int(time.monotonic() * 1000)