"""可观测性模块 —— Prometheus 指标 + 健康/就绪探针。

## 出口

- `metrics` —— 指标门面(`inc_*` / `set_*` / `render_prometheus`)
- `MetricsRegistry` —— 注册中心(默认单例 + 可重置)
- `Counter` / `Gauge` —— 线程安全原语

## 端点接入

由 `api/app.py` 暴露 `GET /healthz` / `GET /readyz` / `GET /metrics`;
健康/就绪/指标探针在 k8s 部署里是部署到位的硬条件(plan.md 「关键风险与缓解」)
—— 信息科运维拉起后,监控系统必须能读到这四条线 + 健康/就绪状态。
"""

from his_config_governance.observability.metrics import (
    DEFAULT_METRICS,
    Counter,
    Gauge,
    MetricsRegistry,
    get_default_registry,
    inc_audit_entries,
    inc_events_deduplicated,
    inc_pipeline_runs,
    render_prometheus,
    reset_default_registry,
    set_in_flight_changes,
)

__all__ = [
    "DEFAULT_METRICS",
    "Counter",
    "Gauge",
    "MetricsRegistry",
    "get_default_registry",
    "inc_audit_entries",
    "inc_events_deduplicated",
    "inc_pipeline_runs",
    "render_prometheus",
    "reset_default_registry",
    "set_in_flight_changes",
]
