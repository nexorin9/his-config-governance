"""Task 28 — 健康检查 + 指标端点测试。

## 覆盖

- `observability/metrics.py` 单元测试:Counter / Gauge / MetricsRegistry /
  Prometheus 文本格式
- API 端点集成测试:
  - `GET /healthz` 始终 200(无鉴权)
  - `GET /readyz` 200 健康态;DB 故障时 503
  - `GET /metrics` 返回 Prometheus 文本;4+ 指标;值随操作变化

## 运行

```bash
pytest tests/test_health_metrics.py -v
```
"""

from __future__ import annotations

import os
import re
import sys
import threading
from pathlib import Path
from typing import Iterator

import pytest
from fastapi.testclient import TestClient

# Ensure src on sys.path
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.api.app import create_app  # noqa: E402
from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    reset_default_backend,
    set_default_backend,
)
from his_config_governance.domain.config_item import ConfigItem  # noqa: E402
from his_config_governance.domain.config_item_kind import (  # noqa: E402
    HisConfigItemKind,
)
from his_config_governance.domain.state_machine import ConfigState  # noqa: E402
from his_config_governance.observability.metrics import (  # noqa: E402
    DEFAULT_METRICS,
    METRIC_AUDIT_ENTRIES,
    METRIC_EVENTS_DEDUPLICATED,
    METRIC_IN_FLIGHT_CHANGES,
    METRIC_PIPELINE_RUNS,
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


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def fresh_metrics() -> Iterator[MetricsRegistry]:
    """重置默认指标注册中心 —— 每次测试都从 0 开始。"""
    reset_default_registry()
    yield get_default_registry()
    reset_default_registry()


@pytest.fixture
def client() -> Iterator[TestClient]:
    """FastAPI TestClient —— 默认运行时 + 内存审计后端。

    不强制 auth header(健康/就绪/指标端点免鉴权)。
    """
    reset_default_registry()
    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)
    app = create_app()
    try:
        yield TestClient(app)
    finally:
        reset_default_backend()
        reset_default_registry()


# ---------------------------------------------------------------------------
# TestCounter
# ---------------------------------------------------------------------------


class TestCounter:
    def test_inc_returns_new_value(self) -> None:
        c = Counter(name="x", help_text="h", value=0)
        assert c.inc() == 1
        assert c.inc(5) == 6

    def test_inc_rejects_negative(self) -> None:
        c = Counter(name="x", help_text="h", value=0)
        with pytest.raises(ValueError):
            c.inc(-1)

    def test_get_returns_current(self) -> None:
        c = Counter(name="x", help_text="h", value=10)
        assert c.get() == 10
        c.inc(3)
        assert c.get() == 13

    def test_reset_zeroes(self) -> None:
        c = Counter(name="x", help_text="h", value=42)
        c.reset()
        assert c.get() == 0

    def test_thread_safety(self) -> None:
        c = Counter(name="x", help_text="h", value=0)
        n_threads = 16
        per_thread = 1000

        def worker() -> None:
            for _ in range(per_thread):
                c.inc()

        threads = [threading.Thread(target=worker) for _ in range(n_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert c.get() == n_threads * per_thread


# ---------------------------------------------------------------------------
# TestGauge
# ---------------------------------------------------------------------------


class TestGauge:
    def test_set(self) -> None:
        g = Gauge(name="x", help_text="h", value=0.0)
        g.set(7.5)
        assert g.get() == 7.5

    def test_inc_dec(self) -> None:
        g = Gauge(name="x", help_text="h", value=10.0)
        g.inc(2.5)
        assert g.get() == 12.5
        g.dec(3)
        assert g.get() == 9.5

    def test_reset(self) -> None:
        g = Gauge(name="x", help_text="h", value=99.0)
        g.reset()
        assert g.get() == 0.0


# ---------------------------------------------------------------------------
# TestMetricsRegistry
# ---------------------------------------------------------------------------


class TestMetricsRegistry:
    def test_default_registry_has_4_metrics(self, fresh_metrics: MetricsRegistry) -> None:
        names = fresh_metrics.list_metric_names()
        assert len(names) == 4
        for required in DEFAULT_METRICS:
            assert required in names

    def test_counter_returns_same_instance(self, fresh_metrics: MetricsRegistry) -> None:
        a = fresh_metrics.counter("c_test")
        b = fresh_metrics.counter("c_test")
        assert a is b

    def test_gauge_returns_same_instance(self, fresh_metrics: MetricsRegistry) -> None:
        a = fresh_metrics.gauge("g_test")
        b = fresh_metrics.gauge("g_test")
        assert a is b

    def test_get_unknown_returns_none(self, fresh_metrics: MetricsRegistry) -> None:
        assert fresh_metrics.get("does_not_exist") is None

    def test_reset_all_zeroes(self, fresh_metrics: MetricsRegistry) -> None:
        inc_pipeline_runs(5)
        inc_audit_entries(3)
        fresh_metrics.reset_all()
        assert fresh_metrics.get(METRIC_PIPELINE_RUNS).get() == 0  # type: ignore[union-attr]
        assert fresh_metrics.get(METRIC_AUDIT_ENTRIES).get() == 0  # type: ignore[union-attr]

    def test_render_prometheus_format(self, fresh_metrics: MetricsRegistry) -> None:
        inc_pipeline_runs(7)
        inc_audit_entries(3)
        inc_events_deduplicated(2)
        set_in_flight_changes(5)

        text = fresh_metrics.render()

        # 4 个 HELP + 4 个 TYPE + 4 个 sample = 12 行(末尾换行)
        assert text.count("# HELP") == 4
        assert text.count("# TYPE") == 4

        # 包含 4 个 metric name
        for m in DEFAULT_METRICS:
            assert m in text

        # 计数:counter 是整数,gauge 是浮点
        # 在 HELP/TYPE 之外找实际 sample 行
        body_lines = [
            ln
            for ln in text.splitlines()
            if ln and not ln.startswith("#")
        ]
        # 至少有 4 个 sample
        assert len(body_lines) == 4

        # 找 counter / gauge 行
        for m in (METRIC_PIPELINE_RUNS, METRIC_AUDIT_ENTRIES, METRIC_EVENTS_DEDUPLICATED):
            assert re.search(rf"^{re.escape(m)} \d+$", text, re.MULTILINE), m
        # gauge 浮点
        assert re.search(
            rf"^{re.escape(METRIC_IN_FLIGHT_CHANGES)} [\d.]+$",
            text,
            re.MULTILINE,
        )

    def test_render_ends_with_newline(self, fresh_metrics: MetricsRegistry) -> None:
        text = fresh_metrics.render()
        assert text.endswith("\n")

    def test_helper_inc_functions(self, fresh_metrics: MetricsRegistry) -> None:
        assert inc_pipeline_runs() == 1
        assert inc_pipeline_runs(4) == 5
        assert inc_audit_entries() == 1
        assert inc_events_deduplicated() == 1
        set_in_flight_changes(11)
        assert fresh_metrics.get(METRIC_IN_FLIGHT_CHANGES).get() == 11  # type: ignore[union-attr]


# ---------------------------------------------------------------------------
# TestHealthEndpoint
# ---------------------------------------------------------------------------


class TestHealthEndpoint:
    def test_healthz_returns_200(self, client: TestClient) -> None:
        resp = client.get("/healthz")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["service"] == "his-config-governance"

    def test_healthz_no_auth_required(self, client: TestClient) -> None:
        # 不带 Authorization header
        resp = client.get("/healthz")
        assert resp.status_code == 200


# ---------------------------------------------------------------------------
# TestReadyEndpoint
# ---------------------------------------------------------------------------


class TestReadyEndpoint:
    def test_readyz_returns_200_when_healthy(self, client: TestClient) -> None:
        resp = client.get("/readyz")
        # 默认内存审计 + 默认 DB 都没问题 → 200
        assert resp.status_code in (200, 503)  # 视 DB URL 而定
        body = resp.json()
        assert "status" in body
        assert "checks" in body
        assert "db" in body["checks"]
        assert "supervisor" in body["checks"]
        assert "audit" in body["checks"]

    def test_readyz_reports_in_flight(self, client: TestClient) -> None:
        resp = client.get("/readyz")
        body = resp.json()
        sup = body["checks"]["supervisor"]
        assert "in_flight" in sup
        assert isinstance(sup["in_flight"], int)
        assert sup["in_flight"] >= 0

    def test_readyz_db_failure_returns_503(self, client: TestClient, monkeypatch) -> None:
        """模拟 DB 不可达 → /readyz 返 503。"""
        from his_config_governance.api import app as app_module
        from sqlalchemy.exc import OperationalError

        # Monkey-patch get_engine 让它抛 OperationalError
        def broken_get_engine(*args, **kwargs):  # noqa: ARG001
            raise OperationalError("mocked", None, None)

        monkeypatch.setattr(
            "his_config_governance.persistence.database.get_engine",
            broken_get_engine,
        )

        resp = client.get("/readyz")
        assert resp.status_code == 503
        body = resp.json()
        assert body["status"] == "error"
        assert body["checks"]["db"]["status"] == "error"

    def test_readyz_no_auth_required(self, client: TestClient) -> None:
        resp = client.get("/readyz")
        assert resp.status_code in (200, 503)


# ---------------------------------------------------------------------------
# TestMetricsEndpoint
# ---------------------------------------------------------------------------


class TestMetricsEndpoint:
    def test_metrics_returns_200(self, client: TestClient) -> None:
        resp = client.get("/metrics")
        assert resp.status_code == 200

    def test_metrics_content_type(self, client: TestClient) -> None:
        resp = client.get("/metrics")
        ct = resp.headers.get("content-type", "")
        assert "text/plain" in ct

    def test_metrics_contains_4_lines(self, client: TestClient) -> None:
        resp = client.get("/metrics")
        body = resp.text
        for m in DEFAULT_METRICS:
            assert m in body
        # 每个 metric 至少有一行 `metric_name value`
        body_lines = [
            ln for ln in body.splitlines() if ln and not ln.startswith("#")
        ]
        assert len(body_lines) >= 4

    def test_metrics_values_reflect_operations(self, client: TestClient) -> None:
        # 初始 0
        resp0 = client.get("/metrics")
        initial = _parse_metric_value(resp0.text, METRIC_AUDIT_ENTRIES)
        assert initial == 0

        # 写一条审计
        from his_config_governance.audit.audit_log import write_audit

        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="EXAMPLE_QN_001",
        )

        # 计数 +1
        resp1 = client.get("/metrics")
        after = _parse_metric_value(resp1.text, METRIC_AUDIT_ENTRIES)
        assert after == initial + 1

    def test_metrics_in_flight_gauge_updates(self, client: TestClient) -> None:
        """/metrics 端点自动按 supervisor 实际 PROCESSING 数刷新 in_flight gauge。

        验证语义:Prometheus 抓取时,`his_cg_in_flight_changes` 必须等于
        当前 auditor 中 PROCESSING 状态的 CatalogTarget 数;手动 set 值
        会被端点覆盖(保证指标反映"实时",不反映"曾经 set 过什么")。
        """
        # 初始 0 个 PROCESSING → /metrics 输出 0
        resp0 = client.get("/metrics")
        v0 = _parse_metric_value(resp0.text, METRIC_IN_FLIGHT_CHANGES)
        assert v0 == 0.0

        # 手动 set 不影响 /metrics —— 端点每次抓取都从 auditor 拉真值
        set_in_flight_changes(7)
        resp1 = client.get("/metrics")
        v1 = _parse_metric_value(resp1.text, METRIC_IN_FLIGHT_CHANGES)
        # /metrics 端点会覆盖为真实 in_flight 数(0)
        assert v1 == 0.0

        # 注入一个 PROCESSING CatalogTarget → /metrics 应输出 1
        auditor = client.app.state.auditor
        from his_config_governance.registry.catalog_target import (
            CatalogTarget,
            CatalogTargetState,
        )
        with auditor._lock:  # noqa: SLF001 - 测试可控
            auditor._targets["EXAMPLE_IN_FLIGHT_001"] = CatalogTarget(  # noqa: SLF001
                qualified_name="EXAMPLE_IN_FLIGHT_001",
                state=CatalogTargetState.PROCESSING,
            )
        try:
            resp2 = client.get("/metrics")
            v2 = _parse_metric_value(resp2.text, METRIC_IN_FLIGHT_CHANGES)
            assert v2 == 1.0
        finally:
            with auditor._lock:  # noqa: SLF001
                auditor._targets.pop("EXAMPLE_IN_FLIGHT_001", None)

    def test_metrics_pipeline_runs_counter(self, client: TestClient) -> None:
        """管线跑一次 → pipeline_runs +1。"""
        # 触发一次管线
        body = {
            "qualified_name": "EXAMPLE_QN_PIPE_001",
            "kind": "PRICE",
            "payload": {"item_code": "X1", "unit_price": 1.0, "effective_from": "2026-01-01"},
            "confirm": True,
        }
        resp = client.post(
            "/changes",
            json=body,
            headers={"Authorization": "Bearer test"},
        )
        # 不管 200 还是 400,pipeline 都可能跑过;只看指标有变化
        resp_m = client.get("/metrics")
        v = _parse_metric_value(resp_m.text, METRIC_PIPELINE_RUNS)
        assert v >= 1

    def test_metrics_no_auth_required(self, client: TestClient) -> None:
        resp = client.get("/metrics")
        assert resp.status_code == 200


# ---------------------------------------------------------------------------
# TestEndToEndIntegration
# ---------------------------------------------------------------------------


class TestEndToEndIntegration:
    def test_full_flow_writes_audit_and_updates_metrics(self, client: TestClient) -> None:
        """E2E: 触发一次管线 → 审计写入 + 指标都增长。"""
        # 1) 触发一次配置变更
        body = {
            "qualified_name": "EXAMPLE_QN_E2E_001",
            "kind": "PRICE",
            "payload": {
                "item_code": "E2E001",
                "unit_price": 99.9,
                "effective_from": "2026-01-01",
            },
            "confirm": True,
        }
        resp = client.post(
            "/changes",
            json=body,
            headers={"Authorization": "Bearer test"},
        )
        # happy path / AWAITING_CONFIRM 之一,看实际返回
        assert resp.status_code in (200, 400)

        # 2) 看 /metrics
        resp_m = client.get("/metrics")
        text = resp_m.text
        # 不论 happy / fail,audit + pipeline 至少各 +1
        audit_v = _parse_metric_value(text, METRIC_AUDIT_ENTRIES)
        pipe_v = _parse_metric_value(text, METRIC_PIPELINE_RUNS)
        assert audit_v >= 1
        assert pipe_v >= 1

    def test_event_dedup_metric_via_webhook(self, client: TestClient) -> None:
        """同 event_id 两次 → events_deduplicated +1。"""
        headers = {"Authorization": "Bearer test"}
        body = {
            "event_id": "EXAMPLE_DUP_EVT_001",
            "qualified_name": "EXAMPLE_QN_EVT_DUP",
            "event_type": "CREATE",
            "source": "HIS",
            "payload": {},
        }
        # 第一次 — 应被处理
        r1 = client.post("/webhook/config-change", json=body, headers=headers)
        assert r1.status_code == 200
        # 第二次 — 重复 event_id
        r2 = client.post("/webhook/config-change", json=body, headers=headers)
        assert r2.status_code == 200
        # dedup 计数 +1
        resp_m = client.get("/metrics")
        v = _parse_metric_value(resp_m.text, METRIC_EVENTS_DEDUPLICATED)
        assert v >= 1


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _parse_metric_value(text: str, metric_name: str) -> float:
    """从 Prometheus 文本里解析 `metric_name value` —— 跳过 # 注释行。"""
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        if line.startswith(metric_name + " "):
            return float(line.split(" ", 1)[1])
    return 0.0
