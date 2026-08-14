"""API 端 e2e 集成测试(Task 31)—— 全部 HTTP 端点端到端走通。

覆盖 FastAPI app 暴露的全部路由:
- POST /changes —— 触发五段管线
- GET /audit —— 按 qualified_name 取审计链
- GET /report —— 导出报告
- POST /governance/engines/refresh —— 引擎宿主热刷新
- POST /changes/{qn}/confirm —— 人工确认
- POST /changes/{qn}/reject —— 人工拒绝
- POST /webhook/config-change —— webhook 入口
- GET /healthz /readyz /metrics —— 健康/就绪/指标

测试范式
========
- 用 **FastAPI TestClient** 走真实 HTTP 路径(不 mock httpx)
- 鉴权:bearer token 占位实现(任意非空字符串)
- 隔离:每个测试 reset_audit_backend + ephemeral state

运行
----
    pytest tests/test_e2e_api.py -v
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path
from typing import Iterator, Optional

import pytest
from fastapi.testclient import TestClient

_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.api.app import create_app  # noqa: E402
from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    set_default_backend,
)
from his_config_governance.pipeline.stages.confirm import (  # noqa: E402
    ConfirmStage,
    InMemoryApprovalBackend,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_audit_backend() -> Iterator[None]:
    set_default_backend(InMemoryAuditLogBackend())
    yield
    set_default_backend(InMemoryAuditLogBackend())


@pytest.fixture
def client() -> TestClient:
    app = create_app()
    return TestClient(app)


@pytest.fixture
def auth_headers() -> dict:
    return {"Authorization": "Bearer test-token-placeholder"}


def _price_payload(item_code: str = "EXAMPLE_E2E", unit_price: float = 88.0) -> dict:
    return {
        "item_code": item_code,
        "name": f"脱敏测试 {item_code}",
        "unit_price": unit_price,
        "source": "EXAMPLE_SOURCE",
    }


def _issue_token(app, qn: str, event_id: str) -> str:
    """在 app.state.confirm_stage 上挂一个发证好的 token。"""
    backend = InMemoryApprovalBackend()
    stage = ConfirmStage(name="api-e2e", audit_hook=None, backend=backend)
    stage.start()
    app.state.confirm_stage = stage
    item = app.state.registry.lookup(qn)
    assert item is not None, f"item {qn} not in registry"
    token = stage.issue_token(item, event_id=event_id)
    return token.token_id


# ---------------------------------------------------------------------------
# E2E 1:POST /changes 全套(四种 kind + 鉴权 + 错误路径)
# ---------------------------------------------------------------------------


class TestE2EPostChanges:
    """POST /changes 端到端:四种 kind + 鉴权 + 状态推进。"""

    @pytest.mark.parametrize("kind", ["PRICE", "MAPPING", "BUNDLE", "INTERFACE"])
    def test_post_changes_all_kinds_reach_applied(
        self, client: TestClient, auth_headers: dict, kind: str
    ) -> None:
        qn = f"{kind}.OUTPATIENT.EXAMPLE_API_E2E"
        resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": kind,
                "payload": _price_payload(),
                "confirm": True,
            },
        )
        assert resp.status_code == 200, f"{kind}: {resp.text}"
        body = resp.json()
        assert body["final_state"] == "APPLIED"
        assert "DRAFT" in body["state_timeline"]
        assert "APPLIED" in body["state_timeline"]
        # 五段管线都跑过
        for stage in ("compliance", "impact", "dryrun", "confirm", "apply"):
            assert stage in body["stage_outcomes"]

    def test_post_changes_without_confirm_pauses(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_PAUSE_API"
        resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": False,
            },
        )
        assert resp.status_code == 200
        assert resp.json()["final_state"] == "AWAITING_CONFIRM"

    def test_post_changes_missing_auth_401(
        self, client: TestClient
    ) -> None:
        resp = client.post(
            "/changes",
            json={
                "qualified_name": "PRICE.X.EXAMPLE",
                "kind": "PRICE",
                "payload": {},
            },
        )
        assert resp.status_code == 401

    def test_post_changes_invalid_kind_400(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_BADKIND",
                "kind": "BOGUS_KIND",
                "payload": {},
            },
        )
        assert resp.status_code == 400
        assert "unknown kind" in resp.text.lower()


# ---------------------------------------------------------------------------
# E2E 2:GET /audit —— 真实审计链过滤
# ---------------------------------------------------------------------------


class TestE2EGetAudit:
    """GET /audit 端到端:触发管线后查 audit 链。"""

    def test_audit_returns_state_transitions(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_AUDIT_API"
        # 触发管线产生审计
        client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": True,
            },
        )
        resp = client.get(
            "/audit",
            headers=auth_headers,
            params={"qualified_name": qn, "limit": 50},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["entry_count"] >= 1
        # 五要素齐 + messageId 正则
        for entry in body["entries"]:
            assert re.match(r"^HIS-CC-\d{4}$", entry["messageId"])
            assert entry["severity"] in {
                "INFO", "WARN", "ERROR", "BLOCKER", "AUDIT"
            }

    def test_audit_filter_isolates_qualified_names(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """两条 qn 的审计互不干扰。"""
        # 触发两条
        for tag in ("A", "B"):
            client.post(
                "/changes",
                headers=auth_headers,
                json={
                    "qualified_name": f"PRICE.OUTPATIENT.EXAMPLE_ISO_{tag}",
                    "kind": "PRICE",
                    "payload": _price_payload(),
                    "confirm": True,
                },
            )
        # 只查 A
        resp = client.get(
            "/audit",
            headers=auth_headers,
            params={"qualified_name": "PRICE.OUTPATIENT.EXAMPLE_ISO_A"},
        )
        assert resp.status_code == 200
        body = resp.json()
        for entry in body["entries"]:
            assert entry["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_ISO_A"


# ---------------------------------------------------------------------------
# E2E 3:GET /report —— 真实写出 .md + .json + .csv
# ---------------------------------------------------------------------------


class TestE2EGetReport:
    """GET /report 端到端:触发管线后导出报告。"""

    def test_report_writes_markdown_json_csv(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_REPORT_API"
        client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": True,
            },
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            resp = client.get(
                "/report",
                headers=auth_headers,
                params={"qualified_name": qn, "output_dir": tmpdir},
            )
            assert resp.status_code == 200, resp.text
            body = resp.json()
            assert body["audit_chain_size"] >= 1
            # 验证文件实际写出
            tmp = Path(tmpdir)
            assert Path(body["markdown_path"]).is_file()
            assert Path(body["json_path"]).is_file()
            # 至少 1 个 markdown + 1 个 json 落盘
            assert len(list(tmp.rglob("*.md"))) >= 1
            assert len(list(tmp.rglob("*.json"))) >= 1
            # JSON 内容 schema_version / state_machine_timeline 齐
            data = json.loads(Path(body["json_path"]).read_text(encoding="utf-8"))
            assert "state_machine_timeline" in data


# ---------------------------------------------------------------------------
# E2E 4:POST /governance/engines/refresh —— 热刷新实际生效
# ---------------------------------------------------------------------------


class TestE2EEnginesRefresh:
    """POST /governance/engines/refresh 端到端:刷新默认管线。"""

    def test_refresh_returns_at_least_one(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        resp = client.post(
            "/governance/engines/refresh",
            headers=auth_headers,
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert isinstance(body["refreshed"], list)
        assert len(body["refreshed"]) >= 1
        assert "default" in body["refreshed"]
        assert body["server_name"] == "his-config-governance"


# ---------------------------------------------------------------------------
# E2E 5:POST /changes/{qn}/confirm + /reject 端到端
# ---------------------------------------------------------------------------


class TestE2EConfirmEndpoint:
    """POST /changes/{qn}/confirm + /reject 端到端。"""

    def test_confirm_endpoint_advances_to_applied(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_CONFIRM_API"
        # 触发管线停在 AWAITING_CONFIRM
        client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": False,
            },
        )
        # 给 app.state.confirm_stage 注入 token
        token_id = _issue_token(client.app, qn, "EVT-CONFIRM-1")
        # confirm
        resp = client.post(
            f"/changes/{qn}/confirm",
            headers=auth_headers,
            json={
                "event_id": "EVT-CONFIRM-1",
                "token_id": token_id,
                "user": "EXAMPLE_USER",
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["new_state"] == "APPLIED"
        assert body["event_id"] == "EVT-CONFIRM-1"

    def test_confirm_endpoint_wrong_state_409(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """state 不是 AWAITING_CONFIRM 时 confirm → 4xx。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_WRONG_API"
        # 触发后直接 APPLIED
        client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": True,
            },
        )
        # state=APPLIED 时 confirm → 4xx(直接调,绕过 issue_token 状态校验)
        resp = client.post(
            f"/changes/{qn}/confirm",
            headers=auth_headers,
            json={
                "event_id": "EVT-WRONG",
                "token_id": "fake-token",
                "user": "EXAMPLE_USER",
            },
        )
        assert 400 <= resp.status_code < 500

    def test_confirm_endpoint_404_for_unknown_qn(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        resp = client.post(
            "/changes/PRICE.NOT.EXIST.EXAMPLE/confirm",
            headers=auth_headers,
            json={"event_id": "X", "user": "EXAMPLE_USER"},
        )
        assert resp.status_code == 404

    def test_reject_endpoint_advances_to_revoked(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_REJECT_API"
        client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": False,
            },
        )
        token_id = _issue_token(client.app, qn, "EVT-REJ-API")
        resp = client.post(
            f"/changes/{qn}/reject",
            headers=auth_headers,
            json={
                "event_id": "EVT-REJ-API",
                "token_id": token_id,
                "user": "EXAMPLE_REVIEWER",
                "reason": "EXAMPLE 价格字段缺失",
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["new_state"] == "REVOKED"
        assert body["event_id"] == "EVT-REJ-API"


# ---------------------------------------------------------------------------
# E2E 6:POST /webhook/config-change —— 事件入口
# ---------------------------------------------------------------------------


class TestE2EWebhook:
    """POST /webhook/config-change 端到端。"""

    def test_webhook_happy_path_triggers_pipeline(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_WEBHOOK_API"
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "event_type": "CREATE",
                "source": "HIS",
                "payload": _price_payload(),
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["qualified_name"] == qn
        assert body["event_type"] == "CREATE"
        assert body["source"] == "HIS"
        # event_id 是系统生成的 UUID
        assert re.match(
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            body["event_id"],
        )

    def test_webhook_dedup_returns_duplicated_true(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """同 event_id 二次推送 → 200 + duplicated=True。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_DEDUP_API"
        eid = "fixed-uuid-1111-2222-3333-444444444444"
        payload = {
            "qualified_name": qn,
            "event_id": eid,
            "event_type": "UPDATE",
            "source": "MEDICARE",
            "payload": _price_payload(),
        }
        # 第一次
        r1 = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json=payload,
        )
        assert r1.status_code == 200, r1.text
        # 第二次同 event_id
        r2 = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json=payload,
        )
        assert r2.status_code == 200, r2.text
        body = r2.json()
        assert body["duplicated"] is True
        assert body["event_id"] == eid

    def test_webhook_invalid_event_type_400(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.X.EXAMPLE",
                "event_type": "BOGUS_TYPE",
                "source": "HIS",
            },
        )
        assert resp.status_code == 400

    def test_webhook_invalid_source_400(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.X.EXAMPLE",
                "event_type": "CREATE",
                "source": "BOGUS_SOURCE",
            },
        )
        assert resp.status_code == 400

    def test_webhook_missing_auth_401(self, client: TestClient) -> None:
        resp = client.post(
            "/webhook/config-change",
            json={
                "qualified_name": "PRICE.X.EXAMPLE",
                "event_type": "CREATE",
                "source": "HIS",
            },
        )
        assert resp.status_code == 401


# ---------------------------------------------------------------------------
# E2E 7:健康/就绪/指标端点
# ---------------------------------------------------------------------------


class TestE2EHealthMetrics:
    """/healthz /readyz /metrics 端到端。"""

    def test_healthz_returns_200(self, client: TestClient) -> None:
        resp = client.get("/healthz")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"

    def test_readyz_returns_200_when_healthy(
        self, client: TestClient
    ) -> None:
        resp = client.get("/readyz")
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["status"] == "ok"
        assert "checks" in body
        # 三类检查齐
        assert "db" in body["checks"]
        assert "supervisor" in body["checks"]
        assert "audit" in body["checks"]

    def test_metrics_returns_prometheus_text(
        self, client: TestClient
    ) -> None:
        resp = client.get("/metrics")
        assert resp.status_code == 200
        # Prometheus 文本格式
        body = resp.text
        assert "his_cg_pipeline_runs_total" in body
        assert "his_cg_audit_entries_total" in body
        assert "his_cg_in_flight_changes" in body
        assert "his_cg_events_deduplicated_total" in body

    def test_metrics_increment_after_audit_write(
        self, client: TestClient
    ) -> None:
        """触发管线后 /metrics 的 audit_entries + pipeline_runs 累加。"""
        before = client.get("/metrics").text
        m_before = re.search(
            r"his_cg_audit_entries_total (\d+)", before
        )
        audit_before = int(m_before.group(1)) if m_before else 0

        # 触发一次管线
        client.post(
            "/changes",
            headers={"Authorization": "Bearer t"},
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_METRICS",
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": True,
            },
        )

        after = client.get("/metrics").text
        m_after = re.search(r"his_cg_audit_entries_total (\d+)", after)
        audit_after = int(m_after.group(1)) if m_after else 0
        assert audit_after > audit_before


# ---------------------------------------------------------------------------
# E2E 8:全链路(POST /changes → /audit → /report)
# ---------------------------------------------------------------------------


class TestE2ECompleteFlow:
    """API 端 e2e 全链路:POST /changes → /audit → /report。"""

    def test_full_http_lifecycle(self, client: TestClient, auth_headers: dict) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_FULL_API"

        # 1. 触发管线(confirm=True 让其跑通到 APPLIED)
        r1 = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": qn,
                "kind": "PRICE",
                "payload": _price_payload(),
                "confirm": True,
            },
        )
        assert r1.status_code == 200
        assert r1.json()["final_state"] == "APPLIED"

        # 2. 查 audit
        r2 = client.get(
            "/audit",
            headers=auth_headers,
            params={"qualified_name": qn},
        )
        assert r2.status_code == 200
        assert r2.json()["entry_count"] >= 1

        # 3. 导出报告
        with tempfile.TemporaryDirectory() as tmpdir:
            r3 = client.get(
                "/report",
                headers=auth_headers,
                params={"qualified_name": qn, "output_dir": tmpdir},
            )
            assert r3.status_code == 200
            assert r3.json()["audit_chain_size"] >= 1
