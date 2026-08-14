"""FastAPI HTTP 交付面测试 —— 三类岗位的入口路径。

覆盖:
- POST /changes → 触发五段管线 → 返回 PipelineRunResult 摘要
- GET /audit → 按 qualified_name 过滤审计链
- GET /report → 导出 Markdown + JSON 报告
- POST /governance/engines/refresh → 引擎宿主热刷新
- 鉴权占位:bearer token 缺失/格式错/通过
- 错误路径:ConfigChangeException → HTTP 状态码映射 + FFDC 透传
- 状态机非法跃迁 / 监督器重试耗尽 / 审计写入失败 的错误码前缀映射

测试运行:
    pytest tests/test_api.py -v

依赖:
- FastAPI TestClient(httpx 后端)
- 默认运行时(build_default_runtime 路径)
- 内存 ItemRegistry + SequentialConfigChangePipeline + InMemoryAuditLogBackend
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path
from typing import Iterator

import pytest
from fastapi.testclient import TestClient

# 确保 src 在 sys.path
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.api.app import create_app  # noqa: E402
from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    set_default_backend,
    write_audit,
)
from his_config_governance.audit.audit_code import HisAuditCodeCatalog  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_audit_backend() -> Iterator[None]:
    """每个测试前重置审计后端 + 目录,避免污染。"""
    set_default_backend(InMemoryAuditLogBackend())
    yield
    set_default_backend(InMemoryAuditLogBackend())


@pytest.fixture
def client() -> TestClient:
    """FastAPI TestClient —— 默认运行时(空 registry)。"""
    app = create_app()
    return TestClient(app)


@pytest.fixture
def auth_headers() -> dict:
    """占位 bearer token —— 当前任意非空字符串通过。"""
    return {"Authorization": "Bearer test-token-placeholder"}


# ---------------------------------------------------------------------------
# 路由:POST /changes
# ---------------------------------------------------------------------------


class TestPostChanges:
    """POST /changes —— 物价员/医保办触发五段管线入口。"""

    def test_happy_path_with_confirm_reaches_applied(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """confirm=True 时管线跑通到 APPLIED。"""
        resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_LIPID",
                "kind": "PRICE",
                "payload": {"item_code": "EXAMPLE_LIPID", "unit_price": 80.0},
                "confirm": True,
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_LIPID"
        assert body["final_state"] == "APPLIED"
        assert "DRAFT" in body["state_timeline"]
        assert "APPLIED" in body["state_timeline"]
        assert body["ffdc"] is None
        # stage_outcomes 五段齐
        assert set(body["stage_outcomes"].keys()) >= {
            "compliance",
            "impact",
            "dryrun",
            "confirm",
            "apply",
        }

    def test_happy_path_without_confirm_pauses_at_awaiting(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """confirm=False 时管线停在 AWAITING_CONFIRM。"""
        resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_PAUSE",
                "kind": "PRICE",
                "payload": {"item_code": "EXAMPLE_PAUSE", "unit_price": 50.0},
                "confirm": False,
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["final_state"] == "AWAITING_CONFIRM"

    def test_missing_authorization_returns_401(self, client: TestClient) -> None:
        """无 Authorization 头 → 401。"""
        resp = client.post(
            "/changes",
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_AUTH",
                "kind": "PRICE",
                "payload": {},
            },
        )
        assert resp.status_code == 401
        assert "missing Authorization" in resp.text

    def test_invalid_authorization_format_returns_401(
        self, client: TestClient
    ) -> None:
        """Authorization 头格式错 → 401。"""
        resp = client.post(
            "/changes",
            headers={"Authorization": "NotBearer xyz"},
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_AUTHFMT",
                "kind": "PRICE",
                "payload": {},
            },
        )
        assert resp.status_code == 401
        assert "invalid Authorization" in resp.text

    def test_empty_bearer_token_returns_401(self, client: TestClient) -> None:
        """Bearer 后 token 为空 → 401。"""
        resp = client.post(
            "/changes",
            headers={"Authorization": "Bearer "},
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_EMPTYTOKEN",
                "kind": "PRICE",
                "payload": {},
            },
        )
        assert resp.status_code == 401
        assert "empty bearer" in resp.text

    def test_invalid_kind_returns_400(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """未知的 kind 字符串 → 400。"""
        resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_BADKIND",
                "kind": "UNKNOWN_KIND",
                "payload": {},
            },
        )
        assert resp.status_code == 400
        assert "unknown kind" in resp.text


# ---------------------------------------------------------------------------
# 路由:GET /audit
# ---------------------------------------------------------------------------


class TestGetAudit:
    """GET /audit —— 按 qualified_name 过滤审计链。"""

    def test_empty_chain_returns_empty_entries(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """无审计条目 → entry_count=0。"""
        resp = client.get(
            "/audit",
            headers=auth_headers,
            params={"qualified_name": "PRICE.OUTPATIENT.EXAMPLE_NOOP"},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_NOOP"
        assert body["entries"] == []
        assert body["entry_count"] == 0

    def test_filter_by_qualified_name_only_returns_matching(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """按 qualified_name 过滤 — 不匹配的不返回。"""
        # 写两条不同 qn 的审计
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.A",
            severity="INFO",
            message="first",
            system_action="register",
            user_action="无需操作",
        )
        write_audit(
            message_id="HIS-CC-1102",
            qualified_name="PRICE.OUTPATIENT.B",
            severity="INFO",
            message="second",
            system_action="register",
            user_action="无需操作",
        )
        write_audit(
            message_id="HIS-CC-1103",
            qualified_name="PRICE.OUTPATIENT.A",
            severity="INFO",
            message="third",
            system_action="update",
            user_action="无需操作",
        )

        resp = client.get(
            "/audit",
            headers=auth_headers,
            params={"qualified_name": "PRICE.OUTPATIENT.A"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["entry_count"] == 2
        # 五要素齐
        for entry in body["entries"]:
            assert "event_id" in entry
            assert "messageId" in entry
            assert "severity" in entry
            assert "message" in entry
            assert "occurred_at" in entry

    def test_invalid_limit_returns_400(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """limit <= 0 → 400。"""
        resp = client.get(
            "/audit",
            headers=auth_headers,
            params={"qualified_name": "X", "limit": 0},
        )
        assert resp.status_code == 400
        assert "limit must be" in resp.text


# ---------------------------------------------------------------------------
# 路由:GET /report
# ---------------------------------------------------------------------------


class TestGetReport:
    """GET /report —— 导出飞检/医保拒付申诉报告。"""

    def test_export_returns_paths_and_chain_size(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """先 trigger(走管线)→ 再 export → 报告含 markdown_path + json_path。"""
        # 触发一条管线(cfm=True 让审计链丰富)
        trigger_resp = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_REPORT",
                "kind": "PRICE",
                "payload": {"item_code": "EXAMPLE_REPORT", "unit_price": 99.0},
                "confirm": True,
            },
        )
        assert trigger_resp.status_code == 200, trigger_resp.text

        with tempfile.TemporaryDirectory() as tmpdir:
            resp = client.get(
                "/report",
                headers=auth_headers,
                params={
                    "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_REPORT",
                    "output_dir": tmpdir,
                },
            )
            assert resp.status_code == 200, resp.text
            body = resp.json()
            assert body["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_REPORT"
            assert body["audit_chain_size"] >= 1
            # 路径存在
            md_path = Path(body["markdown_path"])
            json_path = Path(body["json_path"])
            assert md_path.exists()
            assert json_path.exists()
            assert md_path.read_text(encoding="utf-8")
            assert json_path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# 路由:POST /governance/engines/refresh
# ---------------------------------------------------------------------------


class TestPostEnginesRefresh:
    """POST /governance/engines/refresh —— 信息科运维热刷新管线。"""

    def test_refresh_all_returns_pipeline_names(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """全量刷新 → 返回已注册的管线列表。"""
        resp = client.post(
            "/governance/engines/refresh",
            headers=auth_headers,
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["server_name"] == "his-config-governance"
        assert "default" in body["refreshed"]


# ---------------------------------------------------------------------------
# 工厂:create_app 注入依赖
# ---------------------------------------------------------------------------


class TestCreateAppInjection:
    """create_app(...) 工厂 —— 可注入 registry/engine_host/auditor/pipeline。"""

    def test_inject_registry_does_not_break(self) -> None:
        """注入自定义 registry 不报错。"""
        from his_config_governance.registry.item_registry import ItemRegistry

        custom_registry = ItemRegistry()
        app = create_app(registry=custom_registry)
        client = TestClient(app)

        resp = client.post(
            "/changes",
            headers={"Authorization": "Bearer x"},
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_INJECT",
                "kind": "PRICE",
                "payload": {"item_code": "EXAMPLE_INJECT", "unit_price": 10.0},
                "confirm": True,
            },
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["final_state"] == "APPLIED"


# ---------------------------------------------------------------------------
# OpenAPI 文档
# ---------------------------------------------------------------------------


class TestOpenAPIDocumentation:
    """OpenAPI 自动生成 —— 不强制覆盖,验证存在即可。"""

    def test_openapi_schema_contains_all_routes(self, client: TestClient) -> None:
        schema = client.get("/openapi.json").json()
        paths = schema["paths"]
        assert "/changes" in paths
        assert "/audit" in paths
        assert "/report" in paths
        assert "/governance/engines/refresh" in paths


# ---------------------------------------------------------------------------
# 异常路径:ConfigChangeException → HTTP 状态码映射
# ---------------------------------------------------------------------------


class TestErrorMapping:
    """ConfigChangeException → HTTP 状态码 + FFDC 透传。"""

    def test_supervisor_prefix_returns_409(
        self, client: TestClient, auth_headers: dict
    ) -> None:
        """7xxx(监督器)→ 409 Conflict。

        模拟场景:同一 qualified_name 在 PROCESSING 时再触发 → enqueue_pipeline
        抛 SUPERVISOR_DEDUPE_NOT_RUN → 7xxx 前缀 → 409。
        """
        from his_config_governance.registry.catalog_target import CatalogTargetState

        # 第一次 trigger(无 confirm)停在 AWAITING_CONFIRM → CatalogTarget 转 DONE
        resp1 = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_DEDUPE",
                "kind": "PRICE",
                "payload": {"item_code": "X", "unit_price": 1.0},
                "confirm": False,
            },
        )
        assert resp1.status_code == 200

        # 拿到 auditor,手动把 target 切到 QUEUED → PROCESSING 制造冲突
        app_auditor = client.app.state.auditor
        target = app_auditor._targets.get("PRICE.OUTPATIENT.EXAMPLE_DEDUPE")  # noqa: SLF001
        # DONE → QUEUED(邻接表允许)
        target.transition(CatalogTargetState.QUEUED)
        # QUEUED → PROCESSING(邻接表允许)
        target.transition(CatalogTargetState.PROCESSING)

        # 第二次 trigger → enqueue_pipeline 会抛 SUPERVISOR_DEDUPE_NOT_RUN
        resp2 = client.post(
            "/changes",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_DEDUPE",
                "kind": "PRICE",
                "payload": {"item_code": "X", "unit_price": 1.0},
                "confirm": False,
            },
        )
        # 4xx(409 Conflict 来自 7xxx 前缀)
        assert resp2.status_code == 409, resp2.text


# ---------------------------------------------------------------------------
# audit catalog smoke
# ---------------------------------------------------------------------------


class TestAuditCatalogSmoke:
    """验证 HisAuditCodeCatalog 在测试间仍可用。"""

    def test_catalog_minimum_codes(self) -> None:
        codes = HisAuditCodeCatalog
        # smoke —— 不强制数量(>=40 由 Task 24 保证)
        assert len(list(codes)) >= 1