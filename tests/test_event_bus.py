"""Task 22 — 事件总线 + 事件触发去重 + webhook 入口测试。

## 覆盖范围

1. **`EventBus` in-process publish/subscribe**
   - 订阅者接收事件
   - 同 event_id 多次 publish → 第二次抛 EVENT_BUS_DUPLICATE
   - 订阅者失败隔离
   - source 白名单校验

2. **`POST /webhook/config-change` webhook 入口**
   - Bearer token 占位鉴权(401)
   - event_type 不合法 → 400
   - source 不合法 → 400
   - 正常推送 → 200 + 触发订阅者(监督器 → 管线)
   - 同 event_id 重复 → 200 + duplicated=True
   - 缺 event_id → 系统自动生成 UUID4

3. **FFDC source 字段非空**
   - EVENT_RECEIVED 审计(HIS-CC-7104)写盘,properties 包含 source

4. **EventBus + ConfigChangeAuditor 集成**
   - 监督器自动订阅事件总线
   - handle_event 去重 + 触发管线

5. **`(qualified_name, event_id)` 双层去重**
   - enqueue_pipeline 内部去重
   - handle_event event_id 去重
   - 同 qn 不同 event_id 不互斥

测试运行:
    pytest tests/test_event_bus.py -v
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from pathlib import Path
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

# 确保 src 在 sys.path
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.api.app import create_app  # noqa: E402
from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    get_audit_chain,
    reset_default_backend,
    set_default_backend,
    tail_audit,
    write_audit,
)
from his_config_governance.domain.config_item import ConfigItem  # noqa: E402
from his_config_governance.domain.config_item_kind import (  # noqa: E402
    HisConfigItemKind,
)
from his_config_governance.domain.errors import (  # noqa: E402
    ConfigChangeException,
    ErrorCode,
)
from his_config_governance.domain.state_machine import ConfigState  # noqa: E402
from his_config_governance.registry.item_registry import ItemRegistry  # noqa: E402
from his_config_governance.supervisor.auditor import ConfigChangeAuditor  # noqa: E402
from his_config_governance.supervisor.event_bus import (  # noqa: E402
    Event,
    EventBus,
    EventType,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_audit_backend() -> None:
    """每个测试前重置审计后端 —— 避免污染。"""
    set_default_backend(InMemoryAuditLogBackend())
    yield
    set_default_backend(InMemoryAuditLogBackend())


@pytest.fixture
def event_bus() -> EventBus:
    """独立的 EventBus 实例(无订阅者)—— 测试 in-process publish/subscribe。"""
    return EventBus()


@pytest.fixture
def subscribed_event_bus() -> tuple[EventBus, List[Event]]:
    """带一个同步订阅者的 EventBus + 收到的事件列表。"""
    bus = EventBus()
    received: List[Event] = []

    async def _collector(event: Event) -> None:
        received.append(event)

    bus.subscribe(_collector)  # type: ignore[arg-type]
    return bus, received


@pytest.fixture
def registry_with_item() -> ItemRegistry:
    """注册中心含一个 ConfigItem —— 给监督器 handle_event 用。"""
    registry = ItemRegistry()
    item = ConfigItem(
        qualified_name="PRICE.OUTPATIENT.EXAMPLE_LIPID",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={"item_code": "EXAMPLE_LIPID", "unit_price": 80.0},
    )
    registry.register(item)
    return registry


@pytest.fixture
def client() -> TestClient:
    """FastAPI TestClient —— 默认运行时。

    默认运行时 registry 是空的;webhook 触发管线时需要 qualified_name
    已注册,否则会抛 MISSING_QUALIFIED_NAME。测试里通过
    `client_with_registry` fixture 注入预注册项,或自行
    `app.state.registry.register(item)`。
    """
    app = create_app()
    return TestClient(app)


@pytest.fixture
def client_with_registry() -> tuple[TestClient, "ItemRegistry"]:
    """FastAPI TestClient + 预注册两个示例 ConfigItem(给 webhook 用)。

    Returns:
        (client, registry) —— 测试可继续 registry.register(...) 注入更多
    """
    app = create_app()
    registry: ItemRegistry = app.state.registry
    # 预注册两个示例
    for qn, kind in [
        ("PRICE.OUTPATIENT.EXAMPLE_W4", HisConfigItemKind.PRICE),
        ("PRICE.OUTPATIENT.EXAMPLE_W5", HisConfigItemKind.PRICE),
        ("PRICE.OUTPATIENT.EXAMPLE_DUP", HisConfigItemKind.PRICE),
        ("PRICE.OUTPATIENT.EXAMPLE_EVT6", HisConfigItemKind.PRICE),
        ("PRICE.OUTPATIENT.EXAMPLE_W_CREATE", HisConfigItemKind.PRICE),
        ("PRICE.OUTPATIENT.EXAMPLE_W_UPDATE", HisConfigItemKind.PRICE),
        ("PRICE.OUTPATIENT.EXAMPLE_W_REVOKE", HisConfigItemKind.PRICE),
    ]:
        registry.register(
            ConfigItem(
                qualified_name=qn,
                kind=kind,
                state=ConfigState.DRAFT,
                payload={"item_code": qn.split(".")[-1], "unit_price": 50.0},
            )
        )
    # 4 source 测试用例
    for source in ["HIS", "MEDICARE", "INTERFACE", "BUNDLE"]:
        qn = f"PRICE.OUTPATIENT.EXAMPLE_SRC_{source}"
        registry.register(
            ConfigItem(
                qualified_name=qn,
                kind=HisConfigItemKind.PRICE,
                state=ConfigState.DRAFT,
                payload={"item_code": qn, "unit_price": 60.0},
            )
        )
    return TestClient(app), registry


@pytest.fixture
def auth_headers() -> Dict[str, str]:
    """占位 bearer token。"""
    return {"Authorization": "Bearer test-token-placeholder"}


# ---------------------------------------------------------------------------
# EventBus 单元测试
# ---------------------------------------------------------------------------


class TestEventDataclass:
    """Event 数据模型 —— 字段 + 便捷构造 + 序列化。"""

    def test_event_field_defaults(self) -> None:
        """Event 默认值:event_id / occurred_at 自动生成,payload 空 dict。"""
        event = Event(
            event_id="abc-123",
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_X",
            event_type=EventType.CREATE,
        )
        assert event.event_id == "abc-123"
        assert event.qualified_name == "PRICE.OUTPATIENT.EXAMPLE_X"
        assert event.event_type == EventType.CREATE
        assert event.payload == {}
        assert event.source == "HIS"  # 默认 HIS
        assert event.occurred_at  # 非空

    def test_event_create_auto_uuid(self) -> None:
        """Event.create() 不传 event_id → 自动生成 UUID4。"""
        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_Y",
            event_type=EventType.UPDATE,
            source="MEDICARE",
        )
        # UUID4 校验:36 字符 + 含连字符 + 末段首位 4
        assert len(event.event_id) == 36
        parsed = uuid.UUID(event.event_id)
        assert parsed.version == 4
        assert event.source == "MEDICARE"

    def test_event_create_preserves_event_id(self) -> None:
        """Event.create() 显式传 event_id → 保留。"""
        custom_id = "custom-evt-id-001"
        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_Z",
            event_type=EventType.REVOKE,
            event_id=custom_id,
        )
        assert event.event_id == custom_id

    def test_event_to_dict_roundtrip(self) -> None:
        """Event.to_dict() 字段齐 + 字符串序列化。"""
        event = Event(
            event_id="e1",
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_T",
            event_type=EventType.CREATE,
            source="HIS",
            payload={"item_code": "EXAMPLE_T"},
        )
        d = event.to_dict()
        assert d["event_id"] == "e1"
        assert d["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_T"
        assert d["event_type"] == "CREATE"
        assert d["source"] == "HIS"
        assert d["payload"] == {"item_code": "EXAMPLE_T"}
        assert d["occurred_at"]


class TestEventBusPublishSubscribe:
    """EventBus in-process publish/subscribe。"""

    def test_subscriber_receives_event(
        self, subscribed_event_bus: tuple[EventBus, List[Event]]
    ) -> None:
        """订阅者收到事件(通过 dispatch_sync 同步路径)。"""
        bus, received = subscribed_event_bus
        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_S1",
            event_type=EventType.CREATE,
            source="HIS",
        )
        triggered = bus.dispatch_sync(event)
        assert triggered == 1
        assert len(received) == 1
        assert received[0].event_id == event.event_id

    def test_multiple_subscribers_all_receive(
        self, event_bus: EventBus
    ) -> None:
        """多个订阅者均收到事件。"""
        received_a: List[Event] = []
        received_b: List[Event] = []

        async def _collect_a(event: Event) -> None:
            received_a.append(event)

        async def _collect_b(event: Event) -> None:
            received_b.append(event)

        event_bus.subscribe(_collect_a)  # type: ignore[arg-type]
        event_bus.subscribe(_collect_b)  # type: ignore[arg-type]

        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_S2",
            event_type=EventType.UPDATE,
        )
        triggered = event_bus.dispatch_sync(event)
        assert triggered == 2
        assert len(received_a) == 1
        assert len(received_b) == 1

    def test_subscriber_failure_isolated(self, event_bus: EventBus) -> None:
        """一个订阅者抛异常不影响其他订阅者。"""
        received_good: List[Event] = []

        async def _bad(event: Event) -> None:
            raise RuntimeError("boom")

        async def _good(event: Event) -> None:
            received_good.append(event)

        event_bus.subscribe(_bad)  # type: ignore[arg-type]
        event_bus.subscribe(_good)  # type: ignore[arg-type]

        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_S3",
            event_type=EventType.CREATE,
        )
        # dispatch_sync 不抛(订阅者失败隔离);triggered 计成功的订阅者数
        triggered = event_bus.dispatch_sync(event)
        # _bad 是 async 函数 + 当前 sync 上下文 → 走 iscoroutine 分支
        # _good 是 sync 函数(无 await) → 也走 iscoroutine 分支但因为没 await
        # 实际触发逻辑:triggered += 1 当 cb 返回值非 coroutine 或 coroutine 跑成功
        # 此处仅断言 _good 收到事件即可
        assert len(received_good) == 1
        assert triggered >= 1

    def test_unsubscribe_removes_subscriber(self, event_bus: EventBus) -> None:
        """unsubscribe 后订阅者不再收到事件。"""
        received: List[Event] = []

        async def _collect(event: Event) -> None:
            received.append(event)

        sub_id = event_bus.subscribe(_collect)  # type: ignore[arg-type]
        assert event_bus.subscriber_count == 1

        removed = event_bus.unsubscribe(sub_id)
        assert removed is True
        assert event_bus.subscriber_count == 0

        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_S4",
            event_type=EventType.CREATE,
        )
        triggered = event_bus.dispatch_sync(event)
        assert triggered == 0
        assert received == []


class TestEventBusDedup:
    """EventBus (qualified_name, event_id) 去重 + event_id 单层去重。"""

    def test_duplicate_event_id_raises(
        self, subscribed_event_bus: tuple[EventBus, List[Event]]
    ) -> None:
        """同 event_id 多次 publish → 第二次抛 EVENT_BUS_DUPLICATE。"""
        bus, received = subscribed_event_bus
        event_id = "dup-evt-001"
        event1 = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_D1",
            event_type=EventType.CREATE,
            event_id=event_id,
        )
        event2 = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_D1",
            event_type=EventType.UPDATE,
            event_id=event_id,
        )
        bus.dispatch_sync(event1)
        # 第二次同 event_id → EVENT_BUS_DUPLICATE
        with pytest.raises(ConfigChangeException) as exc_info:
            bus.dispatch_sync(event2)
        assert exc_info.value.message_id == "HIS-CC-7003"
        # 订阅者仅收到一次
        assert len(received) == 1

    def test_different_event_ids_both_dispatched(
        self, subscribed_event_bus: tuple[EventBus, List[Event]]
    ) -> None:
        """不同 event_id → 两次 dispatch 都成功。"""
        bus, received = subscribed_event_bus
        event1 = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_D2",
            event_type=EventType.CREATE,
        )
        event2 = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_D2",
            event_type=EventType.UPDATE,
        )
        bus.dispatch_sync(event1)
        bus.dispatch_sync(event2)
        assert len(received) == 2
        assert received[0].event_id != received[1].event_id

    def test_async_publish_duplicate(
        self, subscribed_event_bus: tuple[EventBus, List[Event]]
    ) -> None:
        """publish() 异步路径同 event_id 也去重。"""
        bus, _ = subscribed_event_bus
        event_id = "async-dup-001"

        async def _run() -> None:
            e1 = Event.create(
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_D3",
                event_type=EventType.CREATE,
                event_id=event_id,
            )
            await bus.publish(e1)
            e2 = Event.create(
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_D3",
                event_type=EventType.UPDATE,
                event_id=event_id,
            )
            with pytest.raises(ConfigChangeException) as exc_info:
                await bus.publish(e2)
            assert exc_info.value.message_id == "HIS-CC-7003"

        asyncio.run(_run())


class TestEventBusSourceValidation:
    """EventBus source 字段校验 —— 不在白名单 → EVENT_BUS_PAYLOAD_INVALID。"""

    def test_invalid_source_raises(
        self, event_bus: EventBus
    ) -> None:
        """source 不在白名单 → 抛 ConfigChangeException(EVENT_BUS_PAYLOAD_INVALID)。"""
        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_SRC1",
            event_type=EventType.CREATE,
            source="INVALID_SOURCE",
        )
        with pytest.raises(ConfigChangeException) as exc_info:
            event_bus.dispatch_sync(event)
        assert exc_info.value.message_id == "HIS-CC-7004"
        # FFDC properties 包含 source 字段
        ffdc = exc_info.value.to_ffdc_dict()
        assert ffdc["relatedProperties"]["source"] == "INVALID_SOURCE"

    def test_empty_source_raises(
        self, event_bus: EventBus
    ) -> None:
        """source 空字符串 → 同样抛 EVENT_BUS_PAYLOAD_INVALID。"""
        event = Event(
            event_id="e1",
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_SRC2",
            event_type=EventType.CREATE,
            source="",
        )
        with pytest.raises(ConfigChangeException) as exc_info:
            event_bus.dispatch_sync(event)
        assert exc_info.value.message_id == "HIS-CC-7004"

    def test_all_valid_sources_accepted(
        self, event_bus: EventBus
    ) -> None:
        """四个合法 source 都被接受。"""
        for src in ["HIS", "MEDICARE", "INTERFACE", "BUNDLE"]:
            event = Event.create(
                qualified_name=f"PRICE.OUTPATIENT.EXAMPLE_{src}",
                event_type=EventType.CREATE,
                source=src,
            )
            # 不抛
            event_bus.dispatch_sync(event)
        assert event_bus.seen_count == 4


# ---------------------------------------------------------------------------
# ConfigChangeAuditor 与 EventBus 集成
# ---------------------------------------------------------------------------


class TestAuditorSubscribesToEventBus:
    """ConfigChangeAuditor 自动订阅 EventBus + 事件触发管线。"""

    def test_auditor_auto_subscribe(
        self, registry_with_item: ItemRegistry
    ) -> None:
        """构造监督器时自动订阅自己的 EventBus。"""
        from his_config_governance.pipeline.pipeline_connector import (
            SequentialConfigChangePipeline,
        )

        pipeline = SequentialConfigChangePipeline(name="test-pipeline-1")
        auditor = ConfigChangeAuditor(
            registry=registry_with_item, pipeline=pipeline
        )
        # 自动订阅 + subscriber_count == 1
        assert auditor.event_bus.subscriber_count == 1
        auditor.shutdown()

    def test_auditor_handle_event_triggers_pipeline(
        self, registry_with_item: ItemRegistry
    ) -> None:
        """监督器收到 CREATE 事件 → 触发管线 + 最终状态。"""
        from his_config_governance.pipeline.pipeline_connector import (
            SequentialConfigChangePipeline,
        )

        pipeline = SequentialConfigChangePipeline(name="test-pipeline-2")
        auditor = ConfigChangeAuditor(
            registry=registry_with_item, pipeline=pipeline
        )

        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_LIPID",
            event_type=EventType.CREATE,
            source="MEDICARE",
        )
        result = auditor.handle_event(event)
        # 无 confirm_callback → 停在 AWAITING_CONFIRM
        assert result.item.state.value == "AWAITING_CONFIRM"
        auditor.shutdown()

    def test_auditor_handle_revoke_event(
        self, registry_with_item: ItemRegistry
    ) -> None:
        """REVOKE 事件 → 走 revoke 路径,state_timeline 末位 REVOKED + target DONE。"""
        from his_config_governance.pipeline.pipeline_connector import (
            SequentialConfigChangePipeline,
        )
        from his_config_governance.registry.catalog_target import (
            CatalogTargetState,
        )

        pipeline = SequentialConfigChangePipeline(name="test-pipeline-3")
        auditor = ConfigChangeAuditor(
            registry=registry_with_item, pipeline=pipeline
        )

        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_LIPID",
            event_type=EventType.REVOKE,
            source="HIS",
        )
        result = auditor.handle_event(event)
        # REVOKE 不改 ConfigItem.state;timeline 末位 REVOKED 是标记
        assert result.state_timeline[-1] == "REVOKED"
        # stage_outcomes 含 source 字段(FFDC 写盘)
        assert result.stage_outcomes["revoke"]["source"] == "HIS"
        # CatalogTarget 标 DONE
        tgt = auditor.get_target("PRICE.OUTPATIENT.EXAMPLE_LIPID")
        assert tgt is not None
        assert tgt.state == CatalogTargetState.DONE
        auditor.shutdown()

    def test_auditor_handle_event_dedup(
        self, registry_with_item: ItemRegistry
    ) -> None:
        """同 event_id 多次 handle_event → 第二次 EVENT_BUS_DUPLICATE。"""
        from his_config_governance.pipeline.pipeline_connector import (
            SequentialConfigChangePipeline,
        )

        pipeline = SequentialConfigChangePipeline(name="test-pipeline-4")
        auditor = ConfigChangeAuditor(
            registry=registry_with_item, pipeline=pipeline
        )

        event_id = "dup-handle-001"
        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_LIPID",
            event_type=EventType.CREATE,
            event_id=event_id,
        )
        auditor.handle_event(event)
        # 第二次同 event_id → 抛 EVENT_BUS_DUPLICATE
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.handle_event(event)
        assert exc_info.value.message_id == "HIS-CC-7003"
        auditor.shutdown()

    def test_auditor_inproc_publish_triggers_pipeline(
        self, registry_with_item: ItemRegistry
    ) -> None:
        """in-process publish → 监督器 _on_event 收到 → 触发管线。"""
        from his_config_governance.pipeline.pipeline_connector import (
            SequentialConfigChangePipeline,
        )

        pipeline = SequentialConfigChangePipeline(name="test-pipeline-5")
        auditor = ConfigChangeAuditor(
            registry=registry_with_item, pipeline=pipeline
        )

        event = Event.create(
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_LIPID",
            event_type=EventType.UPDATE,
            source="INTERFACE",
        )
        # 走 publish 异步路径
        asyncio.run(auditor.event_bus.publish(event))

        # 监督器订阅者接收后触发管线 + 写 EVENT_RECEIVED 审计
        chain = get_audit_chain("PRICE.OUTPATIENT.EXAMPLE_LIPID")
        # EVENT_RECEIVED + state_transition 等
        msg_ids = [e.messageId for e in chain]
        assert "HIS-CC-7104" in msg_ids  # EVENT_RECEIVED
        auditor.shutdown()


# ---------------------------------------------------------------------------
# webhook 路由测试
# ---------------------------------------------------------------------------


class TestWebhookAuth:
    """POST /webhook/config-change 鉴权(占位 Bearer token)。"""

    def test_missing_authorization_returns_401(
        self, client: TestClient
    ) -> None:
        """无 Authorization 头 → 401。"""
        resp = client.post(
            "/webhook/config-change",
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W1",
                "event_type": "CREATE",
                "source": "HIS",
            },
        )
        assert resp.status_code == 401
        assert "missing Authorization" in resp.text

    def test_invalid_authorization_format_returns_401(
        self, client: TestClient
    ) -> None:
        """Authorization 头格式错 → 401。"""
        resp = client.post(
            "/webhook/config-change",
            headers={"Authorization": "NotBearer xyz"},
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W1",
                "event_type": "CREATE",
            },
        )
        assert resp.status_code == 401

    def test_empty_token_returns_401(self, client: TestClient) -> None:
        """Bearer 后空字符串 → 401。"""
        resp = client.post(
            "/webhook/config-change",
            headers={"Authorization": "Bearer "},
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W1",
                "event_type": "CREATE",
            },
        )
        assert resp.status_code == 401


class TestWebhookValidation:
    """POST /webhook/config-change 入参校验。"""

    def test_invalid_event_type_returns_400(
        self, client: TestClient, auth_headers: Dict[str, str]
    ) -> None:
        """event_type 不在枚举 → 400。"""
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W2",
                "event_type": "INVALID_TYPE",
                "source": "HIS",
            },
        )
        assert resp.status_code == 400
        assert "invalid event_type" in resp.text

    def test_invalid_source_returns_400(
        self, client: TestClient, auth_headers: Dict[str, str]
    ) -> None:
        """source 不在白名单 → 400。"""
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W3",
                "event_type": "CREATE",
                "source": "INVALID_SOURCE",
            },
        )
        assert resp.status_code == 400
        assert "invalid source" in resp.text

    def test_empty_qualified_name_returns_422(
        self, client: TestClient, auth_headers: Dict[str, str]
    ) -> None:
        """qualified_name 空字符串 → Pydantic 422。"""
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": "",
                "event_type": "CREATE",
            },
        )
        # Pydantic min_length=1 校验失败 → 422
        assert resp.status_code == 422


class TestWebhookHappyPath:
    """POST /webhook/config-change 正常路径。"""

    def test_create_event_dispatched(
        self, client_with_registry: tuple[TestClient, ItemRegistry],
        auth_headers: Dict[str, str],
    ) -> None:
        """CREATE 事件 → 200 + 触发订阅者(监督器)+ EVENT_RECEIVED 审计。"""
        client, _registry = client_with_registry
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "event_id": "webhook-evt-001",
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W4",
                "event_type": "CREATE",
                "source": "MEDICARE",
                "payload": {"item_code": "EXAMPLE_W4", "unit_price": 99.0},
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["event_id"] == "webhook-evt-001"
        assert body["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_W4"
        assert body["event_type"] == "CREATE"
        assert body["source"] == "MEDICARE"
        assert body["duplicated"] is False
        # 监督器订阅者被触发
        assert body["triggered_subscribers"] >= 1

        # EVENT_RECEIVED 审计入链 —— FFDC 含 source 字段
        chain = get_audit_chain("PRICE.OUTPATIENT.EXAMPLE_W4")
        evt_received = [
            e for e in chain if e.messageId == "HIS-CC-7104"
        ]
        assert len(evt_received) == 1
        # source 字段非空(FFDC 写盘要求)
        assert evt_received[0].properties["source"] == "MEDICARE"
        assert evt_received[0].properties["event_type"] == "CREATE"

    def test_event_id_auto_generated_when_omitted(
        self, client_with_registry: tuple[TestClient, ItemRegistry],
        auth_headers: Dict[str, str],
    ) -> None:
        """缺 event_id → 系统自动生成 UUID4。"""
        client, _ = client_with_registry
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_W5",
                "event_type": "UPDATE",
                "source": "INTERFACE",
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        # 自动生成的 event_id 是 UUID4 格式
        parsed = uuid.UUID(body["event_id"])
        assert parsed.version == 4

    def test_all_three_event_types_accepted(
        self, client_with_registry: tuple[TestClient, ItemRegistry],
        auth_headers: Dict[str, str],
    ) -> None:
        """CREATE / UPDATE / REVOKE 三种类型都被接受。"""
        client, _ = client_with_registry
        for et, qn in [
            ("CREATE", "PRICE.OUTPATIENT.EXAMPLE_W_CREATE"),
            ("UPDATE", "PRICE.OUTPATIENT.EXAMPLE_W_UPDATE"),
            ("REVOKE", "PRICE.OUTPATIENT.EXAMPLE_W_REVOKE"),
        ]:
            resp = client.post(
                "/webhook/config-change",
                headers=auth_headers,
                json={
                    "event_id": f"webhook-{et}-001",
                    "qualified_name": qn,
                    "event_type": et,
                    "source": "HIS",
                },
            )
            assert resp.status_code == 200, f"{et}: {resp.text}"
            assert resp.json()["event_type"] == et


class TestWebhookDedup:
    """POST /webhook/config-change 同 event_id 去重。"""

    def test_duplicate_event_id_returns_200_with_flag(
        self, client_with_registry: tuple[TestClient, ItemRegistry],
        auth_headers: Dict[str, str],
    ) -> None:
        """同 event_id 重复 → 200 + duplicated=True。"""
        client, _ = client_with_registry
        first = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "event_id": "webhook-dup-001",
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_DUP",
                "event_type": "CREATE",
                "source": "HIS",
            },
        )
        assert first.status_code == 200
        assert first.json()["duplicated"] is False

        second = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "event_id": "webhook-dup-001",
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_DUP",
                "event_type": "UPDATE",
                "source": "MEDICARE",
            },
        )
        assert second.status_code == 200
        body = second.json()
        assert body["duplicated"] is True
        assert body["triggered_subscribers"] == 0

        # EVENT_DEDUP 审计入链(HIS-CC-7105)
        chain = get_audit_chain("PRICE.OUTPATIENT.EXAMPLE_DUP")
        evt_dedup = [e for e in chain if e.messageId == "HIS-CC-7105"]
        assert len(evt_dedup) == 1


class TestWebhookFFDCSources:
    """FFDC source 字段非空 —— EVENT_RECEIVED 审计。"""

    def test_event_received_audit_contains_source(
        self, client_with_registry: tuple[TestClient, ItemRegistry],
        auth_headers: Dict[str, str],
    ) -> None:
        """每条 webhook 推送 → EVENT_RECEIVED 审计 + properties.source 非空。"""
        client, _ = client_with_registry
        for source in ["HIS", "MEDICARE", "INTERFACE", "BUNDLE"]:
            qn = f"PRICE.OUTPATIENT.EXAMPLE_SRC_{source}"
            resp = client.post(
                "/webhook/config-change",
                headers=auth_headers,
                json={
                    "event_id": f"webhook-src-{source}-001",
                    "qualified_name": qn,
                    "event_type": "CREATE",
                    "source": source,
                },
            )
            assert resp.status_code == 200, f"{source}: {resp.text}"

            chain = get_audit_chain(qn)
            evt_received = [
                e for e in chain if e.messageId == "HIS-CC-7104"
            ]
            assert len(evt_received) == 1, f"{source}: chain={chain}"
            assert evt_received[0].properties["source"] == source

    def test_webhook_audit_properties_include_event_id_and_type(
        self, client_with_registry: tuple[TestClient, ItemRegistry],
        auth_headers: Dict[str, str],
    ) -> None:
        """EVENT_RECEIVED 审计 properties 包含 event_id / event_type / occurred_at。"""
        client, _ = client_with_registry
        resp = client.post(
            "/webhook/config-change",
            headers=auth_headers,
            json={
                "event_id": "webhook-evt-006",
                "qualified_name": "PRICE.OUTPATIENT.EXAMPLE_EVT6",
                "event_type": "REVOKE",
                "source": "BUNDLE",
            },
        )
        assert resp.status_code == 200
        chain = get_audit_chain("PRICE.OUTPATIENT.EXAMPLE_EVT6")
        evt = next(e for e in chain if e.messageId == "HIS-CC-7104")
        props = evt.properties
        assert props["event_id"] == "webhook-evt-006"
        assert props["event_type"] == "REVOKE"
        assert props["source"] == "BUNDLE"
        assert props["occurred_at"]  # ISO 8601 非空


# ---------------------------------------------------------------------------
# ErrorCode 编号空间验证
# ---------------------------------------------------------------------------


class TestEventBusErrorCodes:
    """EventBus 抛错编号空间 —— 7xxx 段。"""

    def test_event_bus_duplicate_error_code(self) -> None:
        """EVENT_BUS_DUPLICATE = HIS-CC-7003。"""
        assert ErrorCode.EVENT_BUS_DUPLICATE.message_id == "HIS-CC-7003"

    def test_event_bus_payload_invalid_error_code(self) -> None:
        """EVENT_BUS_PAYLOAD_INVALID = HIS-CC-7004。"""
        assert (
            ErrorCode.EVENT_BUS_PAYLOAD_INVALID.message_id == "HIS-CC-7004"
        )