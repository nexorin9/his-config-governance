"""Task 10: 集成层契约 + 替身 + 真实接口形状 测试。

覆盖:
- 契约 JSON 字段齐(price_items / mapping_items / interface_items)
- load_contract 返回结构稳定
- 内嵌 ``validate_against_contract`` 与契约等价
- CSV 替身:返回字段名集合 == 契约字段集合 + 数值类型 + enum 范围
- SQLite 替身:roundtrip 一致 + 字段校验生效
- 真实客户端 shape 存在 + fetch_* 抛 NotImplementedError (FFDC 五字段齐)
- 离线探针不发起 HTTP 请求 + 报告配置完整性
- 替身 ≠ 最终集成(README 注脚通过 CONFIG_NOTE 标识)
"""

from __future__ import annotations

import json
import os
import re
from datetime import date
from pathlib import Path

import pytest

from his_config_governance.integrations.his_rest import (
    CSVStubBackend,
    RealClientConfig,
    RealClientNotImplementedError,
    RealHisClient,
    SQLiteStubBackend,
    StubValidationError,
    connectivity_probe,
    default_csv_stub_backend,
    default_sqlite_stub_backend,
    fetch_mapping_item,
    fetch_price_item,
    get_all_field_names,
    get_required_fields,
    list_contracts,
    load_contract,
    parse_endpoint,
    validate_against_contract,
    verify_interface,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "data" / "sample"
CONTRACTS_DIR = PROJECT_ROOT / "src" / "his_config_governance" / "integrations" / "his_rest" / "contracts"


# ---------------------------------------------------------------------------
# 1) Contract JSON 字段齐
# ---------------------------------------------------------------------------


class TestContractJsonFields:
    """契约 JSON 字段齐 — 与 stub_client._CONTRACTS 严格一致。"""

    @pytest.mark.parametrize("kind", ["PRICE", "MAPPING", "INTERFACE"])
    def test_contract_file_exists(self, kind: str) -> None:
        files = list_contracts()
        path = CONTRACTS_DIR / files[kind]
        assert path.exists(), f"missing contract file for {kind}: {path}"

    @pytest.mark.parametrize("kind", ["PRICE", "MAPPING", "INTERFACE"])
    def test_load_contract_returns_expected_top_level(self, kind: str) -> None:
        data = load_contract(kind)
        for key in ("kind", "schema_version", "fields", "qualified_name_field"):
            assert key in data, f"contract missing top-level key {key} for {kind}"

        assert data["kind"] == kind
        assert isinstance(data["fields"], list) and data["fields"], \
            f"contract fields must be non-empty list for {kind}"

        for f in data["fields"]:
            assert {"name", "type", "required"} <= set(f.keys()), \
                f"contract field missing keys for {kind}: {f}"
            assert f["type"] in ("string", "number"), \
                f"unknown field type in {kind}: {f['type']}"

    def test_required_fields_match_stub_contract(self) -> None:
        """JSON 契约里 ``required: true`` 字段名 == stub_client 内的必填清单。"""
        for kind in ("PRICE", "MAPPING", "INTERFACE"):
            data = load_contract(kind)
            json_required = {f["name"] for f in data["fields"] if f.get("required")}
            code_required = set(get_required_fields(kind))
            assert json_required == code_required, (
                f"required fields mismatch for {kind}: "
                f"json={json_required}, code={code_required}"
            )

    def test_enum_fields_well_defined(self) -> None:
        """枚举字段(PRICE.source)必须给出 enum 数组。"""
        data = load_contract("PRICE")
        source_field = next(f for f in data["fields"] if f["name"] == "source")
        assert "enum" in source_field
        assert set(source_field["enum"]) == {"HIS_INTERNAL", "HIS_EXTERNAL"}

    def test_example_payload_declared(self) -> None:
        """每个契约都给出 ``example_payload`` 便于真接入对齐。"""
        for kind in ("PRICE", "MAPPING", "INTERFACE"):
            data = load_contract(kind)
            assert "example_payload" in data, f"{kind} missing example_payload"
            # example_payload 必须包含所有必填字段
            json_required = {f["name"] for f in data["fields"] if f.get("required")}
            assert json_required <= set(data["example_payload"].keys()), (
                f"{kind} example_payload missing required fields"
            )


# ---------------------------------------------------------------------------
# 2) 内嵌 validate_against_contract 等价于契约 JSON
# ---------------------------------------------------------------------------


class TestValidateAgainstContract:

    @pytest.mark.parametrize("kind", ["PRICE", "MAPPING", "INTERFACE"])
    def test_valid_payload_passes(self, kind: str) -> None:
        data = load_contract(kind)
        validate_against_contract(kind, dict(data["example_payload"]))

    def test_missing_required_field_rejected(self) -> None:
        payload = {
            "name": "示例",
            "unit_price": 50.0,
            "effective_from": "2026-01-01",
            "source": "HIS_INTERNAL",
        }
        with pytest.raises(StubValidationError) as exc:
            validate_against_contract("PRICE", payload)
        ffdc = exc.value.to_ffdc_dict()
        assert ffdc["relatedProperties"]["missing_field"] == "item_code"

    def test_negative_unit_price_rejected(self) -> None:
        payload = {
            "item_code": "EXAMPLE_PRICE_NEG",
            "name": "示例",
            "unit_price": -10.0,
            "effective_from": "2026-01-01",
            "source": "HIS_INTERNAL",
        }
        with pytest.raises(StubValidationError) as exc:
            validate_against_contract("PRICE", payload)
        props = exc.value.to_ffdc_dict()["relatedProperties"]
        assert props["field"] == "unit_price"
        assert props["constraint"] == "minimum"

    def test_invalid_enum_rejected(self) -> None:
        payload = {
            "item_code": "EXAMPLE_PRICE_BAD_ENUM",
            "name": "示例",
            "unit_price": 10.0,
            "effective_from": "2026-01-01",
            "source": "HIS_FAKE",
        }
        with pytest.raises(StubValidationError) as exc:
            validate_against_contract("PRICE", payload)
        assert exc.value.to_ffdc_dict()["relatedProperties"]["allowed"] == [
            "HIS_INTERNAL",
            "HIS_EXTERNAL",
        ]

    def test_unknown_kind_rejected(self) -> None:
        with pytest.raises(StubValidationError):
            validate_against_contract("UNKNOWN_KIND", {"foo": "bar"})

    def test_non_mapping_payload_rejected(self) -> None:
        with pytest.raises(StubValidationError):
            validate_against_contract("PRICE", ["list", "not", "dict"])  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 3) CSV 替身 / SQLite 替身: 返回值结构与契约一致
# ---------------------------------------------------------------------------


class TestCsvStubBackend:

    def test_csv_files_exist(self) -> None:
        assert SAMPLE_DIR.exists()
        assert (SAMPLE_DIR / "price_items.csv").exists()
        assert (SAMPLE_DIR / "mapping_items.csv").exists()
        assert (SAMPLE_DIR / "interface_items.json").exists()

    def test_default_csv_stub(self) -> None:
        backend = default_csv_stub_backend(SAMPLE_DIR)
        assert isinstance(backend, CSVStubBackend)
        prices = backend.fetch_price_items()
        assert prices, "CSV stub returned no price items"
        for item in prices:
            assert set(item.keys()) == set(get_all_field_names("PRICE"))
            assert isinstance(item["unit_price"], float)

    def test_fetch_price_item_found_and_not_found(self) -> None:
        backend = default_csv_stub_backend(SAMPLE_DIR)
        item = backend.fetch_price_item("EXAMPLE_LIPID_PANEL")
        assert item is not None
        assert item["item_code"] == "EXAMPLE_LIPID_PANEL"
        assert item["unit_price"] == 98.00

        assert backend.fetch_price_item("UNKNOWN") is None

    def test_fetch_mapping_items_strict_contract(self) -> None:
        backend = default_csv_stub_backend(SAMPLE_DIR)
        for item in backend.fetch_mapping_items():
            assert set(item.keys()) == set(get_all_field_names("MAPPING"))

    def test_fetch_interface_items_strict_contract(self) -> None:
        backend = default_csv_stub_backend(SAMPLE_DIR)
        items = backend.fetch_interface_items()
        assert items, "interface stub empty"
        for item in items:
            assert set(item.keys()) == set(get_all_field_names("INTERFACE"))

    def test_csv_row_violating_contract_via_invalid_file(self, tmp_path: Path) -> None:
        """构造违反契约的 CSV → stub 应抛 StubValidationError 阻止漂移。"""
        bad_csv = tmp_path / "price_items.csv"
        bad_csv.write_text(
            "item_code,name,unit_price,effective_from,effective_to,source\n"
            "BAD,示例,-1.0,2026-01-01,,HIS_INTERNAL\n",
            encoding="utf-8",
        )
        with pytest.raises(StubValidationError):
            default_csv_stub_backend(tmp_path).fetch_price_items()


class TestSqliteStubBackend:

    def test_roundtrip(self) -> None:
        backend = default_sqlite_stub_backend()
        assert isinstance(backend, SQLiteStubBackend)
        sample_price = load_contract("PRICE")["example_payload"]
        sample_price = dict(sample_price)

        n = backend.insert_price_items([sample_price])
        assert n == 1

        items = backend.fetch_price_items()
        assert len(items) == 1
        assert items[0]["item_code"] == sample_price["item_code"]
        assert items[0]["unit_price"] == sample_price["unit_price"]

        fetched = backend.fetch_price_item(sample_price["item_code"])
        assert fetched is not None
        assert fetched["name"] == sample_price["name"]

        assert backend.fetch_price_item("UNKNOWN") is None

    def test_sqlite_rejects_invalid_payload(self) -> None:
        backend = default_sqlite_stub_backend()
        with pytest.raises(StubValidationError):
            backend.insert_price_items(
                [{"item_code": "BAD", "unit_price": -1, "effective_from": "2026-01-01", "source": "HIS_INTERNAL"}]
            )

    def test_sqlite_mapping_interface_roundtrip(self) -> None:
        backend = default_sqlite_stub_backend()
        m = dict(load_contract("MAPPING")["example_payload"])
        i = dict(load_contract("INTERFACE")["example_payload"])

        backend.insert_mapping_items([m])
        backend.insert_interface_items([i])

        m_out = backend.fetch_mapping_item(m["his_code"])
        assert m_out == m
        i_out = backend.verify_interface(i["interface_id"])
        assert i_out == i


# ---------------------------------------------------------------------------
# 4) 真实客户端接口形状 (NotImplementedError 占位)
# ---------------------------------------------------------------------------


class TestRealClientShape:

    @pytest.fixture
    def real_client(self) -> RealHisClient:
        return RealHisClient(
            config=RealClientConfig(
                his_base_url="https://example.local/api/v1",
                his_token="placeholder-token",
                medicare_base_url="https://example.local/api/v1/medicare",
                medicare_token="placeholder-medicare-token",
                request_timeout_seconds=3.0,
                last_configured_at="2026-08-14T00:00:00+00:00",
            )
        )

    def test_fetch_price_item_raises(self, real_client: RealHisClient) -> None:
        with pytest.raises(RealClientNotImplementedError) as exc:
            real_client.fetch_price_item("EXAMPLE_PRICE")
        ffdc = exc.value.to_ffdc_dict()
        assert ffdc["relatedProperties"]["reason"] == "real_client_not_implemented"
        assert ffdc["relatedProperties"]["expected_contract"] == "price_items.json"
        assert "to_implement" in ffdc["relatedProperties"]
        assert "reportedClassName" in ffdc
        assert "caught" in ffdc

    def test_fetch_mapping_item_raises(self, real_client: RealHisClient) -> None:
        with pytest.raises(RealClientNotImplementedError) as exc:
            real_client.fetch_mapping_item("EXAMPLE_HIS")
        props = exc.value.to_ffdc_dict()["relatedProperties"]
        assert props["expected_contract"] == "mapping_items.json"

    def test_verify_interface_raises(self, real_client: RealHisClient) -> None:
        with pytest.raises(RealClientNotImplementedError) as exc:
            real_client.verify_interface("EXAMPLE_IF")
        props = exc.value.to_ffdc_dict()["relatedProperties"]
        assert props["expected_contract"] == "interface_items.json"

    def test_real_client_does_not_call_network(self, real_client: RealHisClient, monkeypatch) -> None:
        """确保 fetch_* 抛 NotImplementedError 而**不是**发起真实网络请求。"""
        called = {"flag": False}

        def fake_get(*args, **kwargs):  # noqa: ANN001
            called["flag"] = True
            raise AssertionError("real_client must not call HTTP")

        # 即便 patch 了 requests, 真实实现也不该触发;此处 patch 单纯验证不会到达
        monkeypatch.setattr("requests.get", fake_get, raising=False)

        with pytest.raises(RealClientNotImplementedError):
            real_client.fetch_price_item("X")
        assert not called["flag"]


# ---------------------------------------------------------------------------
# 5) 离线健康探针
# ---------------------------------------------------------------------------


class TestConnectivityProbe:

    def test_unconfigured_reports_not_fully_configured(self) -> None:
        cfg = RealClientConfig(
            his_base_url="",
            his_token="",
            medicare_base_url="",
            medicare_token="",
        )
        report = connectivity_probe(cfg)
        assert report["configured"] is False
        assert report["his_endpoint_valid"] is False
        assert "probed_at" in report
        assert "no_http_call_made" in report["note"]

    def test_placeholder_url_detected_as_unconfigured(self) -> None:
        cfg = RealClientConfig(
            his_base_url="https://example.local",
            his_token="placeholder-token",
            medicare_base_url="https://example.local",
            medicare_token="placeholder-medicare-token",
        )
        report = connectivity_probe(cfg)
        assert report["configured"] is False
        assert report["his_endpoint_valid"] is True

    def test_malformed_url_reports_invalid(self) -> None:
        cfg = RealClientConfig(
            his_base_url="not-a-url",
            his_token="placeholder",
            medicare_base_url="https://example.local",
            medicare_token="placeholder",
        )
        report = connectivity_probe(cfg)
        assert report["his_endpoint_valid"] is False
        assert report["medicare_endpoint_valid"] is True

    def test_endpoint_parser_components(self) -> None:
        comps = parse_endpoint("https://example.local:8443/api/v1/items")
        assert comps["scheme"] == "https"
        assert comps["host"] == "example.local"
        assert comps["port"] == "8443"
        assert comps["path"] == "/api/v1/items"

    def test_endpoint_parser_rejects_malformed(self) -> None:
        with pytest.raises(RealClientNotImplementedError):
            parse_endpoint("not a url")

    def test_from_env_with_envvar_override(self, monkeypatch) -> None:
        monkeypatch.setenv("HIS_BASE_URL", "https://example.local/api")
        monkeypatch.setenv("HIS_TOKEN", "tok")
        monkeypatch.setenv("MEDICARE_BASE_URL", "https://example.local/medicare")
        monkeypatch.setenv("MEDICARE_TOKEN", "med-tok")
        cfg = RealClientConfig.from_env()
        assert cfg.his_base_url == "https://example.local/api"
        assert cfg.is_fully_configured() is False  # placeholder host -> 未配置


# ---------------------------------------------------------------------------
# 6) 集成层 ≠ 最终集成 (README 注脚 / 文档纪律)
# ---------------------------------------------------------------------------


class TestNotIntegrationBoundary:

    def test_csv_and_sqlite_import_paths_differ_from_real(self) -> None:
        """确保替身与真实客户端是**两个独立模块**,便于生产切换。"""
        from his_config_governance.integrations.his_rest import real_client as rc
        from his_config_governance.integrations.his_rest import stub_client as sc

        assert rc is not sc
        assert hasattr(rc, "RealHisClient")
        assert hasattr(sc, "CSVStubBackend")

    def test_sample_data_does_not_contain_pii_patterns(self) -> None:
        """脱敏样例表不应包含真实患者 / 手机号 / 身份证。"""
        # 简单的身份证 18 位 + 手机号 11 位扫描
        id_re = re.compile(r"\b\d{17}[\dXx]\b")
        phone_re = re.compile(r"\b1[3-9]\d{9}\b")

        for f in (SAMPLE_DIR / "price_items.csv", SAMPLE_DIR / "mapping_items.csv"):
            text = f.read_text(encoding="utf-8")
            assert not id_re.search(text), f"{f} contains ID-card-pattern"
            assert not phone_re.search(text), f"{f} contains phone-pattern"

    def test_contracts_do_not_leak_vendor_secrets(self) -> None:
        """契约 JSON 应使用脱敏 marker (EXAMPLE_*),不出现真实厂商/医院/人员名。"""
        # 禁词(已知真实厂商 / 标识) — 任意契约序列化后不得含这些
        forbidden = [
            "yufeng", "weining", "wonders", "heren", "正达", "卫宁",
            "东软", "创业", "嘉和", "美迪康",  # 医保/HIS 厂商示例
            "某某医院", "示例医院",  # 通用医院敏感
        ]
        for kind in ("PRICE", "MAPPING", "INTERFACE"):
            data = load_contract(kind)
            serialized = json.dumps(data, ensure_ascii=False).lower()
            for keyword in forbidden:
                assert keyword.lower() not in serialized, (
                    f"contract {kind} contains forbidden keyword {keyword!r}"
                )

        # 反向校验:example_payload 必须使用 EXAMPLE_ 脱敏 marker
        for kind in ("PRICE", "MAPPING", "INTERFACE"):
            data = load_contract(kind)
            assert "example_payload" in data
            example = json.dumps(data["example_payload"], ensure_ascii=False)
            # example 中至少有一个字段值含 EXAMPLE_/example 提示脱敏
            assert "EXAMPLE_" in example or "示例" in example


# ---------------------------------------------------------------------------
# 7) 字段约定(SPEC 中"PRICE → item_code; MAPPING → his_code; INTERFACE → interface_id")
# ---------------------------------------------------------------------------


class TestQualifiedNameSources:

    @pytest.mark.parametrize(
        "kind, qn_field",
        [("PRICE", "item_code"), ("MAPPING", "his_code"), ("INTERFACE", "interface_id")],
    )
    def test_qualified_name_field_matches_spec(self, kind: str, qn_field: str) -> None:
        data = load_contract(kind)
        assert data["qualified_name_field"] == qn_field

    def test_csv_backend_join_keys_align_with_qualified_name(self) -> None:
        """CSV 替身的 JOIN key(item_code / his_code / interface_id)与 qualified_name_field 一致。"""
        backend = default_csv_stub_backend(SAMPLE_DIR)
        price = backend.fetch_price_item("EXAMPLE_LIPID_PANEL")
        assert price is not None
        assert price["item_code"] == "EXAMPLE_LIPID_PANEL"

        mapping = backend.fetch_mapping_item("EXAMPLE_LIPID_PANEL")
        assert mapping is not None
        assert mapping["his_code"] == "EXAMPLE_LIPID_PANEL"

        iface = backend.verify_interface("EXAMPLE_IF_HIS_PRICE")
        assert iface is not None
        assert iface["interface_id"] == "EXAMPLE_IF_HIS_PRICE"
