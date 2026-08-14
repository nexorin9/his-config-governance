"""HIS 集成层: 与真实 HIS / 医保平台 / 外部接口的数据交换入口。

模块组成:
    contracts/        — 字段契约 JSON(单价 / 对码 / 接口) + 内嵌 ``_CONTRACTS`` 校验
    stub_client.py    — CSV + SQLite 双路替身后端(本地验证用,**不**是最终集成)
    real_client.py    — 真实 HTTP 客户端形状(占位 NotImplementedError + 接口文档)

对外暴露:
    - :func:`load_contract` — 从 contracts/*.json 加载字段契约(JSON 不变)
    - :func:`stub_backends` — CSV/SQLite 替身工厂
    - :class:`RealHisClient` — 真实客户端接口形状(占位)
    - :func:`connectivity_probe` — 离线健康探针
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict

from his_config_governance.integrations.his_rest import real_client, stub_client
from his_config_governance.integrations.his_rest.real_client import (
    RealClientConfig,
    RealClientNotImplementedError,
    RealHisClient,
    connectivity_probe,
    parse_endpoint,
)
from his_config_governance.integrations.his_rest.stub_client import (
    CSVStubBackend,
    SQLiteStubBackend,
    StubValidationError,
    default_csv_stub_backend,
    default_sqlite_stub_backend,
    fetch_mapping_item,
    fetch_price_item,
    get_all_field_names,
    get_required_fields,
    validate_against_contract,
    verify_interface,
)

_CONTRACTS_DIR = Path(__file__).resolve().parent / "contracts"


def load_contract(kind: str) -> Dict[str, Any]:
    """加载某个 kind 的字段契约 JSON。

    Args:
        kind: ``PRICE`` / ``MAPPING`` / ``INTERFACE`` 之一。

    Returns:
        字段契约 dict( ``schema_version`` / ``fields`` / ``example_payload`` 等)。

    Raises:
        FileNotFoundError: 找不到对应 kind 的契约文件。
        json.JSONDecodeError: 契约 JSON 损坏。
    """
    filename = {
        "PRICE": "price_items.json",
        "MAPPING": "mapping_items.json",
        "INTERFACE": "interface_items.json",
    }
    if kind not in filename:
        raise FileNotFoundError(f"unknown kind for contract: {kind!r}")
    path = _CONTRACTS_DIR / filename[kind]
    with open(path, encoding="utf-8") as f:
        data: Dict[str, Any] = json.load(f)
    return data


def list_contracts() -> Dict[str, str]:
    """列出全部 kind → 文件名映射。"""
    return {
        "PRICE": "price_items.json",
        "MAPPING": "mapping_items.json",
        "INTERFACE": "interface_items.json",
    }


__all__ = [
    # 契约
    "load_contract",
    "list_contracts",
    # 替身
    "CSVStubBackend",
    "SQLiteStubBackend",
    "StubValidationError",
    "default_csv_stub_backend",
    "default_sqlite_stub_backend",
    "validate_against_contract",
    "get_required_fields",
    "get_all_field_names",
    "fetch_price_item",
    "fetch_mapping_item",
    "verify_interface",
    # 真实客户端(占位)
    "RealClientConfig",
    "RealClientNotImplementedError",
    "RealHisClient",
    "connectivity_probe",
    "parse_endpoint",
    # 子包
    "real_client",
    "stub_client",
]
