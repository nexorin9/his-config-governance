"""HIS / 医保 / 接口 数据访问替身 (Stub Client)。

设计要点:
- **替身 ≠ 最终集成**: 本客户端走本地 CSV / SQLite,返回结构与
  ``contracts/*.json`` 字段契约 1:1 对齐。仅用于本地开发、CI 与 demo。
- **真实接入路径**: ``real_client.py`` 提供 HTTP 客户端形状 (raise
  NotImplementedError 占位),生产环境替身需被切到 ``real_client`` 实现。
- **Contract 校验**: 每个 fetch_* 方法在返回值上跑一次 ``validate_against_contract``
  (内嵌轻量校验),契约不符即抛 ``ConfigChangeException(INTERNAL_ERROR)``,
  防止替身漂移而真实端契约仍稳定。

字段契约约束 (摘自 ``contracts/*.json``):
- PRICE  → item_code (qualified_name) / name / unit_price (>=0) /
            effective_from (date) / effective_to (date, 可空) /
            source (HIS_INTERNAL / HIS_EXTERNAL)
- MAPPING → his_code / insurance_code / insurance_name /
            last_reviewed_by / last_reviewed_at (date)
- INTERFACE → interface_id / endpoint / schema_hash / vendor /
              owner / last_verified_at (date)
"""

from __future__ import annotations

import csv
import json
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Union

from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
)


# ---------------------------------------------------------------------------
# Contract schema (内嵌；与 contracts/*.json 严格保持一致)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _FieldSpec:
    name: str
    type: str  # "string" | "number"
    required: bool
    format: Optional[str] = None
    minimum: Optional[float] = None
    enum: Optional[tuple] = None
    pattern: Optional[str] = None


_CONTRACTS: Dict[str, List[_FieldSpec]] = {
    "PRICE": (
        _FieldSpec("item_code", "string", True, pattern=r"^[A-Z0-9_.-]+$"),
        _FieldSpec("name", "string", True),
        _FieldSpec("unit_price", "number", True, minimum=0.0),
        _FieldSpec("effective_from", "string", True, format="date"),
        _FieldSpec("effective_to", "string", False, format="date"),
        _FieldSpec("source", "string", True, enum=("HIS_INTERNAL", "HIS_EXTERNAL")),
    ),
    "MAPPING": (
        _FieldSpec("his_code", "string", True, pattern=r"^[A-Z0-9_.-]+$"),
        _FieldSpec("insurance_code", "string", True),
        _FieldSpec("insurance_name", "string", True),
        _FieldSpec("last_reviewed_by", "string", True),
        _FieldSpec("last_reviewed_at", "string", True, format="date"),
    ),
    "INTERFACE": (
        _FieldSpec("interface_id", "string", True, pattern=r"^[A-Z0-9_.-]+$"),
        _FieldSpec("endpoint", "string", True),
        _FieldSpec("schema_hash", "string", True),
        _FieldSpec("vendor", "string", True),
        _FieldSpec("owner", "string", True),
        _FieldSpec("last_verified_at", "string", True, format="date"),
    ),
}


class StubValidationError(ConfigChangeException):
    """替身数据违反字段契约时抛。继承 ConfigChangeException 以便 FFDC 链路统一处理。"""


def validate_against_contract(kind: str, payload: Mapping[str, Any]) -> None:
    """按 ``_CONTRACTS`` 校验替身返回的数据。

    校验失败抛 ``StubValidationError`` (FFDC 已含字段名 + 期望 + 实际值)。
    """
    if kind not in _CONTRACTS:
        raise StubValidationError(
            action=f"validate_against_contract(kind={kind!r})",
            code=ErrorCode.CONTRACT_LOAD_FAILED,
            properties={"kind": kind, "expected_kinds": list(_CONTRACTS.keys())},
        )

    spec = _CONTRACTS[kind]
    if not isinstance(payload, Mapping):
        raise StubValidationError(
            action=f"validate_against_contract(kind={kind!r})",
            code=ErrorCode.CONTRACT_LOAD_FAILED,
            properties={"kind": kind, "reason": "payload_not_mapping", "payload_type": type(payload).__name__},
        )

    for field_spec in spec:
        present = field_spec.name in payload
        if field_spec.required and not present:
            raise StubValidationError(
                action=f"validate_against_contract(kind={kind!r})",
                code=ErrorCode.CONTRACT_LOAD_FAILED,
                properties={
                    "kind": kind,
                    "missing_field": field_spec.name,
                    "field_required": True,
                },
            )
        if not present:
            continue

        value = payload[field_spec.name]
        # 类型校验 (宽松:int 视为 number)
        if field_spec.type == "number":
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise StubValidationError(
                    action=f"validate_against_contract(kind={kind!r})",
                    code=ErrorCode.CONTRACT_LOAD_FAILED,
                    properties={
                        "kind": kind,
                        "field": field_spec.name,
                        "expected_type": "number",
                        "actual_type": type(value).__name__,
                        "value": value,
                    },
                )
            if field_spec.minimum is not None and value < field_spec.minimum:
                raise StubValidationError(
                    action=f"validate_against_contract(kind={kind!r})",
                    code=ErrorCode.CONTRACT_LOAD_FAILED,
                    properties={
                        "kind": kind,
                        "field": field_spec.name,
                        "constraint": "minimum",
                        "expected": field_spec.minimum,
                        "actual": value,
                    },
                )
        elif field_spec.type == "string":
            if not isinstance(value, str):
                raise StubValidationError(
                    action=f"validate_against_contract(kind={kind!r})",
                    code=ErrorCode.CONTRACT_LOAD_FAILED,
                    properties={
                        "kind": kind,
                        "field": field_spec.name,
                        "expected_type": "string",
                        "actual_type": type(value).__name__,
                        "value": value,
                    },
                )
            if field_spec.enum is not None and value not in field_spec.enum:
                raise StubValidationError(
                    action=f"validate_against_contract(kind={kind!r})",
                    code=ErrorCode.CONTRACT_LOAD_FAILED,
                    properties={
                        "kind": kind,
                        "field": field_spec.name,
                        "constraint": "enum",
                        "allowed": list(field_spec.enum),
                        "actual": value,
                    },
                )


def get_required_fields(kind: str) -> List[str]:
    """返回某个 kind 必填字段清单。供持久层 / 报告生成器复用。"""
    if kind not in _CONTRACTS:
        raise StubValidationError(
            action=f"get_required_fields(kind={kind!r})",
            code=ErrorCode.CONTRACT_LOAD_FAILED,
        )
    return [f.name for f in _CONTRACTS[kind] if f.required]


def get_all_field_names(kind: str) -> List[str]:
    """返回某个 kind 字段全清单(必填 + 可选,顺序敏感)。"""
    if kind not in _CONTRACTS:
        raise StubValidationError(
            action=f"get_all_field_names(kind={kind!r})",
            code=ErrorCode.CONTRACT_LOAD_FAILED,
        )
    return [f.name for f in _CONTRACTS[kind]]


# ---------------------------------------------------------------------------
# CSV 替身 (默认 source)
# ---------------------------------------------------------------------------


class _CSVFallback:
    """CSV 数据源的轻量内存视图。

    适用于 dev / demo / 一次性验证。生产用 SQLiteStubBackend 或真接入。
    """


@dataclass
class CSVStubBackend:
    """CSV 替身后端: PRICE / MAPPING 走 .csv;INTERFACE 走 .json。

    Attributes:
        price_csv: 价表 CSV 路径 (含 ``item_code`` 等列)。
        mapping_csv: 医保对码 CSV 路径。
        interface_json: 接口元数据 JSON 路径(数组)。
    """

    price_csv: Path
    mapping_csv: Path
    interface_json: Path

    def _row_to_dict(self, row: Mapping[str, str], kind: str) -> Dict[str, Any]:
        """把 CSV 行转为契约字段 dict 并校验。"""
        out: Dict[str, Any] = {}
        for fname in get_all_field_names(kind):
            raw = row.get(fname, "")
            if fname == "unit_price":
                # number: 空 → 跳过(可空字段),非空 → float
                out[fname] = float(raw) if raw != "" else None
            else:
                out[fname] = raw
        validate_against_contract(kind, out)
        # 空字符串处理: 可空字段 → None
        for fspec in _CONTRACTS[kind]:
            if not fspec.required and out.get(fspec.name) == "":
                out[fspec.name] = None
        return out

    # -------- PRICE --------
    def fetch_price_items(self) -> List[Dict[str, Any]]:
        """列出全部价表项(脱敏样例)。"""
        items: List[Dict[str, Any]] = []
        with open(self.price_csv, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                items.append(self._row_to_dict(row, "PRICE"))
        return items

    def fetch_price_item(self, item_code: str) -> Optional[Dict[str, Any]]:
        """按 item_code 查价表项;不存在 → None。"""
        for item in self.fetch_price_items():
            if item["item_code"] == item_code:
                return item
        return None

    # -------- MAPPING --------
    def fetch_mapping_items(self) -> List[Dict[str, Any]]:
        """列出全部医保对码。"""
        items: List[Dict[str, Any]] = []
        with open(self.mapping_csv, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                items.append(self._row_to_dict(row, "MAPPING"))
        return items

    def fetch_mapping_item(self, his_code: str) -> Optional[Dict[str, Any]]:
        for item in self.fetch_mapping_items():
            if item["his_code"] == his_code:
                return item
        return None

    # -------- INTERFACE --------
    def fetch_interface_items(self) -> List[Dict[str, Any]]:
        """列出全部外部接口元数据。"""
        with open(self.interface_json, encoding="utf-8") as f:
            data = json.load(f)
        for item in data:
            validate_against_contract("INTERFACE", item)
        return list(data)

    def verify_interface(self, interface_id: str) -> Optional[Dict[str, Any]]:
        for item in self.fetch_interface_items():
            if item["interface_id"] == interface_id:
                return item
        return None


# ---------------------------------------------------------------------------
# SQLite 替身 (可选 / 持久化场景)
# ---------------------------------------------------------------------------


@dataclass
class SQLiteStubBackend:
    """SQLite 替身后端: PRICE/MAPPING/INTERFACE 各一张表。

    用于 e2e / 持久化测试;生产仍走 real_client。
    """

    db_path: Path

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def init_schema(self) -> None:
        """首次使用前建表(生产环境走 Alembic)。"""
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS price_items (
                    item_code TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    unit_price REAL NOT NULL CHECK (unit_price >= 0),
                    effective_from TEXT NOT NULL,
                    effective_to TEXT,
                    source TEXT NOT NULL CHECK (source IN ('HIS_INTERNAL', 'HIS_EXTERNAL'))
                );
                CREATE TABLE IF NOT EXISTS mapping_items (
                    his_code TEXT PRIMARY KEY,
                    insurance_code TEXT NOT NULL,
                    insurance_name TEXT NOT NULL,
                    last_reviewed_by TEXT NOT NULL,
                    last_reviewed_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS interface_items (
                    interface_id TEXT PRIMARY KEY,
                    endpoint TEXT NOT NULL,
                    schema_hash TEXT NOT NULL,
                    vendor TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    last_verified_at TEXT NOT NULL
                );
                """
            )

    # -------- PRICE --------
    def insert_price_items(self, items: List[Dict[str, Any]]) -> int:
        if not items:
            return 0
        with self._connect() as conn:
            for item in items:
                validate_against_contract("PRICE", item)
            cur = conn.executemany(
                """INSERT OR REPLACE INTO price_items
                   (item_code, name, unit_price, effective_from, effective_to, source)
                   VALUES (:item_code, :name, :unit_price, :effective_from, :effective_to, :source)""",
                items,
            )
            conn.commit()
            return cur.rowcount

    def fetch_price_items(self) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM price_items ORDER BY item_code").fetchall()
        out = [dict(r) for r in rows]
        for item in out:
            validate_against_contract("PRICE", item)
        return out

    def fetch_price_item(self, item_code: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM price_items WHERE item_code = ?", (item_code,)
            ).fetchone()
        if row is None:
            return None
        item = dict(row)
        validate_against_contract("PRICE", item)
        return item

    # -------- MAPPING --------
    def insert_mapping_items(self, items: List[Dict[str, Any]]) -> int:
        if not items:
            return 0
        with self._connect() as conn:
            for item in items:
                validate_against_contract("MAPPING", item)
            cur = conn.executemany(
                """INSERT OR REPLACE INTO mapping_items
                   (his_code, insurance_code, insurance_name, last_reviewed_by, last_reviewed_at)
                   VALUES (:his_code, :insurance_code, :insurance_name, :last_reviewed_by, :last_reviewed_at)""",
                items,
            )
            conn.commit()
            return cur.rowcount

    def fetch_mapping_items(self) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM mapping_items ORDER BY his_code").fetchall()
        out = [dict(r) for r in rows]
        for item in out:
            validate_against_contract("MAPPING", item)
        return out

    def fetch_mapping_item(self, his_code: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM mapping_items WHERE his_code = ?", (his_code,)
            ).fetchone()
        if row is None:
            return None
        item = dict(row)
        validate_against_contract("MAPPING", item)
        return item

    # -------- INTERFACE --------
    def insert_interface_items(self, items: List[Dict[str, Any]]) -> int:
        if not items:
            return 0
        with self._connect() as conn:
            for item in items:
                validate_against_contract("INTERFACE", item)
            cur = conn.executemany(
                """INSERT OR REPLACE INTO interface_items
                   (interface_id, endpoint, schema_hash, vendor, owner, last_verified_at)
                   VALUES (:interface_id, :endpoint, :schema_hash, :vendor, :owner, :last_verified_at)""",
                items,
            )
            conn.commit()
            return cur.rowcount

    def fetch_interface_items(self) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM interface_items ORDER BY interface_id").fetchall()
        out = [dict(r) for r in rows]
        for item in out:
            validate_against_contract("INTERFACE", item)
        return out

    def verify_interface(self, interface_id: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM interface_items WHERE interface_id = ?", (interface_id,)
            ).fetchone()
        if row is None:
            return None
        item = dict(row)
        validate_against_contract("INTERFACE", item)
        return item


# ---------------------------------------------------------------------------
# 工厂函数
# ---------------------------------------------------------------------------


def default_csv_stub_backend(data_dir: Optional[Path] = None) -> CSVStubBackend:
    """构造默认 CSV 替身后端(指向 data/sample/*)。"""
    base = data_dir if data_dir is not None else Path(__file__).resolve().parents[3] / "data" / "sample"
    return CSVStubBackend(
        price_csv=base / "price_items.csv",
        mapping_csv=base / "mapping_items.csv",
        interface_json=base / "interface_items.json",
    )


def default_sqlite_stub_backend(db_path: Optional[Path] = None) -> SQLiteStubBackend:
    """构造默认 SQLite 替身后端(临时文件,首次调用自动 init_schema)。"""
    if db_path is None:
        tmp = tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False)
        tmp.close()
        db_path = Path(tmp.name)
    backend = SQLiteStubBackend(db_path=db_path)
    backend.init_schema()
    return backend


# ---------------------------------------------------------------------------
# 顶层统一接口 (StubClient ABC-like)
# ---------------------------------------------------------------------------


Backend = Union[CSVStubBackend, SQLiteStubBackend]


def fetch_price_item(backend: Backend, item_code: str) -> Optional[Dict[str, Any]]:
    return backend.fetch_price_item(item_code)


def fetch_mapping_item(backend: Backend, his_code: str) -> Optional[Dict[str, Any]]:
    return backend.fetch_mapping_item(his_code)


def verify_interface(backend: Backend, interface_id: str) -> Optional[Dict[str, Any]]:
    return backend.verify_interface(interface_id)


__all__ = [
    "CSVStubBackend",
    "SQLiteStubBackend",
    "Backend",
    "StubValidationError",
    "validate_against_contract",
    "get_required_fields",
    "get_all_field_names",
    "default_csv_stub_backend",
    "default_sqlite_stub_backend",
    "fetch_price_item",
    "fetch_mapping_item",
    "verify_interface",
]
