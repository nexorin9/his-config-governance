"""Task 13 — 共享 fixtures(脱敏样例 + SQLAlchemy in-memory + 临时 logs)。

设计目标
========

1. **脱敏样例 fixtures**:从 `data/sample/` 加载真实价格 / 对码 / 接口 替身,
   供 e2e 测试、golden 对照、报告导出使用 —— 不在测试内嵌字面量。
2. **SQLAlchemy in-memory 配置**:与 `test_persistence.py` 内的
   `in_memory_db` 不冲突,本文件以 `ephemeral_sqlite_db` 提供**独立**的
   内存库 fixture(可被 e2e 测试选择性使用,不会污染持久层测试)。
3. **临时 logs 目录**:`tmp_logs_dir` 给 e2e 写运行时日志,避免污染
   `logs/` 目录(后者由 Phase 7 兜底清理)。
4. **审计后端重置**:不强制 autouse(留给各测试模块自己管理),但
   `isolated_audit_backend` 提供**显式**注入入口。
5. **运行时临时目录**:`tmp_runtime` 收集 e2e 报告、benchmark 临时输出
   等,保证每个测试独立、自动清理。

## 使用示例

```python
def test_e2e(price_items_csv, in_memory_audit_chain, tmp_logs_dir):
    items = price_items_csv()  # 加载脱敏价表
    for it in items:
        ...
```

## 不在 conftest 做的事

- **不** 强制覆盖 `test_persistence.py` 的 `in_memory_db`(命名隔离)。
- **不** autouse reset 审计后端 —— `test_api.py` / `test_cli.py` /
  `test_report_export.py` 已有自己的 autouse,重复会重复清理。
- **不** 加载真实 HIS / 医保数据(只走 CSV / JSON 替身,与 spec.md
  「替身≠最终集成边界」一致)。
"""

from __future__ import annotations

import csv
import json
import logging
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterator, List

import pytest

# --- 1. sys.path 注入 —— 让 `his_config_governance` 可被 import -------------

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_SRC = _PROJECT_ROOT / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

# --- 2. 脱敏样例 fixtures ---------------------------------------------------

_DATA_SAMPLE = _PROJECT_ROOT / "data" / "sample"


@pytest.fixture(scope="session")
def data_sample_dir() -> Path:
    """`data/sample/` 绝对路径 —— 一次性给所有测试共享。"""
    assert _DATA_SAMPLE.is_dir(), f"data/sample 不存在: {_DATA_SAMPLE}"
    return _DATA_SAMPLE


@pytest.fixture
def price_items_csv(data_sample_dir: Path) -> List[Dict[str, str]]:
    """加载 `price_items.csv` → list[dict]。

    返回字段:`item_code` / `name` / `unit_price` / `effective_from` /
    `effective_to` / `source`。所有 `item_code` 以 `EXAMPLE_` 前缀开头,
    没有任何 PII,可放心进 e2e + golden。
    """
    path = data_sample_dir / "price_items.csv"
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@pytest.fixture
def mapping_items_csv(data_sample_dir: Path) -> List[Dict[str, str]]:
    """加载 `mapping_items.csv` → list[dict]。

    返回字段:`his_code` / `insurance_code` / `insurance_name` /
    `last_reviewed_by` / `last_reviewed_at`。所有 `his_code` / `insurance_code`
    以 `EXAMPLE_` 前缀开头。
    """
    path = data_sample_dir / "mapping_items.csv"
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@pytest.fixture
def interface_items_json(data_sample_dir: Path) -> List[Dict[str, Any]]:
    """加载 `interface_items.json` → list[dict]。

    返回字段:`interface_id` / `endpoint` / `schema_hash` / `vendor` /
    `owner` / `last_verified_at`。`endpoint` 指向 `https://example.local/`
    保留 `is_placeholder=True` 标志(数据形态真实但不会真连)。
    """
    path = data_sample_dir / "interface_items.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(data, list)
    return data


@pytest.fixture
def all_sample_items(
    price_items_csv: List[Dict[str, str]],
    mapping_items_csv: List[Dict[str, str]],
    interface_items_json: List[Dict[str, Any]],
) -> Dict[str, List[Dict[str, Any]]]:
    """一次性返回三类脱敏样例 —— 给 e2e 测试 / 报告生成 一次性消费。"""
    return {
        "PRICE": price_items_csv,
        "MAPPING": mapping_items_csv,
        "INTERFACE": interface_items_json,
    }


# --- 3. 运行时临时目录 ------------------------------------------------------


@pytest.fixture
def tmp_logs_dir() -> Iterator[Path]:
    """临时 logs 目录 —— e2e 测试可写运行时日志,测试结束自动清理。

    区别于项目子目录的 `logs/`(由 Phase 7 兜底清理),此目录仅在测试期间
    存在,清理后无残留。
    """
    d = Path(tempfile.mkdtemp(prefix="his_cg_logs_"))
    try:
        yield d
    finally:
        shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def tmp_runtime(tmp_logs_dir: Path) -> Path:
    """运行时总目录 —— reports/ + benchmark/ + scratch/ 三个子目录。"""
    runtime = tmp_logs_dir / "runtime"
    (runtime / "reports").mkdir(parents=True)
    (runtime / "benchmark").mkdir(parents=True)
    (runtime / "scratch").mkdir(parents=True)
    return runtime


# --- 4. 审计后端注入(显式,非 autouse)--------------------------------------


@pytest.fixture
def isolated_audit_backend() -> Iterator:
    """显式注入内存审计后端 —— 调用方主动使用,不强制 autouse 避免与
    `test_api.py` / `test_cli.py` / `test_report_export.py` 的
    autouse reset 冲突。
    """
    from his_config_governance.audit.audit_log import (
        InMemoryAuditLogBackend,
        reset_default_backend,
        set_default_backend,
    )

    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)
    try:
        yield backend
    finally:
        reset_default_backend()


# --- 5. SQLAlchemy in-memory(独立于 test_persistence 的 in_memory_db)-------


@pytest.fixture
def ephemeral_sqlite_db() -> Iterator[Path]:
    """独立 SQLite 临时库 —— e2e 测试可读 / 写持久层,不污染全局 DB_URL。

    与 `test_persistence.py::in_memory_db` 区别:
    - 本 fixture 用**临时文件**(非 `:memory:`),e2e 可在多 connection 下
      看到同一份数据。
    - 测试结束后**自动**删除 .db 文件。
    - 切回原 `DB_URL`。
    """
    from his_config_governance.persistence import (
        drop_db,
        get_db_url,
        init_db,
        set_db_url,
    )

    original_url = os.environ.get("DB_URL")
    db_file = Path(tempfile.mkdtemp(prefix="his_cg_db_")) / "e2e.db"
    set_db_url(f"sqlite:///{db_file}")
    init_db()
    try:
        yield db_file
    finally:
        drop_db()
        try:
            db_file.unlink(missing_ok=True)
            db_file.parent.rmdir()
        except OSError:
            pass
        # 恢复原 DB_URL
        if original_url is None:
            os.environ.pop("DB_URL", None)
        else:
            os.environ["DB_URL"] = original_url
        set_db_url(original_url or get_db_url())


# --- 6. 运行时配置(env 隔离)-----------------------------------------------


@pytest.fixture(autouse=False)
def isolated_env() -> Iterator[Dict[str, str]]:
    """隔离关键环境变量 —— e2e 测试可临时修改后自动恢复。

    关键变量:`DB_URL` / `HIS_BASE_URL` / `MEDICARE_BASE_URL` / `LOG_LEVEL` /
    `SCHEDULER_INTERVAL_SECONDS`。测试结束后恢复原值,避免污染其他测试。
    """
    _KEYS = (
        "DB_URL",
        "HIS_BASE_URL",
        "HIS_TOKEN",
        "MEDICARE_BASE_URL",
        "MEDICARE_TOKEN",
        "LOG_LEVEL",
        "SCHEDULER_INTERVAL_SECONDS",
        "WEBHOOK_URL",
        "WEBHOOK_SECRET",
    )
    snapshot = {k: os.environ.get(k) for k in _KEYS}
    # 清空 —— 让 e2e 测试显式设置自己需要的值
    for k in _KEYS:
        os.environ.pop(k, None)
    try:
        yield {k: "" for k in _KEYS}
    finally:
        for k, v in snapshot.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


# --- 7. 静默测试日志(可选)-------------------------------------------------


@pytest.fixture(autouse=False)
def quiet_logging() -> Iterator[None]:
    """测试期间把根 logger 调到 WARNING —— 减少 INFO 噪音,断言只看 ERROR。

    `test_e2e_pipeline.py` 默认启用,`test_persistence.py` 不启用(它要
    看 alembic 输出)。
    """
    logging.disable(logging.CRITICAL)
    try:
        yield
    finally:
        logging.disable(logging.NOTSET)
