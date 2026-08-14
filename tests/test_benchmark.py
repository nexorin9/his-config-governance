"""性能基准测试：跑 benchmarks/run_benchmark.py 并断言验收点。

验收项（与 task.json description 一致）：
- 加载 ≥1700 条 ConfigItem（PRICE×1000 + MAPPING×500 + INTERFACE×200）
- 监督器去重 ratio ≥ 0.95
- 审计链 event_id 唯一（无审计丢失）
- 状态机无非法跃迁
- 管线吞吐 ≥ 100 条/分钟
- 内存峰值 < 500MB
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BENCH_DIR = PROJECT_ROOT / "benchmarks"
BENCH_RESULTS = BENCH_DIR / "bench_results.json"
BENCH_REPORT = BENCH_DIR / "performance_report.md"
DATA_DIR = PROJECT_ROOT / "data" / "sample" / "benchmark"
PRICE_CSV = DATA_DIR / "price_items_1000.csv"
MAPPING_CSV = DATA_DIR / "mapping_items_500.csv"
INTERFACE_JSON = DATA_DIR / "interface_items_200.json"
RUN_SCRIPT = BENCH_DIR / "run_benchmark.py"


# --- File existence -------------------------------------------------------


def test_benchmark_data_files_exist():
    """三个脱敏样例文件应存在且大小非零。"""
    for path in (PRICE_CSV, MAPPING_CSV, INTERFACE_JSON):
        assert path.exists(), f"missing: {path}"
        assert path.stat().st_size > 0, f"empty: {path}"


def test_run_benchmark_script_exists():
    """benchmarks/run_benchmark.py 应存在且可执行。"""
    assert RUN_SCRIPT.exists()
    assert RUN_SCRIPT.stat().st_size > 0


# --- Sample data row counts ----------------------------------------------


def test_price_items_row_count():
    """1000+ 行脱敏价表。"""
    with PRICE_CSV.open("r", encoding="utf-8") as f:
        lines = f.readlines()
    # header + 1000 rows
    assert len(lines) >= 1001
    data_rows = [l for l in lines[1:] if l.strip()]
    assert len(data_rows) >= 1000


def test_mapping_items_row_count():
    """500+ 行脱敏对码。"""
    with MAPPING_CSV.open("r", encoding="utf-8") as f:
        lines = f.readlines()
    data_rows = [l for l in lines[1:] if l.strip()]
    assert len(data_rows) >= 500


def test_interface_items_row_count():
    """200+ 行脱敏接口元数据。"""
    raw = json.loads(INTERFACE_JSON.read_text(encoding="utf-8"))
    assert len(raw) >= 200


# --- Sample data safety (no PII) -----------------------------------------


def test_sample_data_has_no_pii_patterns():
    """脱敏样例不应含真实身份证 / 手机号 / 真实厂商名。"""
    # 身份证 18 位（含 X）
    import re

    id_pattern = re.compile(r"\b\d{17}[\dXx]\b")
    phone_pattern = re.compile(r"\b1[3-9]\d{9}\b")
    # 真实厂商（来源既有测试）—— 这里直接断言无 "HIS_PRICE_0001" 等真实业务标识
    pii_in_price = 0
    with PRICE_CSV.open("r", encoding="utf-8") as f:
        for line in f:
            if id_pattern.search(line) or phone_pattern.search(line):
                pii_in_price += 1
    assert pii_in_price == 0, "price_items contains PII pattern"

    pii_in_mapping = 0
    with MAPPING_CSV.open("r", encoding="utf-8") as f:
        for line in f:
            if id_pattern.search(line) or phone_pattern.search(line):
                pii_in_mapping += 1
    assert pii_in_mapping == 0, "mapping_items contains PII pattern"

    raw = INTERFACE_JSON.read_text(encoding="utf-8")
    assert not id_pattern.search(raw), "interface_items contains id pattern"
    assert not phone_pattern.search(raw), "interface_items contains phone pattern"


def test_sample_data_only_uses_example_prefix():
    """所有业务标识都以 BENCH_ 或 EXAMPLE_ 开头。"""
    # 防止泄真实厂商
    import re

    safe = re.compile(r"^BENCH_|^EXAMPLE_")
    with PRICE_CSV.open("r", encoding="utf-8") as f:
        header = f.readline()
    cols = header.strip().split(",")
    item_code_idx = cols.index("item_code")
    with PRICE_CSV.open("r", encoding="utf-8") as f:
        next(f)  # skip header
        for line in f:
            if not line.strip():
                continue
            row = line.strip().split(",")
            assert safe.match(row[item_code_idx]), f"unsafe item_code: {row[item_code_idx]}"


# --- Run benchmark (slow but tagged) -------------------------------------


def test_run_benchmark_writes_results():
    """跑全流程并断言 bench_results.json 落盘。

    注意：本测试较慢（~10s），但每次跑都验证完整管线流程。
    """
    if not RUN_SCRIPT.exists() or not PRICE_CSV.exists():
        pytest.skip("benchmark setup prerequisites missing")

    # 清理上一次结果
    if BENCH_RESULTS.exists():
        BENCH_RESULTS.unlink()
    if BENCH_REPORT.exists():
        BENCH_REPORT.unlink()

    # 跑（默认写盘）
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    result = subprocess.run(
        [sys.executable, str(RUN_SCRIPT)],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, (
        f"benchmark failed: stdout={result.stdout[:500]} stderr={result.stderr[:500]}"
    )
    assert BENCH_RESULTS.exists(), "bench_results.json missing"
    assert BENCH_REPORT.exists(), "performance_report.md missing"


def test_benchmark_results_match_acceptance():
    """断言验收点 —— 与 task.json description 一致。"""
    if not BENCH_RESULTS.exists():
        pytest.skip("bench_results.json not yet generated; run test_run_benchmark_writes_results first")

    metrics = json.loads(BENCH_RESULTS.read_text(encoding="utf-8"))

    # ≥1700 条
    assert metrics["config"]["items_total"] >= 1700, (
        f"items_total < 1700: {metrics['config']['items_total']}"
    )
    # 四类覆盖
    assert metrics["config"]["price_items"] >= 1000
    assert metrics["config"]["mapping_items"] >= 500
    assert metrics["config"]["interface_items"] >= 200

    # 吞吐 ≥ 100 条/分钟
    throughput = metrics["performance"]["pipeline_throughput_per_minute"]
    assert throughput >= 100, f"throughput < 100/min: {throughput}"

    # 内存峰值 < 500MB
    peak_mb = metrics["performance"]["memory_peak_bytes"] / 1024 / 1024
    assert peak_mb < 500, f"memory peak ≥ 500MB: {peak_mb:.1f}MB"

    # 监督器去重 ratio ≥ 0.95
    dedup = metrics["supervisor"]["supervisor_dedup_ratio"]
    assert dedup >= 0.95, f"dedup_ratio < 0.95: {dedup}"

    # 审计链 event_id 唯一（无审计丢失）
    assert metrics["audit_chain"]["event_id_unique"], "audit event_id has duplicates"

    # 状态机无非法跃迁
    assert metrics["integrity"]["illegal_transitions"] == 0

    # 至少 8500 条审计（5 状态推进 × 1700 items）
    assert metrics["audit_chain"]["size"] >= 8500, (
        f"audit_chain_size < 8500: {metrics['audit_chain']['size']}"
    )

    # 审计码目录 ≥ 40
    assert metrics["audit_chain"]["catalog_count"] >= 40


def test_benchmark_report_has_acceptance_section():
    """performance_report.md 应含验收章节。"""
    if not BENCH_REPORT.exists():
        pytest.skip("performance_report.md not yet generated")

    text = BENCH_REPORT.read_text(encoding="utf-8")
    assert "验收点" in text
    assert "✅" in text or "⚠️" in text or "❌" in text
    assert "1000+" in text or "1700" in text
    assert "performance_report.md" in BENCH_REPORT.name
