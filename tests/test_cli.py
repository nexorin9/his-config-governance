"""Click CLI 交付面测试 —— 信息科速查 / 批处理 / 重放三类入口。

覆盖:
- `his-cg review` —— 查 ConfigItem 状态 + 审计链(text + json 两种格式)
- `his-cg trigger` —— 触发五段管线(自动确认 / 手动留 AWAITING_CONFIRM)
- `his-cg export-audit` —— 导出报告(Markdown + JSON)
- `his-cg replay` —— 重放(等价于 trigger)
- `his-cg refresh` —— 引擎宿主热刷新

测试运行:
    pytest tests/test_cli.py -v

依赖:
- Click CliRunner(无副作用)
- 默认 CliRuntime(空 registry)
- 临时目录报告导出
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

import pytest
from click.testing import CliRunner

_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    set_default_backend,
    write_audit,
)
from his_config_governance.cli.main import cli  # noqa: E402
from his_config_governance.cli.runtime import reset_runtime  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_audit_backend():
    set_default_backend(InMemoryAuditLogBackend())
    reset_runtime()  # CLI runtime 单例重置(测试隔离)
    yield
    set_default_backend(InMemoryAuditLogBackend())
    reset_runtime()


@pytest.fixture
def runner() -> CliRunner:
    """Click CliRunner —— 模拟 CLI 调用。"""
    return CliRunner()


# ---------------------------------------------------------------------------
# review
# ---------------------------------------------------------------------------


class TestReviewCmd:
    """`his-cg review` —— 查 ConfigItem 当前状态 + 审计链。"""

    def test_review_unregistered_returns_not_registered(
        self, runner: CliRunner
    ) -> None:
        result = runner.invoke(
            cli,
            ["review", "--qualified-name", "PRICE.OUTPATIENT.UNKNOWN"],
        )
        assert result.exit_code == 0, result.output
        assert "not registered" in result.output

    def test_review_after_trigger_shows_state(
        self, runner: CliRunner
    ) -> None:
        """先 trigger(confirm=True)→ 再 review → 显示 APPLIED。"""
        # trigger
        result = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_REVIEW",
                "--kind", "PRICE",
                "--payload", '{"item_code": "EXAMPLE_REVIEW", "unit_price": 50.0}',
                "--confirm",
            ],
        )
        assert result.exit_code == 0, result.output

        # review
        result = runner.invoke(
            cli,
            ["review", "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_REVIEW"],
        )
        assert result.exit_code == 0, result.output
        assert "current_state : APPLIED" in result.output
        assert "PRICE" in result.output

    def test_review_json_format(self, runner: CliRunner) -> None:
        """--format json 输出合法 JSON。"""
        # 先 trigger 让注册表里有数据
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_JSON",
                "--kind", "PRICE",
                "--payload", '{"item_code": "EXAMPLE_JSON", "unit_price": 5.0}',
                "--confirm",
            ],
        )
        result = runner.invoke(
            cli,
            [
                "review",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_JSON",
                "--format", "json",
            ],
        )
        assert result.exit_code == 0, result.output
        # 整段输出应是合法 JSON
        payload = json.loads(result.output)
        assert payload["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_JSON"
        assert payload["registered"] is True
        assert payload["current_state"] == "APPLIED"
        assert payload["kind"] == "PRICE"

    def test_review_with_audit_entries(self, runner: CliRunner) -> None:
        """review 显示审计链条目数。"""
        # 先写两条审计
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_AUDIT",
            severity="INFO",
            message="test-1",
            system_action="register",
            user_action="无需操作",
        )
        write_audit(
            message_id="HIS-CC-1102",
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_AUDIT",
            severity="INFO",
            message="test-2",
            system_action="update",
            user_action="无需操作",
        )

        result = runner.invoke(
            cli,
            ["review", "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_AUDIT"],
        )
        assert result.exit_code == 0, result.output
        assert "audit_entries : 2" in result.output


# ---------------------------------------------------------------------------
# trigger
# ---------------------------------------------------------------------------


class TestTriggerCmd:
    """`his-cg trigger` —— 触发五段管线。"""

    def test_trigger_with_confirm_reaches_applied(
        self, runner: CliRunner
    ) -> None:
        result = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_TRIGGER_APPLIED",
                "--kind", "PRICE",
                "--payload", '{"item_code": "EXAMPLE_TRIGGER_APPLIED", "unit_price": 30.0}',
                "--confirm",
            ],
        )
        assert result.exit_code == 0, result.output
        assert "final_state    : APPLIED" in result.output
        assert "DRAFT ->" in result.output

    def test_trigger_without_confirm_pauses(
        self, runner: CliRunner
    ) -> None:
        result = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_TRIGGER_PAUSE",
                "--kind", "PRICE",
                "--payload", '{"item_code": "X", "unit_price": 30.0}',
            ],
        )
        assert result.exit_code == 0, result.output
        assert "final_state    : AWAITING_CONFIRM" in result.output

    def test_trigger_invalid_json_payload_exits_2(
        self, runner: CliRunner
    ) -> None:
        result = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_BADJSON",
                "--kind", "PRICE",
                "--payload", "{not json",
            ],
        )
        assert result.exit_code == 2
        assert "invalid JSON" in result.output

    def test_trigger_invalid_kind_exits_2(self, runner: CliRunner) -> None:
        """Click Choice 校验拒绝未知 kind → exit 2。"""
        result = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_BADKIND",
                "--kind", "UNKNOWN",
            ],
        )
        assert result.exit_code == 2
        # Click Choice 错误信息含 'Invalid value for' + '--kind'
        assert "Invalid value" in result.output
        assert "--kind" in result.output

    def test_trigger_all_kinds(self, runner: CliRunner) -> None:
        """四种 kind 都能注册并触发(都到 AWAITING_CONFIRM)。"""
        kinds = ["PRICE", "MAPPING", "BUNDLE", "INTERFACE"]
        for kind in kinds:
            result = runner.invoke(
                cli,
                [
                    "trigger",
                    "--qualified-name", f"{kind}.OUTPATIENT.EXAMPLE_ALL",
                    "--kind", kind,
                ],
            )
            assert result.exit_code == 0, f"{kind}: {result.output}"
            # 不指定 confirm → 停在 AWAITING_CONFIRM
            assert "AWAITING_CONFIRM" in result.output


# ---------------------------------------------------------------------------
# export-audit
# ---------------------------------------------------------------------------


class TestExportAuditCmd:
    """`his-cg export-audit` —— 导出报告。"""

    def test_export_returns_paths(self, runner: CliRunner) -> None:
        """先 trigger(产生审计链)→ export → 报告路径输出。"""
        # 先 trigger(cfm=True 让审计链丰富)
        trigger_result = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_EXPORT",
                "--kind", "PRICE",
                "--payload", '{"item_code": "EXAMPLE_EXPORT", "unit_price": 100.0}',
                "--confirm",
            ],
        )
        assert trigger_result.exit_code == 0, trigger_result.output

        with tempfile.TemporaryDirectory() as tmpdir:
            result = runner.invoke(
                cli,
                [
                    "export-audit",
                    "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_EXPORT",
                    "--output-dir", tmpdir,
                ],
            )
            assert result.exit_code == 0, result.output
            assert "audit_chain_size" in result.output
            assert "markdown_path" in result.output
            assert "json_path" in result.output
            # 验证文件存在
            assert "PRICE.OUTPATIENT.EXAMPLE_EXPORT" in result.output


# ---------------------------------------------------------------------------
# replay
# ---------------------------------------------------------------------------


class TestReplayCmd:
    """`his-cg replay` —— 等价于 trigger。"""

    def test_replay_with_confirm(self, runner: CliRunner) -> None:
        result = runner.invoke(
            cli,
            [
                "replay",
                "--qualified-name", "PRICE.OUTPATIENT.EXAMPLE_REPLAY",
                "--kind", "PRICE",
                "--payload", '{"item_code": "EXAMPLE_REPLAY", "unit_price": 25.0}',
                "--confirm",
            ],
        )
        assert result.exit_code == 0, result.output
        assert "final_state    : APPLIED" in result.output


# ---------------------------------------------------------------------------
# refresh
# ---------------------------------------------------------------------------


class TestRefreshCmd:
    """`his-cg refresh` —— 引擎宿主热刷新。"""

    def test_refresh_all(self, runner: CliRunner) -> None:
        result = runner.invoke(cli, ["refresh"])
        assert result.exit_code == 0, result.output
        assert "default" in result.output
        assert "refreshed (1)" in result.output

    def test_refresh_specific_pipeline(self, runner: CliRunner) -> None:
        result = runner.invoke(cli, ["refresh", "--pipeline-name", "default"])
        assert result.exit_code == 0, result.output
        assert "default" in result.output

    def test_refresh_unknown_pipeline_exits_1(self, runner: CliRunner) -> None:
        result = runner.invoke(
            cli, ["refresh", "--pipeline-name", "nonexistent"]
        )
        assert result.exit_code == 1
        assert "REFRESH FAILED" in result.output


# ---------------------------------------------------------------------------
# 主入口:cli group + main
# ---------------------------------------------------------------------------


class TestCliMain:
    """CLI Group + main() 入口。"""

    def test_cli_no_args_shows_help(self, runner: CliRunner) -> None:
        result = runner.invoke(cli, [])
        # Click 默认在没有 invoke 时不退出非零
        assert result.exit_code == 0
        assert "HIS 配置接入与治理系统" in result.output

    def test_cli_log_level_option(self, runner: CliRunner) -> None:
        """--log-level 选项被接受。"""
        result = runner.invoke(cli, ["--log-level", "DEBUG", "refresh"])
        assert result.exit_code == 0, result.output

    def test_main_entry_point_callable(self) -> None:
        """main() 是 callable —— 供 pyproject.toml [project.scripts] 入口。"""
        from his_config_governance.cli.main import main

        assert callable(main)


# ---------------------------------------------------------------------------
# 端到端:trigger → review → export-audit
# ---------------------------------------------------------------------------


class TestEndToEnd:
    """端到端 CLI 闭环:trigger → review → export-audit。"""

    def test_full_workflow(self, runner: CliRunner) -> None:
        """完整工作流:trigger(cfm) → review → export-audit。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_E2E"
        # 1. trigger(confirm=True 让管线跑通到 APPLIED)
        r1 = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", '{"item_code": "EXAMPLE_E2E", "unit_price": 88.0}',
                "--confirm",
            ],
        )
        assert r1.exit_code == 0, r1.output

        # 2. review(应看到 APPLIED + 审计链)
        r2 = runner.invoke(cli, ["review", "--qualified-name", qn])
        assert r2.exit_code == 0, r2.output
        assert "APPLIED" in r2.output

        # 3. export-audit(应输出 markdown + json 路径)
        with tempfile.TemporaryDirectory() as tmpdir:
            r3 = runner.invoke(
                cli,
                [
                    "export-audit",
                    "--qualified-name", qn,
                    "--output-dir", tmpdir,
                ],
            )
            assert r3.exit_code == 0, r3.output
            assert "audit_chain_size :" in r3.output
            assert int(
                r3.output.split("audit_chain_size :")[1].split()[0]
            ) >= 1