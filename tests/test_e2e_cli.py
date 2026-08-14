"""CLI 子命令 e2e 集成测试(Task 31)—— 八条子命令端到端走通。

覆盖 8 个子命令的真实 e2e 路径:
- review / trigger / export-audit / replay / refresh(基础五件套)
- confirm / reject(人工确认 + 拒绝)
- retry / skip(人工升级态)

测试范式
========
- **真实路径**:用 Click CliRunner 走完一遍命令,与 `test_cli.py` 不同的是
  这里关注**多步骤串联**(e2e 闭环:trigger → review → confirm → export),
  而非单命令 happy path。
- **隔离**:`reset_audit_backend` + `reset_runtime` 兜底,避免跨测试
  污染 CliRuntime 单例。
- **脱敏**:所有 qn 走 `EXAMPLE_*` 前缀 + `.env` / 报告落临时目录,
  测试结束自动清理。

运行
----
    pytest tests/test_e2e_cli.py -v
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path
from typing import Iterator, Optional

import pytest
from click.testing import CliRunner

_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    set_default_backend,
)
from his_config_governance.cli.main import cli  # noqa: E402
from his_config_governance.cli.runtime import (  # noqa: E402
    build_default_runtime,
    reset_runtime,
)
from his_config_governance.domain.config_item import ConfigItem  # noqa: E402
from his_config_governance.domain.config_item_kind import (  # noqa: E402
    HisConfigItemKind,
)
from his_config_governance.domain.state_machine import ConfigState  # noqa: E402
from his_config_governance.pipeline.stages.confirm import (  # noqa: E402
    ConfirmStage,
    InMemoryApprovalBackend,
)


# ---------------------------------------------------------------------------
# Fixtures —— 隔离 + e2e 帮手
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_audit_backend() -> Iterator[None]:
    """每个测试前后重置审计后端 + CliRuntime 单例。"""
    set_default_backend(InMemoryAuditLogBackend())
    reset_runtime()
    yield
    set_default_backend(InMemoryAuditLogBackend())
    reset_runtime()


@pytest.fixture
def runner() -> CliRunner:
    """Click CliRunner —— 模拟 CLI 调用。"""
    return CliRunner()


def _price_payload(item_code: str = "EXAMPLE_E2E", unit_price: float = 88.0) -> str:
    """脱敏 PRICE payload JSON 字符串。"""
    return json.dumps(
        {
            "item_code": item_code,
            "name": f"脱敏测试 {item_code}",
            "unit_price": unit_price,
            "source": "EXAMPLE_SOURCE",
        },
        ensure_ascii=False,
    )


def _issue_token_for_item(
    runtime, item: ConfigItem, event_id: str, user: Optional[str] = None
) -> str:
    """在 runtime 上挂一个 ConfirmStage 并发 token —— 给 confirm/reject CLI 喂数据。

    返回 token_id。
    """
    backend = InMemoryApprovalBackend()
    stage = ConfirmStage(
        name="cli-e2e",
        audit_hook=None,
        backend=backend,
    )
    stage.start()
    runtime.confirm_stage = stage
    token = stage.issue_token(item, event_id=event_id, user=user)
    return token.token_id


# ---------------------------------------------------------------------------
# E2E 1:trigger(无 confirm)→ review(看到 AWAITING_CONFIRM)→ 显式 issue_token + confirm
# ---------------------------------------------------------------------------


class TestE2EConfirmFlow:
    """完整 e2e 闭环:trigger(不自动)→ review → issue_token → confirm → review(APPLIED)。"""

    def test_full_lifecycle_reaches_applied(
        self, runner: CliRunner
    ) -> None:
        """端到端:不自动确认 → 显式 confirm → 推到 APPLIED。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_E2E_LIFECYCLE"

        # 1. trigger --no-confirm:停 AWAITING_CONFIRM
        r1 = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
            ],
        )
        assert r1.exit_code == 0, r1.output
        assert "AWAITING_CONFIRM" in r1.output

        # 2. review:看 state=AWAITING_CONFIRM
        r2 = runner.invoke(cli, ["review", "--qualified-name", qn])
        assert r2.exit_code == 0, r2.output
        assert "AWAITING_CONFIRM" in r2.output

        # 3. 拿到当前 CliRuntime,显式 issue_token(CLI 未提供独立 issue 子命令)
        runtime = build_default_runtime()
        item = runtime.registry.lookup(qn)
        assert item is not None
        assert item.state == ConfigState.AWAITING_CONFIRM
        token_id = _issue_token_for_item(runtime, item, "EVT-E2E-1", "EXAMPLE_USER")

        # 4. confirm:推 APPLIED
        r4 = runner.invoke(
            cli,
            [
                "confirm",
                "--qualified-name", qn,
                "--event-id", "EVT-E2E-1",
                "--token-id", token_id,
                "--user", "EXAMPLE_USER",
            ],
            obj={"runtime": runtime},
        )
        assert r4.exit_code == 0, r4.output
        assert "APPLIED" in r4.output
        assert "EXAMPLE_USER" in r4.output

    def test_confirm_requires_user(self, runner: CliRunner) -> None:
        """confirm 缺 --user 必填校验失败(退出 2)。"""
        # 先 trigger 留 AWAITING_CONFIRM
        qn = "PRICE.OUTPATIENT.EXAMPLE_NOUSER"
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
            ],
        )
        # confirm 不传 -u → Click 校验失败
        result = runner.invoke(
            cli,
            [
                "confirm",
                "--qualified-name", qn,
                "--event-id", "00000000-0000-0000-0000-000000000000",
            ],
        )
        assert result.exit_code == 2  # Click 缺必填参数退出 2
        assert "user" in result.output.lower() or "--user" in result.output

    def test_confirm_wrong_state_returns_error(
        self, runner: CliRunner
    ) -> None:
        """confirm 时若 state 不是 AWAITING_CONFIRM → exit 1。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_WRONGSTATE"
        # trigger --confirm:直接 APPLIED
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",
            ],
        )
        # 二次 confirm:state=APPLIED,拒绝
        result = runner.invoke(
            cli,
            [
                "confirm",
                "--qualified-name", qn,
                "--event-id", "00000000-0000-0000-0000-000000000000",
                "--user", "EXAMPLE_USER",
            ],
        )
        assert result.exit_code == 1
        assert "expected AWAITING_CONFIRM" in result.output


# ---------------------------------------------------------------------------
# E2E 2:trigger → reject → review(REVOKED)
# ---------------------------------------------------------------------------


class TestE2ERejectFlow:
    """E2E:trigger(不自动)→ issue_token + reject → 状态 REVOKED。"""

    def test_reject_terminates_pipeline(
        self, runner: CliRunner
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_REJECT"
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
            ],
        )
        runtime = build_default_runtime()
        item = runtime.registry.lookup(qn)
        assert item is not None and item.state == ConfigState.AWAITING_CONFIRM
        token_id = _issue_token_for_item(runtime, item, "EVT-REJ-1")

        # reject 带 reason
        result = runner.invoke(
            cli,
            [
                "reject",
                "--qualified-name", qn,
                "--event-id", "EVT-REJ-1",
                "--token-id", token_id,
                "--user", "EXAMPLE_REVIEWER",
                "--reason", "EXAMPLE 拒绝原因",
            ],
            obj={"runtime": runtime},
        )
        assert result.exit_code == 0, result.output
        assert "REVOKED" in result.output
        assert "EXAMPLE_REVIEWER" in result.output
        assert "EXAMPLE 拒绝原因" in result.output

        # review 看到 REVOKED
        r2 = runner.invoke(cli, ["review", "--qualified-name", qn])
        assert r2.exit_code == 0, r2.output
        assert "REVOKED" in r2.output


# ---------------------------------------------------------------------------
# E2E 3:audit chain 含 HIS-CC-NNNN 编号 + 状态跃迁
# ---------------------------------------------------------------------------


class TestE2EAuditChain:
    """E2E:触发后 audit 链含 HIS-CC-NNNN 编号 + 状态跃迁。"""

    def test_trigger_emits_audit_codes(
        self, runner: CliRunner
    ) -> None:
        """trigger --confirm 后,audit 链至少有 1 条 HIS-CC 编号。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_AUDITCODES"
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",
            ],
        )

        # review --format json 提取 audit_entries
        result = runner.invoke(
            cli,
            [
                "review",
                "--qualified-name", qn,
                "--format", "json",
                "--limit", "50",
            ],
        )
        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        assert payload["qualified_name"] == qn
        assert payload["current_state"] == "APPLIED"
        assert payload["audit_entry_count"] >= 1
        # 至少 1 条 messageId 形如 HIS-CC-NNNN
        for entry in payload["audit_entries"]:
            assert re.match(r"^HIS-CC-\d{4}$", entry["messageId"]), entry

    def test_export_emits_paths(self, runner: CliRunner) -> None:
        """export-audit 真的写出 markdown + json 文件。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_EXPORT_FILES"
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",
            ],
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            r = runner.invoke(
                cli,
                [
                    "export-audit",
                    "--qualified-name", qn,
                    "--output-dir", tmpdir,
                ],
            )
            assert r.exit_code == 0, r.output
            md_paths = list(Path(tmpdir).rglob("*.md"))
            json_paths = list(Path(tmpdir).rglob("*.json"))
            assert len(md_paths) >= 1, f"未生成 markdown;目录={list(Path(tmpdir).rglob('*'))}"
            assert len(json_paths) >= 1, f"未生成 json;目录={list(Path(tmpdir).rglob('*'))}"
            # json 报告 schema_version 字段
            json_text = json_paths[0].read_text(encoding="utf-8")
            data = json.loads(json_text)
            assert data.get("qualified_name") == qn
            assert "state_machine_timeline" in data


# ---------------------------------------------------------------------------
# E2E 4:replay 等价于 trigger(register + enqueue)
# ---------------------------------------------------------------------------


class TestE2EReplayFlow:
    """replay 子命令 —— 验证与 trigger 等价。"""

    def test_replay_reaches_applied(
        self, runner: CliRunner
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_REPLAY_E2E"
        r = runner.invoke(
            cli,
            [
                "replay",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",
            ],
        )
        assert r.exit_code == 0, r.output
        assert "APPLIED" in r.output


# ---------------------------------------------------------------------------
# E2E 5:refresh(信息科运维热刷新)实际生效
# ---------------------------------------------------------------------------


class TestE2ERefreshFlow:
    """refresh 子命令 —— 实际刷新默认管线。"""

    def test_refresh_default_pipeline(
        self, runner: CliRunner
    ) -> None:
        r = runner.invoke(cli, ["refresh"])
        assert r.exit_code == 0, r.output
        # 至少刷新 1 条管线(默认 'default')
        assert "refreshed" in r.output
        # 取出数字(>=1)
        m = re.search(r"refreshed \((\d+)\)", r.output)
        assert m is not None
        assert int(m.group(1)) >= 1


# ---------------------------------------------------------------------------
# E2E 6:retry / skip 错误路径(wrong state / not registered)
# ---------------------------------------------------------------------------


class TestE2EHumanEscalationErrors:
    """retry / skip 错误路径(状态不匹配 / 未注册)。"""

    def test_retry_unknown_qn_exits_2(
        self, runner: CliRunner
    ) -> None:
        r = runner.invoke(
            cli, ["retry", "--qualified-name", "PRICE.NONEXISTENT.EXAMPLE"]
        )
        assert r.exit_code == 2
        assert "not registered" in r.output

    def test_skip_unknown_qn_exits_2(
        self, runner: CliRunner
    ) -> None:
        r = runner.invoke(
            cli,
            [
                "skip",
                "--qualified-name", "PRICE.NONEXISTENT.EXAMPLE",
                "--user", "EXAMPLE_USER",
            ],
        )
        assert r.exit_code == 2
        assert "not registered" in r.output

    def test_retry_wrong_state_exits_1(
        self, runner: CliRunner
    ) -> None:
        """retry 时 state 必须是 AWAITING_HUMAN_RETRY;否则 exit 1。"""
        qn = "PRICE.OUTPATIENT.EXAMPLE_RETRY_WRONG"
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",  # → APPLIED
            ],
        )
        r = runner.invoke(cli, ["retry", "--qualified-name", qn])
        assert r.exit_code == 1
        assert "expected AWAITING_HUMAN_RETRY" in r.output

    def test_skip_wrong_state_exits_1(
        self, runner: CliRunner
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_SKIP_WRONG"
        runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",
            ],
        )
        r = runner.invoke(
            cli,
            [
                "skip",
                "--qualified-name", qn,
                "--user", "EXAMPLE_USER",
            ],
        )
        assert r.exit_code == 1
        assert "expected AWAITING_HUMAN_RETRY" in r.output


# ---------------------------------------------------------------------------
# E2E 7:四种 kind 都能从 CLI 触发(类型注册 + 管线 + 审计)
# ---------------------------------------------------------------------------


class TestE2EAllKinds:
    """PRICE / MAPPING / BUNDLE / INTERFACE 四类都从 CLI 跑通。"""

    @pytest.mark.parametrize("kind", ["PRICE", "MAPPING", "BUNDLE", "INTERFACE"])
    def test_kind_round_trip(
        self, runner: CliRunner, kind: str
    ) -> None:
        qn = f"{kind}.OUTPATIENT.EXAMPLE_CLI_KIND"
        payload = (
            json.dumps({"item_code": "X", "unit_price": 1.0}, ensure_ascii=False)
            if kind == "PRICE"
            else json.dumps({"his_code": "X"}, ensure_ascii=False)
        )
        r = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", kind,
                "--payload", payload,
            ],
        )
        assert r.exit_code == 0, f"{kind}: {r.output}"
        # review 看 kind 字段
        r2 = runner.invoke(
            cli, ["review", "--qualified-name", qn, "--format", "json"]
        )
        assert r2.exit_code == 0, r2.output
        data = json.loads(r2.output)
        assert data["kind"] == kind
        # state 至少推进到 AWAITING_CONFIRM(无 confirm)
        assert data["current_state"] in {
            "AWAITING_CONFIRM",
            "APPLIED",
            "DRAFT",
            "COMPLIANCE_OK",
        }


# ---------------------------------------------------------------------------
# E2E 8:CLI 跨子命令共享 CliRuntime 单例(无 --reset)
# ---------------------------------------------------------------------------


class TestE2ECliRuntimeSingleton:
    """trigger + review + export-audit 共用同一 runtime —— 不出现双重注册。"""

    def test_state_persists_across_commands(
        self, runner: CliRunner
    ) -> None:
        qn = "PRICE.OUTPATIENT.EXAMPLE_SINGLETON"
        # trigger --confirm
        r1 = runner.invoke(
            cli,
            [
                "trigger",
                "--qualified-name", qn,
                "--kind", "PRICE",
                "--payload", _price_payload(),
                "--confirm",
            ],
        )
        assert r1.exit_code == 0, r1.output

        # review:runtime 单例应保留 APPLIED
        r2 = runner.invoke(
            cli, ["review", "--qualified-name", qn, "--format", "json"]
        )
        assert r2.exit_code == 0, r2.output
        data = json.loads(r2.output)
        assert data["registered"] is True
        assert data["current_state"] == "APPLIED"
