"""Click CLI 交付面 —— 信息科速查 / 批处理 / 重放 三类入口。

## 子命令

| 子命令       | 用途                                                       | 对应 HTTP 路径                 |
|--------------|----------------------------------------------------------|--------------------------------|
| `review`     | 查一条 ConfigItem 的当前状态 + 审计链摘要                  | GET /audit                     |
| `trigger`    | 触发一次五段管线(可选自动确认)                            | POST /changes                  |
| `export-audit` | 导出报告(Markdown + JSON 双文件)                         | GET /report                    |
| `replay`     | 重放一条已撤回的 ConfigItem(register → enqueue_pipeline) | POST /changes + 内置 confirm |
| `refresh`    | 引擎宿主热刷新管线                                         | POST /governance/engines/refresh |
| `confirm`    | 人工确认 AWAITING_CONFIRM → APPLIED                        | POST /changes/{qn}/confirm     |
| `reject`     | 人工拒绝 AWAITING_CONFIRM → REVOKED                        | POST /changes/{qn}/reject      |

## 启动入口

`pyproject.toml` 已声明 `[project.scripts] his-cg = "his_config_governance.cli.main:main"`,
可直接 `his-cg review --qualified-name <qn>` 调用。
"""

from __future__ import annotations

import json
import logging
import sys
from typing import Any, Dict, Optional

import click

from his_config_governance.audit.audit_log import tail_audit
from his_config_governance.audit.report import export_audit_package
from his_config_governance.cli.runtime import CliRuntime, build_default_runtime
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.pipeline_connector import (
    PipelineRunResult,
    SequentialConfigChangePipeline,
)
from his_config_governance.pipeline.stages.confirm import ConfirmStage

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Click Group + 子命令
# ---------------------------------------------------------------------------


@click.group(name="his-cg", help="HIS 配置接入与治理系统 CLI", invoke_without_command=True)
@click.option(
    "--log-level",
    default="INFO",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"], case_sensitive=False),
    help="日志级别(默认 INFO)",
)
@click.pass_context
def cli(ctx: click.Context, log_level: str) -> None:
    """CLI 入口组 —— 共享 runtime 实例。

    通过 `ctx.obj` 持有 `CliRuntime`(registry + engine_host + auditor + pipeline);
    第一次子命令调用时按需懒加载,默认走 `build_default_runtime()`。
    """
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    ctx.ensure_object(dict)
    if "runtime" not in ctx.obj:
        ctx.obj["runtime"] = build_default_runtime()
    # 无子命令时打印帮助
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())
        ctx.exit(0)


# ---- review ----------------------------------------------------------------


@cli.command(name="review", help="查一条 ConfigItem 的当前状态 + 审计链摘要")
@click.option(
    "--qualified-name",
    "-qn",
    required=True,
    help="持久 stable id(必填)",
)
@click.option("--limit", "-n", default=10, show_default=True, help="审计链取最近 N 条")
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["text", "json"], case_sensitive=False),
    default="text",
    show_default=True,
    help="输出格式(text 人类可读 / json 机器可读)",
)
@click.pass_context
def review_cmd(
    ctx: click.Context,
    qualified_name: str,
    limit: int,
    output_format: str,
) -> None:
    """查 ConfigItem 当前状态 + 最近 N 条审计。"""
    runtime: CliRuntime = ctx.obj["runtime"]
    item = runtime.registry.lookup(qualified_name)
    entries = tail_audit(limit=limit, qualified_name=qualified_name)

    if output_format == "json":
        payload = {
            "qualified_name": qualified_name,
            "registered": item is not None,
            "current_state": item.state.value if item else None,
            "kind": item.kind.value if item else None,
            "audit_entry_count": len(entries),
            "audit_entries": [
                {
                    "event_id": e.event_id,
                    "messageId": e.messageId,
                    "severity": e.severity,
                    "message": e.message,
                    "occurred_at": e.occurred_at,
                }
                for e in entries
            ],
        }
        click.echo(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        click.echo(f"=== review {qualified_name} ===")
        if item is None:
            click.echo("(not registered in registry)")
        else:
            click.echo(f"current_state : {item.state.value}")
            click.echo(f"kind          : {item.kind.value} ({item.kind.display_name_zh})")
        click.echo(f"audit_entries : {len(entries)}")
        for e in entries:
            click.echo(
                f"  - {e.occurred_at} {e.messageId} [{e.severity}] {e.message}"
            )


# ---- trigger ---------------------------------------------------------------


@cli.command(name="trigger", help="触发一次五段治理管线(可选自动确认)")
@click.option("--qualified-name", "-qn", required=True, help="持久 stable id")
@click.option(
    "--kind",
    required=True,
    type=click.Choice(["PRICE", "MAPPING", "BUNDLE", "INTERFACE"], case_sensitive=False),
    help="资产类型",
)
@click.option(
    "--payload",
    "-p",
    default="{}",
    show_default=True,
    help='业务字段 JSON 字符串(如 \'{"item_code":"X","unit_price":1.0}\')',
)
@click.option(
    "--confirm/--no-confirm",
    default=False,
    show_default=True,
    help="AWAITING_CONFIRM 闸口处是否自动确认(默认不确认,留给人工)",
)
@click.pass_context
def trigger_cmd(
    ctx: click.Context,
    qualified_name: str,
    kind: str,
    payload: str,
    confirm: bool,
) -> None:
    """触发一次五段管线 —— 信息科快速验证 / 物价员调试用。"""
    runtime: CliRuntime = ctx.obj["runtime"]

    try:
        payload_dict = json.loads(payload) if payload.strip() else {}
    except json.JSONDecodeError as exc:
        click.echo(f"ERROR: invalid JSON payload: {exc}", err=True)
        sys.exit(2)

    try:
        kind_enum = HisConfigItemKind(kind.upper())
    except ValueError as exc:
        click.echo(f"ERROR: unknown kind: {kind}", err=True)
        sys.exit(2)

    item = ConfigItem(
        qualified_name=qualified_name,
        kind=kind_enum,
        state=ConfigState.DRAFT,
        payload=payload_dict,
    )
    runtime.registry.register(item)

    # 若 confirm=True,临时注入 confirm_callback
    pipeline = runtime.auditor.pipeline
    original_callback = getattr(pipeline, "_confirm_callback", None)
    if confirm:

        def _auto_confirm(it: ConfigItem) -> bool:  # noqa: ARG001
            return True

        if isinstance(pipeline, SequentialConfigChangePipeline):
            pipeline._confirm_callback = _auto_confirm  # noqa: SLF001

    try:
        result: PipelineRunResult = runtime.auditor.enqueue_pipeline(
            qualified_name, event_id=None
        )
    except ConfigChangeException as exc:
        click.echo(f"PIPELINE FAILED: {exc.to_json()}", err=True)
        sys.exit(1)
    finally:
        # 还原 callback(避免影响后续命令)
        if isinstance(pipeline, SequentialConfigChangePipeline):
            pipeline._confirm_callback = original_callback  # noqa: SLF001

    # 关键:把管线跑完的最新 item 写回注册中心 —— 后续 review 才能看到 APPLIED
    runtime.registry.register(result.item)

    click.echo(f"=== trigger {qualified_name} ===")
    click.echo(f"final_state    : {result.item.state.value}")
    click.echo(f"state_timeline : {' -> '.join(result.state_timeline)}")
    if result.ffdc:
        click.echo(f"ffdc           : {json.dumps(result.ffdc, ensure_ascii=False)}")
    if result.stage_outcomes.get("apply"):
        click.echo(
            f"apply_outcome  : {json.dumps(result.stage_outcomes['apply'], ensure_ascii=False)}"
        )


# ---- export-audit -----------------------------------------------------------


@cli.command(name="export-audit", help="导出飞检/医保拒付申诉报告(Markdown + JSON)")
@click.option("--qualified-name", "-qn", required=True, help="持久 stable id")
@click.option(
    "--output-dir",
    "-o",
    default=None,
    help="输出目录(默认 ./reports/<qn>/)",
)
@click.pass_context
def export_audit_cmd(
    ctx: click.Context,
    qualified_name: str,
    output_dir: Optional[str],
) -> None:
    """导出报告 —— 医保办申诉岗。"""
    runtime: CliRuntime = ctx.obj["runtime"]  # noqa: F841 - 触发 lazy init
    try:
        package = export_audit_package(qualified_name, output_dir=output_dir)
    except ConfigChangeException as exc:
        click.echo(f"REPORT EXPORT FAILED: {exc.to_json()}", err=True)
        sys.exit(1)

    click.echo(f"=== report {qualified_name} ===")
    click.echo(f"generated_at     : {package.generated_at}")
    click.echo(f"audit_chain_size : {package.audit_chain_size}")
    click.echo(f"markdown_path    : {package.markdown_path}")
    click.echo(f"json_path        : {package.json_path}")


# ---- replay -----------------------------------------------------------------


@cli.command(name="replay", help="重放一条已撤回的 ConfigItem(register → enqueue)")
@click.option("--qualified-name", "-qn", required=True, help="持久 stable id")
@click.option(
    "--kind",
    required=True,
    type=click.Choice(["PRICE", "MAPPING", "BUNDLE", "INTERFACE"], case_sensitive=False),
    help="资产类型",
)
@click.option(
    "--payload",
    "-p",
    default="{}",
    show_default=True,
    help="业务字段 JSON 字符串",
)
@click.option(
    "--confirm/--no-confirm",
    default=False,
    show_default=True,
    help="AWAITING_CONFIRM 闸口处是否自动确认",
)
@click.pass_context
def replay_cmd(
    ctx: click.Context,
    qualified_name: str,
    kind: str,
    payload: str,
    confirm: bool,
) -> None:
    """重放一条 ConfigItem —— 等价于先 register + trigger。"""
    ctx.invoke(
        trigger_cmd,
        qualified_name=qualified_name,
        kind=kind,
        payload=payload,
        confirm=confirm,
    )


# ---- refresh ----------------------------------------------------------------


@cli.command(name="refresh", help="引擎宿主热刷新管线(不重启进程)")
@click.option(
    "--pipeline-name",
    "-p",
    default=None,
    help="指定刷新的管线名;留空刷新全部",
)
@click.pass_context
def refresh_cmd(ctx: click.Context, pipeline_name: Optional[str]) -> None:
    """热刷新引擎宿主 —— 信息科运维在不重启进程的前提下热替换管线定义。"""
    runtime: CliRuntime = ctx.obj["runtime"]
    try:
        refreshed = runtime.engine_host.refresh(name=pipeline_name)
    except ConfigChangeException as exc:
        click.echo(f"REFRESH FAILED: {exc.to_json()}", err=True)
        sys.exit(1)

    click.echo(f"=== refresh {runtime.engine_host.server_name} ===")
    click.echo(f"refreshed ({len(refreshed)}): {' '.join(refreshed)}")


# ---- confirm ----------------------------------------------------------------


def _get_or_create_confirm_stage(runtime: CliRuntime) -> ConfirmStage:
    """获取或懒创建 ConfirmStage —— 测试可通过 `runtime.confirm_stage` 注入。

    共享单例的设计:同一 runtime 多命令(review/trigger/confirm)共用同一份
    state,避免 register_pipeline 触发 already_started 错误。
    """
    if not hasattr(runtime, "confirm_stage") or runtime.confirm_stage is None:
        confirm_stage = ConfirmStage(
            name="confirm-cli",
            audit_hook=getattr(runtime, "audit_hook", None),
        )
        confirm_stage.start()
        runtime.confirm_stage = confirm_stage
    return runtime.confirm_stage


@cli.command(name="confirm", help="人工确认 AWAITING_CONFIRM → APPLIED")
@click.option(
    "--qualified-name",
    "-qn",
    required=True,
    help="持久 stable id(必填)",
)
@click.option(
    "--event-id",
    "-e",
    required=True,
    help="关联的事件 id(必填;trigger 返回的 state_timeline 含 AWAITING_CONFIRM 时使用)",
)
@click.option(
    "--token-id",
    "-t",
    default=None,
    help="ConfirmationToken.id(可选;留空则按 event_id 查 backend 自动取)",
)
@click.option(
    "--user",
    "-u",
    required=True,
    help="确认操作者标识(如 price-admin / medicare-admin / info-tech)",
)
@click.pass_context
def confirm_cmd(
    ctx: click.Context,
    qualified_name: str,
    event_id: str,
    token_id: Optional[str],
    user: str,
) -> None:
    """人工确认 —— 把 AWAITING_CONFIRM 状态的 ConfigItem 推到 APPLIED。

    流程:
    1. 从 registry 查 ConfigItem(必须 state == AWAITING_CONFIRM)
    2. 查 backend 找 ConfirmationToken;若 --token-id 留空则自动取
    3. confirm(token) → state 推进 AWAITING_CONFIRM → APPLIED + 写审计
    """
    runtime: CliRuntime = ctx.obj["runtime"]
    item = runtime.registry.lookup(qualified_name)
    if item is None:
        click.echo(f"ERROR: {qualified_name} not registered", err=True)
        sys.exit(2)
    if item.state != ConfigState.AWAITING_CONFIRM:
        click.echo(
            f"ERROR: {qualified_name} state={item.state.value}, expected AWAITING_CONFIRM",
            err=True,
        )
        sys.exit(1)

    stage = _get_or_create_confirm_stage(runtime)

    # 若 --token-id 未传,按 (qn, event_id) 查 backend 取一个
    if token_id is None:
        existing = stage.backend.fetch(qualified_name, event_id)
        if existing is None:
            click.echo(
                f"ERROR: no ConfirmationToken for {qualified_name} event_id={event_id}; "
                f"use 'his-cg trigger --confirm=false' first or supply --token-id",
                err=True,
            )
            sys.exit(2)
        token_id = existing.token_id

    try:
        new_item = stage.confirm(
            item, event_id=event_id, token_id=token_id, user=user
        )
    except ConfigChangeException as exc:
        click.echo(f"CONFIRM FAILED: {exc.to_json()}", err=True)
        sys.exit(1)

    # 关键:把推进后的 item 写回注册中心
    runtime.registry.register(new_item)

    click.echo(f"=== confirm {qualified_name} ===")
    click.echo(f"new_state    : {new_item.state.value}")
    click.echo(f"confirmed_by : {user}")
    click.echo(f"confirmed_at : {stage.last_confirmed_at}")


# ---- reject -----------------------------------------------------------------


@cli.command(name="reject", help="人工拒绝 AWAITING_CONFIRM → REVOKED")
@click.option(
    "--qualified-name",
    "-qn",
    required=True,
    help="持久 stable id(必填)",
)
@click.option(
    "--event-id",
    "-e",
    required=True,
    help="关联的事件 id(必填)",
)
@click.option(
    "--token-id",
    "-t",
    default=None,
    help="ConfirmationToken.id(可选;留空则按 event_id 查 backend 自动取)",
)
@click.option(
    "--user",
    "-u",
    required=True,
    help="拒绝操作者标识",
)
@click.option("--reason", "-r", default=None, help="拒绝原因(可选)")
@click.pass_context
def reject_cmd(
    ctx: click.Context,
    qualified_name: str,
    event_id: str,
    token_id: Optional[str],
    user: str,
    reason: Optional[str],
) -> None:
    """人工拒绝 —— 把 AWAITING_CONFIRM 状态的 ConfigItem 推到 REVOKED。"""
    runtime: CliRuntime = ctx.obj["runtime"]
    item = runtime.registry.lookup(qualified_name)
    if item is None:
        click.echo(f"ERROR: {qualified_name} not registered", err=True)
        sys.exit(2)
    if item.state != ConfigState.AWAITING_CONFIRM:
        click.echo(
            f"ERROR: {qualified_name} state={item.state.value}, expected AWAITING_CONFIRM",
            err=True,
        )
        sys.exit(1)

    stage = _get_or_create_confirm_stage(runtime)

    if token_id is None:
        existing = stage.backend.fetch(qualified_name, event_id)
        if existing is None:
            click.echo(
                f"ERROR: no ConfirmationToken for {qualified_name} event_id={event_id}",
                err=True,
            )
            sys.exit(2)
        token_id = existing.token_id

    try:
        new_item = stage.reject(
            item,
            event_id=event_id,
            token_id=token_id,
            user=user,
            reason=reason,
        )
    except ConfigChangeException as exc:
        click.echo(f"REJECT FAILED: {exc.to_json()}", err=True)
        sys.exit(1)

    runtime.registry.register(new_item)

    click.echo(f"=== reject {qualified_name} ===")
    click.echo(f"new_state  : {new_item.state.value}")
    click.echo(f"rejected_by: {user}")
    if reason:
        click.echo(f"reason     : {reason}")


# ---- retry / skip (人工升级态 CLI) -----------------------------------------


@cli.command(
    name="retry",
    help="人工 retry:把 AWAITING_HUMAN_RETRY 的 ConfigItem 推回 DRAFT 并重跑管线",
)
@click.option(
    "--qualified-name",
    "-qn",
    required=True,
    help="持久 stable id(必填;必须当前 state=AWAITING_HUMAN_RETRY)",
)
@click.pass_context
def retry_cmd(ctx: click.Context, qualified_name: str) -> None:
    """人工介入:把卡在 AWAITING_HUMAN_RETRY 的 ConfigItem 推回 DRAFT 重跑。

    流程:
    1. ConfigItem.state: AWAITING_HUMAN_RETRY → DRAFT
    2. CatalogTarget.state: FAILED → QUEUED(retry_count = 0)
    3. 调 enqueue_pipeline 重新跑五段管线

    适用场景:网络故障已恢复 / 修复后人工触发重试。
    """
    runtime: CliRuntime = ctx.obj["runtime"]
    item = runtime.registry.lookup(qualified_name)
    if item is None:
        click.echo(f"ERROR: {qualified_name} not registered", err=True)
        sys.exit(2)
    if item.state != ConfigState.AWAITING_HUMAN_RETRY:
        click.echo(
            f"ERROR: {qualified_name} state={item.state.value}, "
            f"expected AWAITING_HUMAN_RETRY",
            err=True,
        )
        sys.exit(1)

    try:
        result = runtime.auditor.human_retry(qualified_name)
    except ConfigChangeException as exc:
        click.echo(f"RETRY FAILED: {exc.to_json()}", err=True)
        sys.exit(1)

    if result is None:
        click.echo(
            f"ERROR: {qualified_name} state changed concurrently, "
            f"expected AWAITING_HUMAN_RETRY",
            err=True,
        )
        sys.exit(1)

    # 写回最新 item
    runtime.registry.register(result.item)

    click.echo(f"=== retry {qualified_name} ===")
    click.echo(f"final_state    : {result.item.state.value}")
    click.echo(f"state_timeline : {' -> '.join(result.state_timeline)}")
    if result.ffdc:
        click.echo(f"ffdc           : {json.dumps(result.ffdc, ensure_ascii=False)}")


@cli.command(
    name="skip",
    help="人工 skip:把 AWAITING_HUMAN_RETRY 的 ConfigItem 推 REVOKED 终止",
)
@click.option(
    "--qualified-name",
    "-qn",
    required=True,
    help="持久 stable id(必填;必须当前 state=AWAITING_HUMAN_RETRY)",
)
@click.option(
    "--user",
    "-u",
    required=True,
    help="跳过操作者标识(写入审计;如 info-tech / price-admin)",
)
@click.option(
    "--reason",
    "-r",
    default=None,
    help="跳过原因(可选;会写入审计 properties)",
)
@click.pass_context
def skip_cmd(
    ctx: click.Context,
    qualified_name: str,
    user: str,
    reason: Optional[str],
) -> None:
    """人工介入:把卡在 AWAITING_HUMAN_RETRY 的 ConfigItem 推 REVOKED 终止。

    适用场景:放弃该变更(配置作废 / 已通过其他渠道人工处理)。
    """
    runtime: CliRuntime = ctx.obj["runtime"]
    item = runtime.registry.lookup(qualified_name)
    if item is None:
        click.echo(f"ERROR: {qualified_name} not registered", err=True)
        sys.exit(2)
    if item.state != ConfigState.AWAITING_HUMAN_RETRY:
        click.echo(
            f"ERROR: {qualified_name} state={item.state.value}, "
            f"expected AWAITING_HUMAN_RETRY",
            err=True,
        )
        sys.exit(1)

    new_item = runtime.auditor.human_skip(qualified_name, user=user)
    if new_item is None:
        click.echo(
            f"ERROR: {qualified_name} state changed concurrently, "
            f"expected AWAITING_HUMAN_RETRY",
            err=True,
        )
        sys.exit(1)

    # 写一条 HIS-CC-7002 审计带 user + reason(reason 写入 properties)
    if reason:
        try:
            from his_config_governance.audit.audit_log import write_audit
            from his_config_governance.domain.errors import ErrorCode

            write_audit(
                message_id=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED.message_id,
                qualified_name=qualified_name,
                properties={
                    "action": "human_skip_with_reason",
                    "user": user,
                    "reason": reason,
                },
            )
        except Exception as exc:  # pragma: no cover
            click.echo(f"WARN: failed to write reason audit: {exc}", err=True)

    click.echo(f"=== skip {qualified_name} ===")
    click.echo(f"new_state  : {new_item.state.value}")
    click.echo(f"skipped_by : {user}")
    if reason:
        click.echo(f"reason     : {reason}")


# ---------------------------------------------------------------------------
# main() —— pyproject.toml [project.scripts] 入口
# ---------------------------------------------------------------------------


def main() -> None:
    """CLI 入口函数 —— 供 `his-cg` 命令调用。"""
    cli(obj={})


__all__ = [
    "cli",
    "main",
    "review_cmd",
    "trigger_cmd",
    "export_audit_cmd",
    "replay_cmd",
    "refresh_cmd",
    "confirm_cmd",
    "reject_cmd",
    "retry_cmd",
    "skip_cmd",
]


if __name__ == "__main__":  # pragma: no cover
    main()