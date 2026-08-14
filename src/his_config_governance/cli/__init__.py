"""CLI 交付面 —— Click 子命令 + 共享运行时。

对外暴露:
- `cli`: Click Group(`his-cg` 命令入口)。
- `main`: pyproject.toml `[project.scripts]` 入口函数。
- 五个子命令:`review_cmd` / `trigger_cmd` / `export_audit_cmd` /
  `replay_cmd` / `refresh_cmd`。
- `CliRuntime` / `build_default_runtime`: CLI 共享运行时容器。
"""

from his_config_governance.cli.main import (
    cli,
    export_audit_cmd,
    main,
    refresh_cmd,
    replay_cmd,
    review_cmd,
    trigger_cmd,
)
from his_config_governance.cli.runtime import CliRuntime, build_default_runtime

__all__ = [
    # 入口
    "cli",
    "main",
    # 子命令
    "review_cmd",
    "trigger_cmd",
    "export_audit_cmd",
    "replay_cmd",
    "refresh_cmd",
    # 运行时容器
    "CliRuntime",
    "build_default_runtime",
]