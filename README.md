# HIS 配置接入与治理系统

> 价格字典、医保对码、套餐、接口等 HIS 配置类资产的接入登记 → 周期/事件监督 → 五阶段顺序治理管线（合规 → 影响 → 对账模拟 → 人工确认 → 回写）→ 审计五要素（messageId / severity / message / systemAction / userAction）→ 飞检 / 医保拒付申诉报告一键导出。

把"改了哪条配置、改动影响谁、有没有人工确认、有没有审计可追"这四件事，变成 HIS 信息科可日频使用的可核对闭环。

## 适用场景 / 目标岗位

| 岗位 | 什么时候用 | 得到什么 |
|------|------------|----------|
| 信息科运维 | HIS 价格 / 对码 / 接口 变更后做配置健康度周期扫描 | 配置项注册台账 + 周期扫描报告 + 五阶段治理管线触发 |
| 物价员 | 修改检查项目 / 药品 / 耗材价表，准备上线 | 合规校验结果 + 影响面分析（受影响的医嘱 / 收费 / 上传次数） + 对账模拟试跑 |
| 医保办申诉岗 | 收到拒付申诉批次号，需要举证配置变更全过程 | 按 qualified_name 导出的审计包（Markdown / JSON / CSV 三种格式）+ 状态机轨迹 + FFDC 异常结构 |
| 药剂 / 护理 / 财务 | 想知道某条价表 / 套餐 改动是否真的落地 | APPLIED / REVOKED 状态的 webhook 通知 + 落地时间戳 |
| 信息科 / 审计 | 等级评审 / 飞行检查准备 | 审计链无 messageId 重复、可按 qualified_name 过滤的完整链 + 报告样例 |

> **表格纪律**：本表只写岗位口语 + 业务时刻 + 可核对产出；REST 路径、HL7 / ASTM、字段名、webhook 参数等一律放到「命令 / API / 配置说明」。

## 能力要点

- **类型化注册**: 价格字典 / 医保对码 / 套餐 / 接口 四类配置按 `qualified_name` 持久稳定键统一注册，跨子系统匹配一致。
- **顺序治理管线**: 一条配置变更触发五阶段顺序管线 — 合规校验 → 影响面分析 → 对账模拟 → 人工确认 → 回写；任一阶段抛异常即停，回写必须人工确认。
- **周期 + 事件双触发**: APScheduler 周期扫描 + in-process / webhook 事件总线；同一 `qualified_name` 在 PROCESSING 状态不重复触发。
- **审计五要素**: 每一条状态跃迁、阶段完成、异常都写入审计码 `HIS-CC-NNNN`，含 messageId / severity / message / systemAction / userAction 五要素；可按 qualified_name 过滤导出。
- **飞检 / 医保拒付申诉报告**: 按 `qualified_name` 一键导出 5W1H + 状态机轨迹 + FFDC 异常 + 影响面摘要，Markdown / JSON / CSV 三种格式，幂等生成。
- **人工确认与状态锁**: AWAITING_CONFIRM 之前一律不触发 apply；并发 confirm 用 token + DB unique constraint 双保险；超时未确认保持等待态。

## 快速开始

```bash
# 1. 安装依赖
cd his-config-governance
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. 复制配置
cp .env.example .env

# 3. 数据库迁移（创建 5 张表）
alembic upgrade head

# 4. 启动 HTTP 服务（含周期监督器）
uvicorn his_config_governance.api.app:app --reload --port 8000

# 5. CLI 速查 / 批处理
his-cg review --kind PRICE
his-cg trigger --qualified-name HIS.PRICE.CT001 --kind PRICE

# 6. 触发一次配置变更（五段管线端到端）
curl -X POST http://127.0.0.1:8000/changes \
  -H "Content-Type: application/json" \
  -d '{"qualified_name":"HIS.PRICE.CT001","kind":"PRICE","payload":{"item_code":"CT001","name":"CT 平扫","unit_price":250.0,"effective_from":"2026-08-01","source":"price-admin"}}'

# 7. 导出审计报告（飞检 / 医保拒付申诉）
curl http://127.0.0.1:8000/report?qualified_name=HIS.PRICE.CT001

# 8. 验证（pytest 全套 + golden 快照对照）
pytest -v
# 可选:单独跑端到端管线集成测试
pytest tests/test_e2e_pipeline.py -v
# 可选:对照测试 —— FFDC 五字段与开放元数据治理框架兼容结构 / 审计链样例 / 报告样例
pytest tests/test_e2e_pipeline.py::TestGoldenFilesExist -v

# 9. 一键复现全流程（cp .env → alembic upgrade → uvicorn 启动 → POST /changes → GET /report → 优雅退出）
bash scripts/demo.sh
```

> 验证步骤包含：HTTP 服务启动 + 周期监督器运行 + 审计写入 + 报告导出；`bash scripts/demo.sh` 一键跑完整闭环，结束时自动拷贝报告到 `docs/screenshots/sample_report.{md,json}`。

## 命令 / API / 配置说明

### CLI 子命令（`his-cg`）

| 子命令 | 用途 | 关键参数 |
|--------|------|----------|
| `review` | 浏览注册中心内的 ConfigItem | `--kind PRICE/MAPPING/BUNDLE/INTERFACE` |
| `trigger` | 手动触发一次配置变更进入五段管线 | `--qualified-name <qn> --kind <kind> --payload-file <json>` |
| `export-audit` | 按 qualified_name 导出审计包 | `--qualified-name <qn> --format md/json/csv --out <path>` |
| `replay` | 重放一条历史事件 | `--event-id <uuid>` |
| `refresh` | 让引擎宿主立即重读最新管线定义 | — |
| `confirm` | 人工确认一条 AWAITING_CONFIRM 的配置变更 | `--qualified-name <qn> --event-id <id> --user <user>` |
| `retry` | 人工重试一条 AWAITING_HUMAN_RETRY 的配置 | `--qualified-name <qn>` |
| `skip` | 放弃一条 AWAITING_HUMAN_RETRY 的配置（→ REVOKED） | `--qualified-name <qn>` |

### REST 路由（FastAPI）

| 方法 | 路径 | 用途 |
|------|------|------|
| POST | `/changes` | 触发一次配置变更进入五段管线 |
| GET | `/audit` | 按 qualified_name 过滤审计链 |
| GET | `/report` | 按 qualified_name 导出报告（md/json/csv） |
| POST | `/changes/{qualified_name}/confirm` | 人工确认一条变更 |
| POST | `/governance/engines/refresh` | 让引擎宿主立即重读最新管线定义 |
| POST | `/webhook/config-change` | 外部系统 webhook 入口 |
| GET | `/healthz` | 健康检查 |
| GET | `/readyz` | 就绪检查（DB + scheduler） |
| GET | `/metrics` | Prometheus 文本格式指标 |

### 环境变量（`.env.example`）

| 变量 | 用途 | 示例 |
|------|------|------|
| `DB_URL` | SQLAlchemy 数据库 URL | `sqlite:///./data/sample/governance.db` |
| `SCHEDULER_INTERVAL_SECONDS` | 周期监督器扫描间隔（秒） | `60` |
| `HIS_BASE_URL` | 真实 HIS 接口基址（占位不实连） | `https://his.example.cn/api/v1` |
| `HIS_TOKEN` | 真实 HIS 接口 token（占位） | `<EXAMPLE_TOKEN>` |
| `MEDICARE_BASE_URL` | 真实医保平台基址（占位） | `https://medicare.example.cn/api/v1` |
| `MEDICARE_TOKEN` | 真实医保平台 token（占位） | `<EXAMPLE_TOKEN>` |
| `WEBHOOK_URL` | APPLIED / REVOKED 通知 webhook | `https://ticket.example.cn/webhook` |
| `WEBHOOK_SECRET` | webhook HMAC 签名密钥 | `<EXAMPLE_SECRET>` |
| `LOG_LEVEL` | 日志级别 | `INFO` |

## 典型场景

### 场景 1：物价员修改一条检查项目价表

物价员在 HIS 后台把 `CT001` 单价从 240 元调到 250 元，触发五段管线：

1. 系统登记到注册中心（`qualified_name=HIS.PRICE.CT001`，`kind=PRICE`）
2. 周期监督器扫描到变更 → 拉起 ConfigChangePipeline
3. compliance 阶段跑价表规则集（`unit_price >= 0`、`effective_from < effective_to`、`source` 必填 等）
4. impact 阶段解析依赖图，给出受影响医嘱 / 收费 / 上传次数计数
5. dryrun 阶段调 stub_client 试拉一次目标系统，与本地 payload 对比，生成 diff_summary + rollback_plan
6. confirm 阶段等待物价员在 CLI 敲 `his-cg confirm HIS.PRICE.CT001 --event-id <id> --user price-admin`
7. apply 阶段幂等写入 + 审计五要素（`HIS-CC-NNNN`）落盘 → webhook 通知院内工单系统

### 场景 2：医保办拒付申诉举证

医保办拿到一批拒付申诉批次号，需要举证某条配置变更全过程：

```bash
his-cg export-audit --qualified-name HIS.PRICE.CT001 --format md --out docs/screenshots/sample_report.md
his-cg export-audit --qualified-name HIS.PRICE.CT001 --format json --out docs/screenshots/sample_report.json
his-cg export-audit --qualified-name HIS.PRICE.CT001 --format csv --out docs/screenshots/sample_report.csv
```

报告含 5W1H（who / when / where / what / why / how） + 完整状态机轨迹 + FFDC 异常结构 + 影响面摘要，Markdown 头三段人工可读，JSON / CSV 供机器消费。

### 场景 3：信息科健康扫描

信息科运维在配置变更后跑：

```bash
curl http://127.0.0.1:8000/metrics
```

拿到 pipeline_runs_total / audit_entries_total / in_flight_changes / events_deduplicated_total 四个 Prometheus 文本格式指标，配 Grafana 看趋势；任一指标异常触发飞检材料准备流程。

## 输出样例

> 跑完 `bash scripts/demo.sh` 后,报告会同步落到下面两份样例文件;GitHub 访客可直接点开。

### 性能基准报告（≥1700 条 ConfigItem 全流程）

跑 `python benchmarks/run_benchmark.py` 后会生成：

| 格式 | 路径 | 用途 |
|------|------|------|
| Markdown | [`benchmarks/performance_report.md`](benchmarks/performance_report.md) | 验收点 + 性能指标 + 监督器去重 + 审计链一致性，一页可读 |
| JSON | [`benchmarks/bench_results.json`](benchmarks/bench_results.json) | 机器可读，供 CI / 仪表盘消费 |

**当前基准样例**（1700 条 ConfigItem 全流程跑通）：

- 加载 1700 条（PRICE × 1000 + MAPPING × 500 + INTERFACE × 200）
- 吞吐 ≈ 86,000 条/分钟（验收阈值 ≥ 100）
- 内存峰值 ≈ 8.9 MB（验收阈值 < 500）
- 监督器去重 ratio = 1.0（验收阈值 ≥ 0.95）
- 审计链 8500 条 event_id 全部唯一（无审计丢失）
- 状态机无非法跃迁


| 格式 | 路径 | 用途 |
|------|------|------|
| Markdown | [`docs/screenshots/sample_report.md`](docs/screenshots/sample_report.md) | 飞检员 / 医保办申诉岗一眼可读,头三段含 5W1H 电梯信息 |
| JSON | [`docs/screenshots/sample_report.json`](docs/screenshots/sample_report.json) | 机器可读,供后续报表系统二次加工 |
| CSV(汇总) | [`docs/screenshots/sample_report_summary.csv`](docs/screenshots/sample_report_summary.csv) | 单行总览(qualified_name / state_machine_timeline / 影响面计数 / ffdc_count),Excel 直接打开 |
| CSV(审计链) | [`docs/screenshots/sample_report_audit_chain.csv`](docs/screenshots/sample_report_audit_chain.csv) | 一行一条审计明细(HIS-CC-NNNN / 五要素 / 时间),供 Excel 透视分析 |

**Markdown 报告头三段样例**(完整文件见 [`docs/screenshots/sample_report.md`](docs/screenshots/sample_report.md)):

```markdown
# HIS 配置变更报告 —— DEMO.PRICE.EXAMPLE_LIPID

> 本报告对象:**DEMO.PRICE.EXAMPLE_LIPID**(类型:未知);当前状态:**未知**。

**触发岗位**:信息科可在 ItemRegistry.lookup(<qualified_name>) 反查。**最近一次审计**发生在 2026-08-14T12:36:30.213126+00:00;本次报告生成于 2026-08-14T12:36:30.250298+00:00。

**处理流程**:`未跑过治理管线`。**触发原因**:业务触发或周期扫描发现变更;具体 message 详见审计链

## 5W1H

| 项 | 内容 |
| --- | --- |
| **Who(谁)** | 信息科可在 ItemRegistry.lookup(<qualified_name>) 反查 |
| **When(何时)** | first_seen=2026-08-14T12:36:30.212972+00:00; last_seen=2026-08-14T12:36:30.213126+00:00; generated_at=2026-08-14T12:36:30.250298+00:00 |
| **Where(哪个资产)** | qualified_name=`DEMO.PRICE.EXAMPLE_LIPID`; kind=未知; state=未知 |
| **What(变更内容)** | HIS-CC-1101: state_transition -> COMPLIANCE_OK / HIS-CC-1101: state_transition -> IMPACT_OK / HIS-CC-1101: state_transition -> DRYRUN_OK / HIS-CC-1101: state_transition -> AWAITING_CONFIRM / HIS-CC-1101: state_transition -> APPLIED |
| **Why(触发原因)** | 业务触发或周期扫描发现变更;具体 message 详见审计链 |
| **How(处理流程)** | `未跑过治理管线` |
```

**JSON 报告关键字段**(完整文件见 [`docs/screenshots/sample_report.json`](docs/screenshots/sample_report.json)):

```json
{
  "qualified_name": "DEMO.PRICE.EXAMPLE_LIPID",
  "generated_at": "2026-08-14T12:36:30.250298+00:00",
  "five_w_one_h": { "who": "...", "when": "...", "where": "...", "what": "...", "why": "...", "how": "..." },
  "state_machine_timeline": ["DRAFT", "COMPLIANCE_OK", "IMPACT_OK", "DRYRUN_OK", "AWAITING_CONFIRM", "APPLIED"],
  "ffdc_records": [],
  "audit_chain_size": 5
}
```

**CSV 报告样例片段**(完整文件见 [`docs/screenshots/sample_report_summary.csv`](docs/screenshots/sample_report_summary.csv)):

```csv
qualified_name,report_kind,audit_chain_size,first_seen,last_seen,state_now,impact_count_medical_orders,impact_count_charge_items,impact_count_insurance_uploads,ffdc_count,state_machine_timeline
DEMO.PRICE.EXAMPLE_LIPID,,5,2026-08-14T16:44:13+00:00,2026-08-14T16:44:13+00:00,,0,0,0,0,
```

CSV 文件采用 **UTF-8 BOM + CRLF** 行尾,Excel 双击直接打开不乱码;`audit_chain.csv` 每行一条审计明细,可按 `messageId` / `severity` 透视。

## 架构与数据流

```
┌────────────────────────────────────────────────────────────────────┐
│ 上游配置变更源                                                     │
│  HIS 价格 / 医保对码 / 套餐 / 接口                                  │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ 变更事件
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ 类型注册中心 (item_registry / field_mapping / catalog_target)      │
│  同一 qualified_name 复用；按 kind 分类                             │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ 周期扫描 + 事件触发
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ ConfigChangeAuditor (周期)  +  EventBus (事件)                     │
│  去重 / 重试退避 / 升级人工                                         │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ 拉起 ConfigChangePipeline
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ ConfigChangePipeline.run(item)                                     │
│  ┌────────────┐  ┌────────────┐  ┌────────────�                    │
│  │ compliance │→ │   impact   │→ │   dryrun   │                    │
│  └────────────┘  └────────────┘  └────────────┘                    │
│         │                                                   │       │
│         ▼                                                   ▼       │
│  ┌────────────────────────────────────────────────────────────┐    │
│  │                  ConfirmStage (人工)                        │    │
│  │   AWAITING_CONFIRM 之前一律不 apply；并发互斥               │    │
│  └────────────────────────────┬───────────────────────────────┘    │
│                               ▼                                     │
│  �────────────────────────────────────────────────────────────┐    │
│  │   ApplyStage (幂等写 + 指数退避 + 失败升级)                 │    │
│  └────────────────────────────┬───────────────────────────────┘    │
└───────────────────────────────┼─────────────────────────────────────┘
                                ▼
┌────────────────────────────────────────────────────────────────────┐
│ 审计链 (HisAuditCode + audit_log + tail_guard)                     │
│  HIS-CC-NNNN / 五要素 / 无 messageId 重复 / 孤儿事件被拒            │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ 报告导出
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ Markdown / JSON / CSV 报告 → 飞检 / 医保拒付申诉材料                │
│ Webhook 通知 → 院内工单系统                                         │
└────────────────────────────────────────────────────────────────────┘
```

## 安全与合规边界

- 本系统只做 **配置类资产**（价格 / 对码 / 套餐 / 接口）的接入登记、治理管线、审计与报告导出；**不输出临床诊断 / 治疗建议**，**不直接写病历文书**。
- 真实 HIS / 医保平台接口以 **契约 + 替身（stub_client）+ 真实客户端形状（real_client，raise NotImplementedError）** 提供，本仓库**不实连**任何生产 HIS / 医保系统；替身与契约仅用于开发与测试，**不是**最终集成边界。
- 状态推进到 APPLIED 必须经过人工确认（AWAITING_CONFIRM → APPLIED 由 ConfirmStage 单一入口触发）；审计链不丢失（tail_guard 守护 + 健康端点暴露 in-flight 数量）。
- 不替代院内会签 / 复核流程；价格 / 对码 / 套餐的最终业务责任仍在物价员 / 医保办 / 财务。

## 项目结构

```
his-config-governance/
├── README.md
├── requirements.txt
├── pyproject.toml
├── .env.example
├── .gitignore
├── qrcode.jpg
├── src/
│   └── his_config_governance/
│       ├── __init__.py
│       ├── domain/           # ConfigItem / Kind / State / Errors
│       ├── registry/         # item_registry / field_mapping / catalog_target
│       ├── pipeline/         # ConfigChangePipeline + 5 stages
│       ├── supervisor/       # ConfigChangeAuditor + EventBus + retry
│       ├── audit/            # HisAuditCode + audit_log + report
│       ├── integrations/     # his_rest contracts + stub_client + real_client
│       ├── persistence/      # SQLAlchemy models + Alembic migrations
│       ├── api/              # FastAPI app
│       ├── cli/              # Click CLI
│       ├── observability/    # metrics / health
│       └── notify/           # webhook + in-process subscribers
├── tests/
│   ├── conftest.py
│   └── golden/
├── data/
│   └── sample/
├── docs/
│   └── screenshots/
├── benchmarks/
├── logs/
└── scripts/
    └── demo.sh
```

> 目录树在 Phase 4 后续 task 逐步填充。

## License

MIT

---

## 关注我们

欢迎扫码关注公众号，获取项目更新与交流加群：

![关注我们](qrcode.jpg)