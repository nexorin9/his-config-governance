# HIS Configuration Intake and Governance System

> Intake registration of HIS configuration assets (price dictionaries, insurance code mappings, packages, interfaces) → scheduled/event-driven supervision → five-stage sequential governance pipeline (compliance → impact → dry-run reconciliation → manual confirmation → write-back) → audit five-element model (messageId / severity / message / systemAction / userAction) → one-click export of inspection / insurance-rejection appeal reports.

Turn "which config was changed, who is affected, was there manual confirmation, is it audit-traceable" into a verifiable closed loop that HIS IT staff can use on a daily basis.

## Applicable Scenarios / Target Roles

| Role | When to use | What you get |
|------|-------------|--------------|
| HIS IT operations | Run periodic configuration health scans after HIS price / mapping / interface changes | Configuration item registry ledger + periodic scan report + five-stage governance pipeline trigger |
| Price administrator | Modifying exam items / drug / consumable price lists in preparation for go-live | Compliance validation results + impact analysis (affected orders / charges / upload counts) + dry-run reconciliation simulation |
| Insurance appeals officer | Received an insurance rejection appeal batch and needs to evidence the full configuration change process | Audit package exported by qualified_name (Markdown / JSON / CSV) + state machine trajectory + FFDC exception structure |
| Pharmacy / Nursing / Finance | Wants to know whether a price list / package change really landed | APPLIED / REVOKED webhook notifications + landing timestamps |
| HIS IT / Audit | Preparing for grading review / unannounced inspection | Audit chain with no duplicate messageIds, fully filterable by qualified_name + sample reports |

> **Table discipline**: This table only lists role language + business moment + verifiable output; REST paths, HL7 / ASTM, field names, webhook parameters, etc. all belong in the "Commands / API / Configuration" section.

## Capability Highlights

- **Typed registration**: Four configuration categories (price dictionary / insurance code mapping / package / interface) are uniformly registered with the `qualified_name` persistent stable key, ensuring consistent cross-subsystem matching.
- **Sequential governance pipeline**: A single configuration change triggers a five-stage sequential pipeline — compliance validation → impact analysis → dry-run reconciliation → manual confirmation → write-back; any stage exception halts the flow, and write-back requires manual confirmation.
- **Scheduled + event dual triggers**: APScheduler periodic scans + in-process / webhook event bus; the same `qualified_name` is not re-triggered while in PROCESSING state.
- **Audit five-element model**: Every state transition, stage completion, and exception is written to an audit code `HIS-CC-NNNN`, containing the five elements: messageId / severity / message / systemAction / userAction; filterable and exportable by qualified_name.
- **Inspection / insurance rejection appeal reports**: One-click export of 5W1H + state machine trajectory + FFDC exceptions + impact summary by `qualified_name`, in Markdown / JSON / CSV formats, idempotent generation.
- **Manual confirmation and state lock**: apply is never triggered before AWAITING_CONFIRM; concurrent confirm uses a token + DB unique constraint double safeguard; unconfirmed items after timeout remain in waiting state.

## Quick Start

```bash
# 1. Install dependencies
cd his-config-governance
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Copy configuration
cp .env.example .env

# 3. Database migration (create 5 tables)
alembic upgrade head

# 4. Start the HTTP service (with periodic supervisor)
uvicorn his_config_governance.api.app:app --reload --port 8000

# 5. CLI quick lookup / batch processing
his-cg review --kind PRICE
his-cg trigger --qualified-name HIS.PRICE.CT001 --kind PRICE

# 6. Trigger a configuration change (end-to-end five-stage pipeline)
curl -X POST http://127.0.0.1:8000/changes \
  -H "Content-Type: application/json" \
  -d '{"qualified_name":"HIS.PRICE.CT001","kind":"PRICE","payload":{"item_code":"CT001","name":"CT 平扫","unit_price":250.0,"effective_from":"2026-08-01","source":"price-admin"}}'

# 7. Export audit report (inspection / insurance rejection appeal)
curl http://127.0.0.1:8000/report?qualified_name=HIS.PRICE.CT001

# 8. Verification (full pytest + golden snapshot comparison)
pytest -v
# Optional: run end-to-end pipeline integration tests separately
pytest tests/test_e2e_pipeline.py -v
# Optional: comparison tests — FFDC five fields and open metadata governance framework compatible structure / audit chain samples / report samples
pytest tests/test_e2e_pipeline.py::TestGoldenFilesExist -v

# 9. One-click full-flow reproduction (cp .env → alembic upgrade → uvicorn start → POST /changes → GET /report → graceful exit)
bash scripts/demo.sh
```

> Verification steps include: HTTP service startup + periodic supervisor running + audit writes + report export; `bash scripts/demo.sh` runs the complete closed loop in one go, and automatically copies the report to `docs/screenshots/sample_report.{md,json}` at the end.

## Commands / API / Configuration

### CLI subcommands (`his-cg`)

| Subcommand | Purpose | Key parameters |
|------------|---------|----------------|
| `review` | Browse ConfigItems in the registry | `--kind PRICE/MAPPING/BUNDLE/INTERFACE` |
| `trigger` | Manually trigger a configuration change into the five-stage pipeline | `--qualified-name <qn> --kind <kind> --payload-file <json>` |
| `export-audit` | Export audit package by qualified_name | `--qualified-name <qn> --format md/json/csv --out <path>` |
| `replay` | Replay a historical event | `--event-id <uuid>` |
| `refresh` | Make the engine host immediately re-read the latest pipeline definition | — |
| `confirm` | Manually confirm a configuration change in AWAITING_CONFIRM | `--qualified-name <qn> --event-id <id> --user <user>` |
| `retry` | Manually retry a configuration in AWAITING_HUMAN_RETRY | `--qualified-name <qn>` |
| `skip` | Abandon a configuration in AWAITING_HUMAN_RETRY (→ REVOKED) | `--qualified-name <qn>` |

### REST routes (FastAPI)

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/changes` | Trigger a configuration change into the five-stage pipeline |
| GET | `/audit` | Filter audit chain by qualified_name |
| GET | `/report` | Export report (md/json/csv) by qualified_name |
| POST | `/changes/{qualified_name}/confirm` | Manually confirm a change |
| POST | `/governance/engines/refresh` | Make the engine host immediately re-read the latest pipeline definition |
| POST | `/webhook/config-change` | External system webhook entry |
| GET | `/healthz` | Health check |
| GET | `/readyz` | Readiness check (DB + scheduler) |
| GET | `/metrics` | Prometheus text-format metrics |

### Environment variables (`.env.example`)

| Variable | Purpose | Example |
|----------|---------|---------|
| `DB_URL` | SQLAlchemy database URL | `sqlite:///./data/sample/governance.db` |
| `SCHEDULER_INTERVAL_SECONDS` | Periodic supervisor scan interval (seconds) | `60` |
| `HIS_BASE_URL` | Real HIS interface base URL (placeholder, not actually connected) | `https://his.example.cn/api/v1` |
| `HIS_TOKEN` | Real HIS interface token (placeholder) | `<EXAMPLE_TOKEN>` |
| `MEDICARE_BASE_URL` | Real insurance platform base URL (placeholder) | `https://medicare.example.cn/api/v1` |
| `MEDICARE_TOKEN` | Real insurance platform token (placeholder) | `<EXAMPLE_TOKEN>` |
| `WEBHOOK_URL` | APPLIED / REVOKED notification webhook | `https://ticket.example.cn/webhook` |
| `WEBHOOK_SECRET` | Webhook HMAC signing key | `<EXAMPLE_SECRET>` |
| `LOG_LEVEL` | Log level | `INFO` |

## Typical Scenarios

### Scenario 1: Price administrator modifies an exam item price list

A price administrator adjusts the unit price of `CT001` from 240 yuan to 250 yuan in the HIS backend, triggering the five-stage pipeline:

1. The system registers it in the registry (`qualified_name=HIS.PRICE.CT001`, `kind=PRICE`)
2. The periodic supervisor scans the change → starts ConfigChangePipeline
3. The compliance stage runs the price list rule set (`unit_price >= 0`, `effective_from < effective_to`, `source` required, etc.)
4. The impact stage parses the dependency graph, providing affected orders / charges / upload counts
5. The dryrun stage calls stub_client to test-pull the target system, compares with the local payload, and generates diff_summary + rollback_plan
6. The confirm stage waits for the price administrator to run `his-cg confirm HIS.PRICE.CT001 --event-id <id> --user price-admin` in the CLI
7. The apply stage idempotently writes + writes the audit five elements (`HIS-CC-NNNN`) to disk → webhook notifies the internal ticketing system

### Scenario 2: Insurance office rejection appeal evidence

The insurance office receives a batch of rejection appeal IDs and needs to evidence the full configuration change process for a given item:

```bash
his-cg export-audit --qualified-name HIS.PRICE.CT001 --format md --out docs/screenshots/sample_report.md
his-cg export-audit --qualified-name HIS.PRICE.CT001 --format json --out docs/screenshots/sample_report.json
his-cg export-audit --qualified-name HIS.PRICE.CT001 --format csv --out docs/screenshots/sample_report.csv
```

The report contains 5W1H (who / when / where / what / why / how) + full state machine trajectory + FFDC exception structure + impact summary. The Markdown first three sections are human-readable; JSON / CSV are for machine consumption.

### Scenario 3: HIS IT health scan

After a configuration change, the HIS IT operations staff runs:

```bash
curl http://127.0.0.1:8000/metrics
```

Get four Prometheus text-format metrics: pipeline_runs_total / audit_entries_total / in_flight_changes / events_deduplicated_total. Pair with Grafana for trend visibility; any abnormal metric triggers the inspection material preparation process.

## Output Samples

> After running `bash scripts/demo.sh`, the reports are synchronously written to the following sample files; GitHub visitors can open them directly.

### Performance benchmark report (full pipeline with ≥1700 ConfigItems)

After running `python benchmarks/run_benchmark.py`, the following are generated:

| Format | Path | Purpose |
|--------|------|---------|
| Markdown | [`benchmarks/performance_report.md`](benchmarks/performance_report.md) | Acceptance criteria + performance metrics + supervisor deduplication + audit chain consistency, single-page readable |
| JSON | [`benchmarks/bench_results.json`](benchmarks/bench_results.json) | Machine-readable, for CI / dashboard consumption |

**Current benchmark sample** (full pipeline with 1700 ConfigItems):

- Loaded 1700 items (PRICE × 1000 + MAPPING × 500 + INTERFACE × 200)
- Throughput ≈ 86,000 items/minute (acceptance threshold ≥ 100)
- Memory peak ≈ 8.9 MB (acceptance threshold < 500)
- Supervisor deduplication ratio = 1.0 (acceptance threshold ≥ 0.95)
- Audit chain 8500 event_ids all unique (no audit loss)
- No illegal state machine transitions

| Format | Path | Purpose |
|--------|------|---------|
| Markdown | [`docs/screenshots/sample_report.md`](docs/screenshots/sample_report.md) | Inspection officer / insurance appeals officer readable at a glance, first three sections contain 5W1H elevator info |
| JSON | [`docs/screenshots/sample_report.json`](docs/screenshots/sample_report.json) | Machine-readable, for downstream reporting system secondary processing |
| CSV (summary) | [`docs/screenshots/sample_report_summary.csv`](docs/screenshots/sample_report_summary.csv) | Single-row overview (qualified_name / state_machine_timeline / impact counts / ffdc_count), opens directly in Excel |
| CSV (audit chain) | [`docs/screenshots/sample_report_audit_chain.csv`](docs/screenshots/sample_report_audit_chain.csv) | One row per audit detail (HIS-CC-NNNN / five elements / time), for Excel pivot analysis |

**Markdown report first three sections sample** (full file at [`docs/screenshots/sample_report.md`](docs/screenshots/sample_report.md)):

```markdown
# HIS Configuration Change Report —— DEMO.PRICE.EXAMPLE_LIPID

> Report subject: **DEMO.PRICE.EXAMPLE_LIPID** (type: unknown); current state: **unknown**.

**Triggering role**: HIS IT can look it up via ItemRegistry.lookup(<qualified_name>). **Most recent audit** occurred at 2026-08-14T12:36:30.213126+00:00; this report was generated at 2026-08-14T12:36:30.250298+00:00.

**Processing flow**: `No governance pipeline has been run`. **Trigger reason**: business trigger or periodic scan detected change; specific message see audit chain

## 5W1H

| Item | Content |
| --- | --- |
| **Who** | HIS IT can look it up via ItemRegistry.lookup(<qualified_name>) |
| **When** | first_seen=2026-08-14T12:36:30.212972+00:00; last_seen=2026-08-14T12:36:30.213126+00:00; generated_at=2026-08-14T12:36:30.250298+00:00 |
| **Where (which asset)** | qualified_name=`DEMO.PRICE.EXAMPLE_LIPID`; kind=unknown; state=unknown |
| **What (change content)** | HIS-CC-1101: state_transition -> COMPLIANCE_OK / HIS-CC-1101: state_transition -> IMPACT_OK / HIS-CC-1101: state_transition -> DRYRUN_OK / HIS-CC-1101: state_transition -> AWAITING_CONFIRM / HIS-CC-1101: state_transition -> APPLIED |
| **Why (trigger reason)** | Business trigger or periodic scan detected change; specific message see audit chain |
| **How (processing flow)** | `No governance pipeline has been run` |
```

**JSON report key fields** (full file at [`docs/screenshots/sample_report.json`](docs/screenshots/sample_report.json)):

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

**CSV report sample fragment** (full file at [`docs/screenshots/sample_report_summary.csv`](docs/screenshots/sample_report_summary.csv)):

```csv
qualified_name,report_kind,audit_chain_size,first_seen,last_seen,state_now,impact_count_medical_orders,impact_count_charge_items,impact_count_insurance_uploads,ffdc_count,state_machine_timeline
DEMO.PRICE.EXAMPLE_LIPID,,5,2026-08-14T16:44:13+00:00,2026-08-14T16:44:13+00:00,,0,0,0,0,
```

CSV files use **UTF-8 BOM + CRLF** line endings, double-click to open in Excel without garbled text; `audit_chain.csv` has one row per audit detail, pivotable by `messageId` / `severity`.

## Architecture and Data Flow

```
┌────────────────────────────────────────────────────────────────────┐
│ Upstream configuration change source                               │
│  HIS price / insurance code mapping / package / interface          │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ Change event
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ Typed registry (item_registry / field_mapping / catalog_target)    │
│  Same qualified_name reused; classified by kind                    │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ Periodic scan + event trigger
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ ConfigChangeAuditor (periodic)  +  EventBus (event)                │
│  Deduplication / retry backoff / escalation to human               │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ Starts ConfigChangePipeline
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ ConfigChangePipeline.run(item)                                     │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐                    │
│  │ compliance │→ │   impact   │→ │   dryrun   │                    │
│  └────────────┘  └────────────┘  └────────────┘                    │
│         │                                                   │       │
│         ▼                                                   ▼       │
│  ┌────────────────────────────────────────────────────────────┐    │
│  │                  ConfirmStage (human)                       │    │
│  │   Never apply before AWAITING_CONFIRM; concurrent mutex    │    │
│  └────────────────────────────┬───────────────────────────────┘    │
│                               ▼                                    │
│  ┌────────────────────────────────────────────────────────────┐    │
│  │   ApplyStage (idempotent write + exponential backoff +     │    │
│  │   escalation on failure)                                   │    │
│  └────────────────────────────┬───────────────────────────────┘    │
└───────────────────────────────┼─────────────────────────────────────┘
                                ▼
┌────────────────────────────────────────────────────────────────────┐
│ Audit chain (HisAuditCode + audit_log + tail_guard)                │
│  HIS-CC-NNNN / five elements / no duplicate messageIds / orphans   │
│  rejected                                                        │
└──────────────────────┬─────────────────────────────────────────────┘
                       │ Report export
                       ▼
┌────────────────────────────────────────────────────────────────────┐
│ Markdown / JSON / CSV reports → inspection / insurance rejection   │
│ appeal materials                                                  │
│ Webhook notification → internal ticketing system                   │
└────────────────────────────────────────────────────────────────────┘
```

## Security and Compliance Boundaries

- This system only handles **configuration assets** (price / mapping / package / interface) intake registration, governance pipeline, audit, and report export; it does **not** output clinical diagnosis / treatment recommendations, nor does it **directly write medical record documents**.
- Real HIS / insurance platform interfaces are provided as **contracts + stub clients + real clients (raise NotImplementedError)**; this repository does **not actually connect** to any production HIS / insurance system; stubs and contracts are for development and testing only, and are **not** the final integration boundary.
- State advancement to APPLIED must go through manual confirmation (AWAITING_CONFIRM → APPLIED is triggered solely by the ConfirmStage entry); the audit chain does not lose entries (tail_guard protection + health endpoint exposing in-flight count).
- Does not replace internal joint review / recheck processes; the ultimate business responsibility for price / mapping / package changes remains with the price administrator / insurance office / finance.

## Project Structure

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

> Directory tree is filled incrementally by subsequent Phase 4 tasks.

## License

MIT

---

## Follow Us

Scan the QR code to follow our official account for updates and community access:

![Follow Us](qrcode.jpg)