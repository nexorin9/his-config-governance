# HIS 配置变更报告 —— DEMO.PRICE.EXAMPLE_LIPID

> 本报告对象:**DEMO.PRICE.EXAMPLE_LIPID**(类型:未知);当前状态:**未知**。

**触发岗位**:信息科可在 ItemRegistry.lookup(<qualified_name>) 反查。**最近一次审计**发生在 2026-08-14T16:45:11.155579+00:00;生成时间见文件 mtime。

**处理流程**:`未跑过治理管线`。**触发原因**:业务触发或周期扫描发现变更;具体 message 详见审计链

## 5W1H

| 项 | 内容 |
| --- | --- |
| **Who(谁)** | 信息科可在 ItemRegistry.lookup(<qualified_name>) 反查 |
| **When(何时)** | first_seen=2026-08-14T16:45:11.154925+00:00; last_seen=2026-08-14T16:45:11.155579+00:00 (生成时间见文件 mtime) |
| **Where(哪个资产)** | qualified_name=`DEMO.PRICE.EXAMPLE_LIPID`; kind=未知; state=未知 |
| **What(变更内容)** | HIS-CC-1101: state_transition -> COMPLIANCE_OK / HIS-CC-1101: state_transition -> IMPACT_OK / HIS-CC-1101: state_transition -> DRYRUN_OK / HIS-CC-1101: state_transition -> AWAITING_CONFIRM / HIS-CC-1101: state_transition -> APPLIED |
| **Why(触发原因)** | 业务触发或周期扫描发现变更;具体 message 详见审计链 |
| **How(处理流程)** | `未跑过治理管线` |

## 状态机轨迹

_无显式 state_transition 审计条目(审计链无 `_push_state` 痕迹)。_

## FFDC 异常结构

_无 FFDC 异常(管线全程通过 / 或审计链不含 FFDC properties)。_

## 影响面摘要

_本次报告未捕获 `HIS-CC-3102` IMPACT_AFFECTED 审计,无可用影响面。_

## 审计链明细

条目数:**5**

| event_id | occurred_at | messageId | severity | message |
| --- | --- | --- | --- | --- |
| `8fe19cdd...` | `2026-08-14T16:45:11.154925+00:00` | `HIS-CC-1101` | `INFO` | state_transition -> COMPLIANCE_OK |
| `4d27e017...` | `2026-08-14T16:45:11.155460+00:00` | `HIS-CC-1101` | `INFO` | state_transition -> IMPACT_OK |
| `a94fbfd2...` | `2026-08-14T16:45:11.155523+00:00` | `HIS-CC-1101` | `INFO` | state_transition -> DRYRUN_OK |
| `424e7bec...` | `2026-08-14T16:45:11.155546+00:00` | `HIS-CC-1101` | `INFO` | state_transition -> AWAITING_CONFIRM |
| `14317b69...` | `2026-08-14T16:45:11.155579+00:00` | `HIS-CC-1101` | `INFO` | state_transition -> APPLIED |

---

_本报告由 `his_config_governance.audit.report.export_audit_package()` 自动装配;可附进医保拒付申诉材料或飞检准备包。_
