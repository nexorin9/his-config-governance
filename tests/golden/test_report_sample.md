# HIS 配置变更报告 —— PRICE.OUTPATIENT.ABDOMEN_US

> 本报告对象:**PRICE.OUTPATIENT.ABDOMEN_US**(类型:PRICE);当前状态:**APPLIED**。

**触发岗位**:医保办申诉岗点击确认。**最近一次审计**发生在 2026-08-14T12:10:36.481872+00:00;本次报告生成于 2026-08-14T12:10:36.482302+00:00。

**处理流程**:`DRAFT → COMPLIANCE_OK → IMPACT_OK → DRYRUN_OK → AWAITING_CONFIRM → APPLIED`。**触发原因**:管线在 'compliance rule BLOCKER triggered' 阶段抛 ConfigChangeException(原因码 HIS-CC-2103);详见下方 FFDC 节。

## 5W1H

| 项 | 内容 |
| --- | --- |
| **Who(谁)** | 医保办申诉岗点击确认 |
| **When(何时)** | first_seen=2026-08-14T12:10:36.481546+00:00; last_seen=2026-08-14T12:10:36.481872+00:00; generated_at=2026-08-14T12:10:36.482302+00:00 |
| **Where(哪个资产)** | qualified_name=`PRICE.OUTPATIENT.ABDOMEN_US`; kind=PRICE; state=APPLIED |
| **What(变更内容)** | HIS-CC-1101: ConfigItem 已登记入类型注册中心 / HIS-CC-2103: 合规校验命中 BLOCKER 规则 / HIS-CC-1102: 合规校验通过 / HIS-CC-3102: 检测到受影响项 / HIS-CC-1104: 对账模拟通过 ...(+2 条) |
| **Why(触发原因)** | 管线在 'compliance rule BLOCKER triggered' 阶段抛 ConfigChangeException(原因码 HIS-CC-2103);详见下方 FFDC 节。 |
| **How(处理流程)** | `DRAFT → COMPLIANCE_OK → IMPACT_OK → DRYRUN_OK → AWAITING_CONFIRM → APPLIED` |

## 状态机轨迹

1. `DRAFT`
2. `COMPLIANCE_OK`
3. `IMPACT_OK`
4. `DRYRUN_OK`
5. `AWAITING_CONFIRM`
6. `APPLIED`

## FFDC 异常结构

### FFDC #1 —— his_config_governance.pipeline.stages.ComplianceStage

- **event_id**: `be6f3309-24ea-4fa3-8fbd-882a755c8b20`
- **occurred_at**: `2026-08-14T12:10:36.481717+00:00`
- **messageId**: `HIS-CC-2103`
- **severity**: `BLOCKER`
- **reportedActionDescription**: `compliance rule BLOCKER triggered`
- **reportedCausedBy**: `HIS-CC-2103`
- **relatedProperties**: `item_code`, `rule`
- **caught**: `ValueError: invalid type`

## 影响面摘要

| 子系统 | 受影响计数 |
| --- | --- |
| 医嘱条目 | 1 |
| 收费项 | 2 |
| 医保上传次数 | 2 |

**受影响项(脱敏)**:MEDICAL_ORDER.OUTPATIENT.ABDOMEN_US, CHARGE.ABDOMEN_US.001, CHARGE.ABDOMEN_US.002, INSURANCE_UPLOAD.ABDOMEN_US.2026_08, INSURANCE_UPLOAD.ABDOMEN_US.2026_09

## 审计链明细

条目数:**7**

| event_id | occurred_at | messageId | severity | message |
| --- | --- | --- | --- | --- |
| `0200b06a...` | `2026-08-14T12:10:36.481546+00:00` | `HIS-CC-1101` | `INFO` | ConfigItem 已登记入类型注册中心 |
| `be6f3309...` | `2026-08-14T12:10:36.481717+00:00` | `HIS-CC-2103` | `BLOCKER` | 合规校验命中 BLOCKER 规则 |
| `8742e253...` | `2026-08-14T12:10:36.481816+00:00` | `HIS-CC-1102` | `INFO` | 合规校验通过 |
| `76c751f9...` | `2026-08-14T12:10:36.481829+00:00` | `HIS-CC-3102` | `INFO` | 检测到受影响项 |
| `1d6ba42c...` | `2026-08-14T12:10:36.481848+00:00` | `HIS-CC-1104` | `INFO` | 对账模拟通过 |
| `ec468019...` | `2026-08-14T12:10:36.481858+00:00` | `HIS-CC-1105` | `AUDIT` | 等待人工确认 |
| `34344841...` | `2026-08-14T12:10:36.481872+00:00` | `HIS-CC-5102` | `AUDIT` | 人工确认通过 |

---

_本报告由 `his_config_governance.audit.report.export_audit_package()` 自动装配;可附进医保拒付申诉材料或飞检准备包。_
