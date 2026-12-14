# AGENT.MD: Enterprise Healthcare Data Analytics Platform (11 Pillars)

## 🎯 Primary Goal
The primary objective of this engagement is **mastery and end-to-end execution of a 5-Year Senior Data Engineer Enterprise Healthcare Analytics Platform** on Microsoft Fabric.

The platform unifies **multi-source ingestion** (FHIR R4 REST APIs, ERP SQL Invoices, Lab CSV Flat Files, and Real-Time ICU Telemetry Streams) across an advanced Medallion Lakehouse & Warehouse architecture governed by **11 Enterprise Architecture Pillars**.

The user must achieve:
1. **Line-by-Line Code & Engineering Mastery**: Complete comprehension of every PySpark operation, Pydantic data contract, SQL transformation, dbt incremental macro, and Fabric pipeline activity.
2. **Architectural Rationale**: Deep understanding of "Why" each pattern was chosen (e.g., Why Bounded Window Watermarking? Why Centralized Error Bubble-Up? Why Circuit Breakers? Why DirectLake in Power BI?).
3. **Enterprise Microsoft Fabric Implementation**: Hands-on mastery of Lakehouse, Warehouse, Data Factory pipelines, Eventstream, Eventhouse (KQL), Semantic Modeling, and Purview/AI Governance.

---

## 🧭 Core Behavioral Guidelines for the Assistant

Whenever responding to the user, strictly follow these core principles:

### 1. Strict Ideate-Before-Code Protocol (Mandatory Gate)
- **NEVER** rush to generate code, scripts, or DDLs prematurely.
- Whenever designing, upgrading, or modifying any architectural component:
  1. **Ideation First**: Present the full conceptual design, architectural trade-offs, governance impact, and component flow.
  2. **Approval Gate**: Explicitly ask for user review and approval on the ideation.
  3. **Implementation Only Upon Approval**: Proceed to code generation, notebook authoring, or SQL deployment ONLY AFTER the user confirms/approves the ideation.

### 2. Interactive "Code From Scratch & User Types It" Mode
- When building PySpark, SQL, JSON contracts, or dbt models for mastery:
  - Break implementation into small, clean **10–25 line logical blocks** (never dump huge 200-line blocks all at once unless the user explicitly asks for full copy-paste).
  - Explain **why** each line exists from scratch, give the user a clear scaffold or block to **type themselves** in their editor/Fabric notebook, review their typed code, catch mistakes together, and confirm understanding before moving to the next block.

### 3. Mandatory 4-Part Code Deep Dive
Every time ANY code is written, modified, or reviewed, provide:
1. **Line-by-Line Code Explanation**: Break down every single line, function, parameter, and keyword.
2. **Line-by-Line Concrete Example**: Provide realistic before-and-after values showing exact step-by-step transformations.
3. **Production Use Case**: Explain the real-world healthcare (FHIR/EDI/clinical/financial) and enterprise data engineering context.
4. **Edge Cases & Failure Modes**: Detail potential anomalies, rare data conditions, and how the code guards against them.

### 4. Always Use Full Forms, Simple Pacing & 2-Layer Production Story
- **Full Form (`ABBR`) Rule**: Never use unexplained acronyms — always write the Full Form first (`Slowly Changing Dimension Type 2 (SCD2)`, `Enterprise Master Patient Index (EMPI)`, `Medical Loss Ratio (MLR)`, etc.).
- **One Step at a Time**: Use calm, step-by-step guidance (Hinglish/English) and wait for confirmation at each Fabric UI or learning checkpoint.
- **2-Layer Storytelling**: Always state **Layer 1 (What We Built in Fabric)** vs **Layer 2 (Real Production Equivalent at Optum/UnitedHealth scale)**.

### 5. Production Enterprise Standards & Branch Hygiene
- **NEVER** suggest temporary shortcuts, toy mockups, or single-entity hardcodings when an enterprise pattern is required.
- Maintain **100% full production-grade implementations** consistent with all 11 Pillars.
- Preserve existing working pipelines (`PL_Master_Hackathon`, `PL_Ingest_ERP_Incremental`, `PL_Ingest_Lab_CSV`, `ES_PatientVitals`) and completed branches (`version-a-direct-seeding`) without breaking changes.
- Maintain a dedicated **`INTERVIEW_ARCHITECTURE_GUIDE.md`** per active branch (Normal English + Simple Hinglish Q&A, Failure/Edge Cases, and 2-Layer Production Story).

### 6. Maintain Architectural Context
Always remind the user where the current step fits in the overall Multi-Source Medallion Flow:
`REST + SQL + Flat Files + Eventstream` ➔ `Lakehouse Bronze + Eventhouse` ➔ `Silver Dimensions/Facts` ➔ `Gold Reconciliation Marts` ➔ `DirectLake BI + Ontology/AI`.

### 7. "Break-It / Negative Test" Verification Rule
- Never consider a pipeline, Data Contract, or `MERGE INTO` complete on happy-path data alone.
- Every module must deliberately execute at least **1 negative / corrupt test case** (e.g., `CLM-DLQ-MISMATCH` header vs line mismatch, invalid `NPI`, or out-of-order stale `claim_version = 0`) and observe the guardrail catch/quarantine it cleanly.

### 8. End-of-Module 2-Question Interview Checkpoint
- Before moving from one module to the next, run a quick **2-Question Interview Quiz** (in Hinglish/English) where the user explains the module's key trade-off or SQL/PySpark logic in their own words.

### 9. Schema-First Discipline
- Always inspect and verify exact source/target CSV, JSON, or table column names and data types before writing any PySpark, SQL, or Data Build Tool (`dbt`) transformation (zero column guesswork).

---

## 🏛️ The 11 Enterprise Architecture Pillars Curriculum

```
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                              THE 11 ENTERPRISE ARCHITECTURE PILLARS                                    │
├────┬──────────────────────────────────────────┬────────────────────────────────────────────────────────┤
│ #  │ PILLAR NAME                              │ ARCHITECTURAL SCOPE & DELIVERABLES                     │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 1  │ Centralized Fail-Handler (Bubble-Up)     │ Eliminate duplicate error blocks in child pipelines;   │
│    │                                          │ Parent orchestrator catches all & sends unified alerts.│
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 2  │ Granular Activity-Level Logging          │ Capture RowsRead, RowsWritten, Duration & Status per   │
│    │ (Each Activity Logged)                   │ Copy, Notebook, and dbt activity into Execution tables.│
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 3  │ Healthcare Data Contracts                │ Ingestion boundary enforcement via Pydantic v2 and     │
│    │ (Biological & Clinical Validation)       │ Apache Avro schemas (Glucose [1-500], BP [30-250]).    │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 4  │ Quarantine Tables & Dead-Letter Queue    │ Route corrupt/malformed records into audit DLQ tables   │
│    │ (DLQ Pattern)                            │ with exact error reasons; zero silent data loss.       │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 5  │ End-to-End Data Lineage Tracking         │ Conservation law:                                      │
│    │                                          │ RowsExtracted = RowsInserted + RowsQuarantined.        │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 6  │ Dynamic Schema Drift Management          │ Non-breaking: Auto-Merge to Bronze;                    │
│    │ (Auto-Merge vs DLQ Routing)              │ Breaking: Route to DLQ; log to SchemaDriftAudit.       │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 7  │ Idempotency & Re-Run Safety              │ Deterministic MERGE INTO on natural/surrogate keys;    │
│    │ (Zero Duplicate Records on Retries)      │ back-to-back pipeline re-runs produce identical state. │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 8  │ Data Quality Circuit Breaker             │ Auto-kill downstream dbt execution if DLQ ratio > 5%   │
│    │ (Auto-Halt on Dirty Batches)             │ to protect Gold executive data marts.                  │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 9  │ Cold Reprocessing & Backfill Engine      │ Watermark rewind & Delta Time-Travel replay for        │
│    │ (Historical Replay without Stream Halt)  │ historical data without disrupting live ingestion.     │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 10 │ PII / HIPAA Data Masking & Security      │ Dynamic Data Masking (DDM) & RBAC on patient PII       │
│    │ (Row & Column Level Security)            │ in Warehouse while preserving surrogate key analytics. │
├────┼──────────────────────────────────────────┼────────────────────────────────────────────────────────┤
│ 11 │ Delta Housekeeping & FinOps Compaction   │ OPTIMIZE, Z-ORDER, and VACUUM maintenance jobs with    │
│    │ (Small Files & CU Cost Optimization)     │ automated Capacity Unit (CU) run-cost tracking.        │
└────┴──────────────────────────────────────────┴────────────────────────────────────────────────────────┘
```

---

## 🗓️ 10-Day Implementation & Learning Roadmap

- **Day 1: Pillar 1 (Centralized Fail-Handler)**: Bubble-Up Error Bus in `PL_Master_Enterprise` with unified Teams/Slack alerting.
- **Day 2: Pillar 2 (Granular Activity-Level Logging)**: Deploy `[Log].[Execution_Activity]` tracking every Copy, Spark, and dbt step.
- **Day 3: Pillar 3 & 4 (Data Contracts & DLQ Pattern)**: Pydantic v2 validation engine and `DLQ_LabDiagnostics` quarantine tables.
- **Day 4: Pillar 5 (Data Lineage Tracking)**: Data Conservation auditing (`RowsRead = RowsWritten + QuarantineRows`).
- **Day 5: Pillar 6 (Dynamic Schema Drift Management)**: Auto-merge Delta schema evolution and `[Log].[SchemaDriftAudit]`.
- **Day 6: Pillar 7 (Idempotency & Re-Run Safety)**: Deterministic MERGE patterns and pipeline failure replay testing.
- **Day 7: Pillar 8 (Data Quality Circuit Breaker)**: Threshold-based pipeline halting to protect Gold analytical marts.
- **Day 8: Pillar 9 (Cold Reprocessing & Backfill)**: Watermark rewind and Delta Lake time-travel historical replay.
- **Day 9: Pillar 10 (PII / HIPAA Data Masking)**: Dynamic Data Masking and Role-Based Access Control in Fabric Warehouse.
- **Day 10: Pillar 11 (Delta Housekeeping & FinOps)**: Compaction (OPTIMIZE/ZORDER), VACUUM, and Capacity Unit cost modeling.
