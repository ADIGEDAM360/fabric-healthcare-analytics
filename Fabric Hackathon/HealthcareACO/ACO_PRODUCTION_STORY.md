# US Healthcare ACO (Payer-Provider) Analytics Platform — Production Story & Architectural Boundaries

> **Project Title (Resume / Portfolio):** *Enterprise US Healthcare Payer-Provider Analytics & Interoperability Lakehouse (`X12 EDI`, `HL7 v2`, `FHIR R4` on Microsoft Fabric)*

---

## 1. Zero-CSV Multi-Protocol Ingestion Lifecycle (Source-to-Bronze)

In enterprise US healthcare, clinical, clearinghouse, and financial data never arrive as pre-cleaned flat CSVs. Our Fabric Workspace (`US-Healthcare-ACO-Platform`) mirrors 3 authentic production protocols:

| Protocol / Pipeline | Client Production (`Layer 2` Reality) | Our Fabric Platform (`Layer 1`) |
|---|---|---|
| **1. Live REST APIs**<br>`PL_ACO_Ingest_API` | **CMS** National Plan and Provider Enumeration System (**`NPPES`**) API + **CMS-0057 Payer-Provider FHIR `R4` Interoperability API** (`OAuth2` / mTLS paginated JSON bundles landed to Raw Lakehouse). | Calls live `https://npiregistry.cms.hhs.gov/api/?version=2.1&state=MA&limit=100` and live `https://hapi.fhir.org/baseR4/ExplanationOfBenefit?_count=50&_format=json` & `Observation` directly from Fabric into `ACOLh/Files/landing/api/`. |
| **2. OLTP Core Admin (`SqlACO`)**<br>`PL_ACO_Ingest_SQL_Watermark` | **`RIS` Built-in Billing / Payer `Facets` SQL Server OLTP**: Attributed `EDI 834` Member Rosters, `RIS` **`EDI 278`** Prior Authorizations, and downstream **`EDI 835`** Post-Payment Adjustments pulled incrementally via High-Watermark / CDC. | `SqlACO` hosts `[OLTP].[MemberEnrollment_834]`, `[OLTP].[PriorAuth_278]`, and `[OLTP].[ClaimAdjustment_835]` with `modified_at` timestamps; Fabric Copy Activity pulls strictly `WHERE modified_at > @last_watermark`. |
| **3. Clearinghouse, Pharmacy & Labs**<br>`PL_ACO_Ingest_Batch_Files` | **Change Healthcare AS2/SFTP Clearinghouse** dropping **Post-Adjudication `X12 837/835` (`CCLF`-style paired `.edi`) envelopes**; Pharmacy Benefit Managers (`PBM`) sending **`NCPDP D.0`** events; Quest/LabCorp sending **`HL7 v2 ORU^R01`** lab feeds. | Genuine `raw_claims_837_batch.edi` (`ISA..IEA` with `1...` NPIs, real `ICD-10-CM`, 5-char `CPT`, `DRG`, **Loop `2320` `COB`**, `LX/SV1`), `pharmacy_ncpdp_claims.jsonl`, and `labs_oru_r01.hl7` parsed natively in Bronze PySpark notebooks! |

---

## 2. Operational Core Engine vs. Analytical Lakehouse Boundary

A Senior Data Engineer separates **synchronous transactional adjudication engines (`Facets` / `Redis`)** from the **analytical Medallion Lakehouse (`ACOLh` / `ACOWH`)**:

### A. Coordination of Benefits (`COB` — Primary-to-Secondary Adjudication)
- **Operational Tier (`Outside Lakehouse`):** When a member has dual coverage (e.g., Commercial Primary under Employer A or the Dependent **Birthday Rule**, plus ACO/Medicare Secondary), the **Operational Adjudication Engine (`Facets`)** resolves fee schedules in real time, reads Primary `EDI 835` `CAS` reason codes (`PR-1`, `PR-2`, `OA-23`), enforces the **Non-Duplication Rule**, and emits **`X12` Loop `2320` (`SBR*P`, `AMT*D` Prior Payer Paid)**.
- **Analytical Platform (`Inside Bronze -> Silver -> Gold`):**
  1. Our Bronze `X12` parser extracts **Loop `2320` (`SBR*P`, `AMT*D`, `CAS*OA*23`)** (`secondary_payer_id` + `prior_payer_paid`).
  2. Silver/Gold computes **`cob_savings_amt`** and **`net_plan_liability`** so Medical Loss Ratio (`MLR`) never double-counts money paid by the primary payer.
  3. Data Quality / `FWA` catches **`CLM-COB-OVERPAY`** whenever `prior_payer_paid + total_paid > total_allowed` (`Non-Duplication Violation`).

### B. Real-Time Year-to-Date (`YTD`) Out-of-Pocket Maximum (`OOPM`) Accumulator
- **Operational Tier (`Outside Lakehouse`):** Medical (`837`), Pharmacy (`NCPDP`), and ancillary claims hit a shared Benefit Year (`Jan 1 – Dec 31`) accumulator (`$3,000` `OOPM`) within milliseconds. Synchronous cross-channel locking and void-recalculation belong in an **OLTP / In-Memory Store (`Redis` + `Facets` Accumulator Service)** — not batch PySpark.
- **Analytical Platform (`Gold Regulatory Audit Mart` in `ACOWH`):**
  Reconstructs running prior `YTD` balance chronologically across clean claims via SQL Window Functions:
  ```sql
  SUM(member_responsibility) OVER (
      PARTITION BY member_sk, YEAR(service_date)
      ORDER BY service_date, claim_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
  )
  ```
  Flags **`OVERCHARGE_AUDIT_ALERT`** and computes **`excess_member_refund_due`** whenever cumulative charges exceed the plan's `$3,000` `annual_oopm_limit` (verified with `CLM-OOPM-01` + `CLM-OOPM-02-OVER`).

---

## 3. Career & Client Positioning (Softlink International, Pune — Zero Loopholes)

1. **Client Archetype (Under `HIPAA` / Vendor `NDA`):** US **Multi-Chain Radiology/Diagnostic (`RIS` with built-in Billing + `PACS`) Network** participating in **Accountable Care Organization (`ACO`) / Value-Based Care** contracts. Softlink provides the core **`RIS` (Scheduling, Orders + Built-in Billing/RCM) & `PACS`** platform across the multi-chain centers, while partner Payers, Labs, and Pharmacies feed external eligibility/risk files into the unified **Microsoft Fabric Lakehouse**.
2. **Upstream Traceability (Zero Fake Modules — Real Architecture):**
   - **Softlink `RIS` (with built-in Billing/RCM) & `PACS`:** Directly generates imaging orders, **`EDI 278` Prior Authorizations** (MRI/CT/PET), **`X12 837P/837I` Claims**, and reconciles **`EDI 835` Remittances & Denials** (`CO-197`, `CO-29`) — all billing happens natively inside `RIS` (no separate HIS billing system).
   - **Contracted `ACO` / Payer Feeds (`834` + `PBM`):** Partner payers & Pharmacy Benefit Managers (`PBM`) supply attributed **`EDI 834`** member rosters + `PMPM` capitation budgets and **`NCPDP`** pharmacy fills into the Fabric platform for **`MLR`**, **`COB Loop 2320`**, **`OOPM` Audit**, and **`HCC/RAF`** tracking.
   - **Diagnostic Lab Interface Engine:** External lab feeds (**Quest/LabCorp**) stream **`HL7 v2 ORU^R01`** HbA1c/Glucose results (**`HEDIS`** Care Gaps) alongside live **`CMS NPPES`** & **`HAPI FHIR R4`** APIs.
3. **Portfolio Hygiene (`NDA`-Safe Recreation):** Proprietary client schemas stay under Softlink `NDA`; this repository rebuilds the exact enterprise architecture using HIPAA-safe Synthea (`^[12]` `NPI` normalization, authentic `ICD-10-CM` & `5`-char `CPT/HCPCS`), live `CMS NPPES`, and live `HAPI FHIR R4` on Microsoft Fabric (`ACOLh`, `ACOWH`, `SqlACO`).
