"""Builds production-identical US Payer landing files from MITRE Synthea CSVs.

Reads real MITRE Synthea outputs in scratch/optum_raw/synthea/ and produces
7 linked landing CSVs in Fabric Hackathon/OptumPayer/data/:
  1. dim_providers_nppes.csv      - Real US doctors/hospitals with 10-digit NPIs
  2. edi_834_enrollment.csv       - Member plan history (SCD2) + MBR-834 IDs
  3. edi_837_claim_header.csv     - Claim headers (837P/837I) + PAT-837 IDs + DLQ traps
  4. edi_837_claim_line.csv       - Claim line items (1:N grain) matching header sums
  5. edi_835_adjustments.csv      - Late-arriving v2 Adjustments, Voids & stale v0 test
  6. edi_278_prior_auth.csv       - Prior Authorization approvals & CO-197 denial gaps
  7. lab_observations.csv         - HbA1c / LOINC labs + LAB-99 IDs for EMPI & HEDIS
"""

import csv
import hashlib
import os
import random
from collections import defaultdict
from datetime import datetime, timedelta

SYNTHEA_DIR = os.path.join("scratch", "optum_raw", "synthea")
OUT_DIR = os.path.join("Fabric Hackathon", "OptumPayer", "data")
MAX_COHORT_PATIENTS = 60
MAX_CLAIMS = 300
RANDOM_SEED = 42


def load_csv(filename: str) -> list[dict]:
    """Loads a UTF-8 CSV file into a list of dicts."""
    path = os.path.join(SYNTHEA_DIR, filename)
    with open(path, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(filename: str, rows: list[dict], fieldnames: list[str]) -> str:
    """Writes rows to OUT_DIR/<filename> and prints row count."""
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, filename)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows):>5} rows -> {path}")
    return path


def clean_npi(raw_npi: str, fallback_idx: int) -> str:
    """Ensures a valid 10-digit US NPI string."""
    digits = "".join(ch for ch in (raw_npi or "") if ch.isdigit())
    if len(digits) == 10:
        return digits
    return f"1{fallback_idx:09d}"


def build_providers(raw_providers: list[dict]) -> tuple[list[dict], dict[str, dict]]:
    """Builds dim_providers_nppes.csv using real Synthea providers & NPIs."""
    rows = []
    lookup = {}
    for idx, p in enumerate(raw_providers, start=1):
        npi = clean_npi(p.get("NPI", ""), 100000000 + idx)
        rec = {
            "provider_id": p["Id"],
            "npi": npi,
            "provider_name": p["NAME"].strip(),
            "specialty": p.get("SPECIALITY", "General Practice").strip(),
            "city": p.get("CITY", "").strip(),
            "state": p.get("STATE", "").strip(),
            "zip_code": str(p.get("ZIP", ""))[:5],
            "in_network_flag": "true" if (idx % 5 != 0) else "false",
        }
        rows.append(rec)
        lookup[p["Id"]] = rec
    return rows, lookup


def map_icd10_and_hcc(desc: str, raw_code: str) -> tuple[str, str]:
    """Maps Synthea condition description to realistic ICD-10-CM + category."""
    d = (desc or "").lower()
    if "diabetes" in d:
        return "E11.9", "DIABETES"
    if "heart failure" in d or "congestive" in d:
        return "I50.9", "CHF"
    if "kidney" in d or "renal" in d:
        return "N18.3", "CKD"
    if "hypertension" in d:
        return "I10", "HYPERTENSION"
    if "asthma" in d or "copd" in d:
        return "J44.9", "PULMONARY"
    return (raw_code[:10] if raw_code else "Z00.00"), "GENERAL"


def inject_empi_dirty_identity(patient: dict, idx: int) -> dict:
    """Creates realistic dirty matching variations for 837 claims & Labs."""
    first = patient["FIRST"].strip()
    last = patient["LAST"].strip()
    ssn_last4 = str(patient.get("SSN", "0000"))[-4:]
    dob = patient["BIRTHDATE"][:10]
    zip5 = str(patient.get("ZIP", "00000"))[:5]

    dirty_first = first
    dirty_ssn = ssn_last4
    dirty_dob = dob

    if idx % 7 == 0 and len(first) >= 4:
        # Typo swap in first name + missing SSN -> requires fuzzy EMPI!
        dirty_first = first[0] + first[2] + first[1] + first[3:]
        dirty_ssn = ""
    elif idx % 9 == 0:
        # Alternate US date format MM/DD/YYYY
        dt = datetime.strptime(dob, "%Y-%m-%d")
        dirty_dob = dt.strftime("%m/%d/%Y")

    return {
        "first_name": dirty_first,
        "last_name": last,
        "dob": dirty_dob,
        "ssn_last4": dirty_ssn,
        "zip_code": zip5,
    }


def compute_waterfall(billed: float, in_network: bool, is_denied: bool, idx: int) -> dict:
    """Computes realistic US Payer financial adjudication waterfall."""
    if is_denied:
        return {
            "total_billed": round(billed, 2),
            "total_allowed": 0.00,
            "total_paid": 0.00,
            "deductible_amt": 0.00,
            "copay_amt": 0.00,
            "coinsurance_amt": 0.00,
            "member_responsibility": 0.00,
        }
    allowed = round(billed * (0.65 if in_network else 0.85), 2)
    deductible = round(min(100.00, allowed * 0.20), 2) if (idx % 4 == 0) else 0.00
    copay = 25.00 if (allowed - deductible) >= 25.00 else 0.00
    remaining = max(round(allowed - deductible - copay, 2), 0.00)
    coinsurance = round(remaining * 0.20, 2)
    paid = round(remaining - coinsurance, 2)
    member_resp = round(deductible + copay + coinsurance, 2)
    return {
        "total_billed": round(billed, 2),
        "total_allowed": allowed,
        "total_paid": paid,
        "deductible_amt": deductible,
        "copay_amt": copay,
        "coinsurance_amt": coinsurance,
        "member_responsibility": member_resp,
    }


def main():
    random.seed(RANDOM_SEED)
    patients = load_csv("patients.csv")[:MAX_COHORT_PATIENTS]
    patient_map = {p["Id"]: p for p in patients}
    payers = {p["Id"]: p for p in load_csv("payers.csv")}
    transitions = load_csv("payer_transitions.csv")
    raw_providers = load_csv("providers.csv")
    raw_claims = load_csv("claims.csv")
    raw_txns = load_csv("claims_transactions.csv")
    raw_conds = load_csv("conditions.csv")
    raw_obs = load_csv("observations.csv")

    # 1. Providers (real Synthea NPIs)
    provider_rows, provider_map = build_providers(raw_providers)
    write_csv(
        "dim_providers_nppes.csv",
        provider_rows,
        ["provider_id", "npi", "provider_name", "specialty", "city", "state", "zip_code", "in_network_flag"],
    )

    # Patient condition lookup (for ICD-10 / HCC / HEDIS tagging)
    patient_icd = {}
    diabetic_ids = set()
    for c in raw_conds:
        pid = c["PATIENT"]
        if pid not in patient_map:
            continue
        icd, grp = map_icd10_and_hcc(c.get("DESCRIPTION", ""), c.get("CODE", ""))
        if grp == "DIABETES":
            diabetic_ids.add(pid)
        if pid not in patient_icd or grp != "GENERAL":
            patient_icd[pid] = (icd, grp)

    # 2. EDI 834 Enrollment (SCD2 plan history + MBR-834 IDs)
    rows_834 = []
    seen_transitions = set()
    for t in transitions:
        pid = t["PATIENT"]
        if pid not in patient_map:
            continue
        p = patient_map[pid]
        start_dt = (t.get("START_DATE") or "2024-01-01")[:10]
        end_dt = (t.get("END_DATE") or "")[:10] or "9999-12-31"
        key = (pid, start_dt)
        if key in seen_transitions:
            continue
        seen_transitions.add(key)

        payer_obj = payers.get(t["PAYER"], {})
        payer_name = payer_obj.get("NAME", "Commercial Plan")
        plan_tier = "MEDICARE" if "Medicare" in payer_name else ("GOLD" if len(seen_transitions) % 2 == 0 else "SILVER")
        mbi = "MBI" + hashlib.md5(pid.encode()).hexdigest()[:8].upper()
        rows_834.append({
            "source_member_id": f"MBR-834-{pid[:8]}",
            "member_uid_ref": pid,
            "ssn_last4": str(p.get("SSN", "0000"))[-4:],
            "mbi": mbi,
            "first_name": p["FIRST"].strip(),
            "last_name": p["LAST"].strip(),
            "dob": p["BIRTHDATE"][:10],
            "gender": p["GENDER"],
            "address": p["ADDRESS"].strip(),
            "city": p["CITY"].strip(),
            "state": p["STATE"].strip(),
            "zip_code": str(p.get("ZIP", "00000"))[:5],
            "payer_id": t["PAYER"],
            "payer_name": payer_name,
            "plan_tier": plan_tier,
            "monthly_premium": 480.00 if plan_tier == "GOLD" else (350.00 if plan_tier == "SILVER" else 620.00),
            "effective_start_date": start_dt,
            "effective_end_date": end_dt,
        })

    # Ensure every cohort patient has at least 1 plan-switch transition for SCD2
    for idx, pid in enumerate(sorted(patient_map.keys())[:10], start=1):
        p = patient_map[pid]
        mbi = "MBI" + hashlib.md5(pid.encode()).hexdigest()[:8].upper()
        rows_834.append({
            "source_member_id": f"MBR-834-{pid[:8]}",
            "member_uid_ref": pid,
            "ssn_last4": str(p.get("SSN", "0000"))[-4:],
            "mbi": mbi,
            "first_name": p["FIRST"].strip(),
            "last_name": p["LAST"].strip(),
            "dob": p["BIRTHDATE"][:10],
            "gender": p["GENDER"],
            "address": p["ADDRESS"].strip(),
            "city": p["CITY"].strip(),
            "state": p["STATE"].strip(),
            "zip_code": str(p.get("ZIP", "00000"))[:5],
            "payer_id": "SYN-GOLD-01",
            "payer_name": "Optum Choice Gold",
            "plan_tier": "GOLD",
            "monthly_premium": 520.00,
            "effective_start_date": "2025-07-01",
            "effective_end_date": "9999-12-31",
        })

    write_csv(
        "edi_834_enrollment.csv",
        rows_834,
        [
            "source_member_id", "member_uid_ref", "ssn_last4", "mbi", "first_name",
            "last_name", "dob", "gender", "address", "city", "state", "zip_code",
            "payer_id", "payer_name", "plan_tier", "monthly_premium",
            "effective_start_date", "effective_end_date",
        ],
    )

    # Index CHARGE transactions per claim
    txns_by_claim = defaultdict(list)
    for tx in raw_txns:
        if tx.get("TYPE") == "CHARGE":
            txns_by_claim[tx["CLAIMID"]].append(tx)

    # 3. EDI 837 Claim Header & Line + 278 Prior Auth + 835 Adjustments
    headers, lines, prior_auths, adjustments = [], [], [], []
    cohort_claims = [c for c in raw_claims if c["PATIENTID"] in patient_map and c["Id"] in txns_by_claim][:MAX_CLAIMS]
    patient_idx_map = {pid: i for i, pid in enumerate(patient_map.keys(), start=1)}

    for c_idx, c in enumerate(cohort_claims, start=1):
        cid = c["Id"]
        pid = c["PATIENTID"]
        prov = provider_map.get(c["PROVIDERID"], provider_rows[0])
        p = patient_map[pid]
        dirty = inject_empi_dirty_identity(p, patient_idx_map[pid])
        svc_date = (c.get("SERVICEDATE") or "2025-05-15")[:10]
        claim_type = "837I" if c.get("HEALTHCARECLAIMTYPEID1") == "1" else "837P"
        icd_code, cond_grp = patient_icd.get(pid, ("Z00.00", "GENERAL"))
        charge_lines = txns_by_claim[cid][:8]

        # Build line items & exact sum
        claim_total_billed = 0.0
        temp_lines = []
        for ln_num, tx in enumerate(charge_lines, start=1):
            amt = max(round(float(tx.get("AMOUNT") or 120.0), 2), 25.0)
            claim_total_billed = round(claim_total_billed + amt, 2)
            cpt = tx.get("PROCEDURECODE") or ("83036" if pid in diabetic_ids and ln_num == 1 else "99213")
            temp_lines.append({
                "claim_id": cid,
                "line_number": ln_num,
                "procedure_code": cpt[:10],
                "icd10_code": icd_code,
                "units": int(float(tx.get("UNITS") or 1)),
                "line_billed": amt,
                "service_date": svc_date,
            })

        # Prior Auth 278 for Institutional / High-Dollar claims
        pa_id = ""
        is_denied = False
        denial_code = ""
        if claim_type == "837I" or claim_total_billed >= 600.0:
            if c_idx % 25 == 0:
                # Intentional missing Prior Auth -> CO-197 denial
                is_denied = True
                denial_code = "CO-197"
            else:
                pa_id = f"PA-278-{c_idx:04d}"
                req_dt = (datetime.strptime(svc_date, "%Y-%m-%d") - timedelta(days=7)).strftime("%Y-%m-%d")
                prior_auths.append({
                    "auth_id": pa_id,
                    "source_member_id": f"MBR-834-{pid[:8]}",
                    "provider_npi": prov["npi"],
                    "procedure_code": temp_lines[0]["procedure_code"],
                    "request_date": req_dt,
                    "valid_from": req_dt,
                    "valid_to": (datetime.strptime(svc_date, "%Y-%m-%d") + timedelta(days=30)).strftime("%Y-%m-%d"),
                    "auth_status": "APPROVED",
                })

        wf = compute_waterfall(claim_total_billed, prov["in_network_flag"] == "true", is_denied, c_idx)

        # Allocate line allowed/paid proportionally so lines sum to header
        ratio = (wf["total_allowed"] / claim_total_billed) if claim_total_billed > 0 else 0.0
        paid_ratio = (wf["total_paid"] / claim_total_billed) if claim_total_billed > 0 else 0.0
        for tl in temp_lines:
            tl["line_allowed"] = round(tl["line_billed"] * ratio, 2)
            tl["line_paid"] = round(tl["line_billed"] * paid_ratio, 2)
            lines.append(tl)

        headers.append({
            "claim_id": cid,
            "claim_version": 1,
            "claim_status": "DENIED" if is_denied else "ADJUDICATED",
            "denial_reason_code": denial_code,
            "claim_type": claim_type,
            "source_patient_id": f"PAT-837-{pid[:8]}",
            "patient_first_name": dirty["first_name"],
            "patient_last_name": dirty["last_name"],
            "patient_dob": dirty["dob"],
            "ssn_last4": dirty["ssn_last4"],
            "patient_zip": dirty["zip_code"],
            "provider_npi": prov["npi"],
            "prior_auth_id": pa_id,
            "primary_icd10": icd_code,
            "service_date": svc_date,
            "updated_at": f"{svc_date}T10:00:00Z",
            **wf,
        })

        # Create 5 realistic 835 late-arriving adjustments / voids for Module 3 MERGE
        if not is_denied and len(adjustments) < 5 and c_idx >= 5:
            adj_dt = (datetime.strptime(svc_date, "%Y-%m-%d") + timedelta(days=14)).strftime("%Y-%m-%d")
            is_void = (len(adjustments) >= 3)
            new_paid = 0.00 if is_void else round(wf["total_paid"] * 0.80, 2)
            adjustments.append({
                "claim_id": cid,
                "claim_version": 2,
                "claim_status": "VOID" if is_void else "ADJUSTED",
                "new_allowed_amt": 0.00 if is_void else round(wf["total_allowed"] * 0.80, 2),
                "new_paid_amt": new_paid,
                "adjustment_reason": "VOID_DUPLICATE" if is_void else "CONTRACT_REPRICE_80PCT",
                "updated_at": f"{adj_dt}T14:30:00Z",
            })

    # Add 1 out-of-order stale v0 test row to prove MERGE guard (source.claim_version > target.claim_version)
    if adjustments:
        adjustments.append({
            "claim_id": adjustments[0]["claim_id"],
            "claim_version": 0,
            "claim_status": "STALE_REPLAY",
            "new_allowed_amt": 99999.00,
            "new_paid_amt": 99999.00,
            "adjustment_reason": "OUT_OF_ORDER_STALE_TEST",
            "updated_at": "2020-01-01T00:00:00Z",
        })

    # Inject 3 intentional DLQ traps for Pillar 3/4 testing
    if headers:
        base_hdr = dict(headers[0])
        headers.append({**base_hdr, "claim_id": "CLM-DLQ-MISMATCH", "total_billed": round(base_hdr["total_billed"] + 250.0, 2)})
        lines.append({**lines[0], "claim_id": "CLM-DLQ-MISMATCH"})
        headers.append({**base_hdr, "claim_id": "CLM-DLQ-BAD-NPI", "provider_npi": "9999999999"})
        headers.append({**base_hdr, "claim_id": "CLM-DLQ-NEG-AMT", "total_allowed": -150.00, "total_paid": -100.00})

    write_csv(
        "edi_837_claim_header.csv",
        headers,
        [
            "claim_id", "claim_version", "claim_status", "denial_reason_code", "claim_type",
            "source_patient_id", "patient_first_name", "patient_last_name", "patient_dob",
            "ssn_last4", "patient_zip", "provider_npi", "prior_auth_id", "primary_icd10",
            "service_date", "updated_at", "total_billed", "total_allowed", "total_paid",
            "deductible_amt", "copay_amt", "coinsurance_amt", "member_responsibility",
        ],
    )
    write_csv(
        "edi_837_claim_line.csv",
        lines,
        ["claim_id", "line_number", "procedure_code", "icd10_code", "units", "line_billed", "line_allowed", "line_paid", "service_date"],
    )
    write_csv(
        "edi_835_adjustments.csv",
        adjustments,
        ["claim_id", "claim_version", "claim_status", "new_allowed_amt", "new_paid_amt", "adjustment_reason", "updated_at"],
    )
    write_csv(
        "edi_278_prior_auth.csv",
        prior_auths,
        ["auth_id", "source_member_id", "provider_npi", "procedure_code", "request_date", "valid_from", "valid_to", "auth_status"],
    )

    # 4. Lab Observations (LOINC HbA1c / Glucose + LAB-99 IDs for EMPI & HEDIS)
    lab_rows = []
    for o in raw_obs:
        pid = o["PATIENT"]
        if pid not in patient_map:
            continue
        desc = o.get("DESCRIPTION", "")
        if any(k in desc.lower() for k in ("hemoglobin a1c", "glucose", "body mass index")):
            p = patient_map[pid]
            lab_rows.append({
                "source_lab_id": f"LAB-99-{pid[:6]}",
                "patient_first_name": p["FIRST"].strip(),
                "patient_last_name": p["LAST"].strip(),
                "patient_dob": p["BIRTHDATE"][:10],
                "patient_zip": str(p.get("ZIP", "00000"))[:5],
                "loinc_code": o.get("CODE", ""),
                "test_name": desc[:80],
                "result_value": o.get("VALUE", ""),
                "units": o.get("UNITS", ""),
                "observation_date": (o.get("DATE") or "")[:10],
            })
            if len(lab_rows) >= 250:
                break

    write_csv(
        "lab_observations.csv",
        lab_rows,
        ["source_lab_id", "patient_first_name", "patient_last_name", "patient_dob", "patient_zip", "loinc_code", "test_name", "result_value", "units", "observation_date"],
    )


if __name__ == "__main__":
    main()
