"""Generates 100% production-faithful, ZERO-CSV US Healthcare ACO (Payer-Provider) sources.

Reads MITRE Synthea data in scratch/optum_raw/synthea/ and produces real multi-protocol
landing artifacts under Fabric Hackathon/HealthcareACO/sources/:
  1. edi_x12/raw_claims_837_batch.edi         - Authentic ANSI X12 837P/837I CCLF-paired extract
                                                with Luhn-shape 1xxxxxxxxx NPIs, real ICD-10-CM
                                                (HI*ABK/ABF), 5-char CPT/HCPCS (SV1*HC), DRG (HI*DR),
                                                Loop 2320 COB (SBR/AMT*D/CAS*OA*23), YTD OOPM trap,
                                                and all DLQ/FWA/CO-29/PA-breach traps.
  2. pharmacy_pbm/pharmacy_ncpdp_claims.jsonl - Nested NCPDP JSON Lines + unpicked reversals.
  3. labs_hl7/labs_oru_r01.hl7                - Real HL7 v2 ORU^R01 pipe-delimited lab messages.
  4. oltp_sql/seed_aco_oltp.sql               - T-SQL OLTP schema & seed script for SqlACO
                                                (MemberEnrollment_834, PriorAuth_278, ClaimAdjustment_835)
                                                with modified_at high-watermarks & SCD2/v0 traps.
  5. api_contracts/live_api_endpoints.json    - Live REST API metadata for PL_ACO_Ingest_API
                                                (CMS NPPES API v2.1 + HAPI FHIR R4 EOB/Observation).
"""

import csv
import hashlib
import json
import os
import random
import shutil
from collections import defaultdict
from datetime import datetime, timedelta

SYNTHEA_DIR = os.path.join("scratch", "optum_raw", "synthea")
SOURCES_DIR = os.path.join("Fabric Hackathon", "HealthcareACO", "sources")
MAX_COHORT_PATIENTS = 60
MAX_CLAIMS = 300
RANDOM_SEED = 42

FALLBACK_ICD10 = [
    ("M54.5", "MSK"),
    ("R07.9", "CARDIAC_SYMPTOM"),
    ("E78.5", "HYPERLIPIDEMIA"),
    ("J06.9", "PULMONARY"),
    ("K21.9", "GI"),
    ("F41.1", "BEHAVIORAL"),
    ("G43.9", "NEURO"),
    ("Z00.00", "PREVENTIVE"),
]

VALID_CPT_CATALOG = ["99213", "99214", "99215", "80053", "83036", "71046", "93000", "36415", "99284"]


def load_csv(filename: str) -> list[dict]:
    """Loads a UTF-8 Synthea CSV file into a list of dicts."""
    path = os.path.join(SYNTHEA_DIR, filename)
    with open(path, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def clean_x12_text(val: str) -> str:
    """Strips X12 delimiter characters (*, :, ~) from field values."""
    return (val or "").replace("*", " ").replace(":", " ").replace("~", " ").strip()


def clean_hl7_text(val: str) -> str:
    """Strips HL7 delimiter characters (|, ^, ~, &) from field values."""
    return (val or "").replace("|", " ").replace("^", " ").replace("~", " ").replace("&", " ").strip()


def sql_str(val: str | None) -> str:
    """Escapes single quotes for safe T-SQL literal formatting."""
    if val is None or val == "":
        return "NULL"
    escaped = str(val).replace("'", "''")
    return f"N'{escaped}'"


def clean_npi(raw_npi: str, fallback_idx: int) -> str:
    """Ensures a realistic US NPI starting with 1 or 2 (reserving 9999999999 for DLQ trap)."""
    digits = "".join(ch for ch in (raw_npi or "") if ch.isdigit())
    if len(digits) == 10 and digits[0] in ("1", "2"):
        return digits
    return f"1{fallback_idx:09d}"


def map_icd10_and_hcc(desc: str, raw_code: str) -> tuple[str, str]:
    """Maps Synthea condition description/SNOMED to authentic ICD-10-CM + HCC category."""
    d = (desc or "").lower()
    if "diabetes" in d or raw_code in ("44054006", "15777000"):
        return "E11.9", "DIABETES"
    if "heart failure" in d or "congestive" in d or raw_code == "84114007":
        return "I50.9", "CHF"
    if "kidney" in d or "renal" in d or raw_code == "431855005":
        return "N18.3", "CKD"
    if "hypertension" in d or raw_code == "59621000":
        return "I10", "HYPERTENSION"
    if "asthma" in d or "copd" in d or "bronch" in d:
        return "J44.9", "PULMONARY"
    if "coronary" in d or "ischemic" in d or "infarction" in d:
        return "I25.10", "CAD"
    idx = int(hashlib.md5((raw_code or desc or "Z00").encode()).hexdigest()[:4], 16) % len(FALLBACK_ICD10)
    return FALLBACK_ICD10[idx]


def map_cpt_code(raw_proc: str, is_diabetic_first: bool, line_idx: int) -> str:
    """Normalizes Synthea SNOMED procedure IDs into valid 5-character CPT/HCPCS codes."""
    code = (raw_proc or "").strip()
    if len(code) == 5 and (code.isdigit() or (code[0].isalpha() and code[1:].isdigit())):
        return code
    if is_diabetic_first:
        return "83036"
    key = code if code else str(line_idx)
    idx = int(hashlib.md5(key.encode()).hexdigest()[:4], 16) % len(VALID_CPT_CATALOG)
    return VALID_CPT_CATALOG[idx]


def inject_empi_dirty_identity(patient: dict, idx: int) -> dict:
    """Creates realistic dirty matching variations for 837 claims & Labs."""
    first = patient["FIRST"].strip()
    last = patient["LAST"].strip()
    ssn_last4 = str(patient.get("SSN", "0000"))[-4:]
    dob = patient["BIRTHDATE"][:10]
    zip5 = str(patient.get("ZIP", "00000"))[:5]

    dirty_first = first
    dirty_ssn = ssn_last4
    dirty_dob = dob.replace("-", "")

    if idx % 7 == 0 and len(first) >= 4:
        dirty_first = first[0] + first[2] + first[1] + first[3:]
        dirty_ssn = ""
    elif idx % 9 == 0:
        dt = datetime.strptime(dob, "%Y-%m-%d")
        dirty_dob = dt.strftime("%m/%d/%Y")

    return {
        "first_name": clean_x12_text(dirty_first),
        "last_name": clean_x12_text(last),
        "dob": dirty_dob,
        "ssn_last4": dirty_ssn,
        "zip_code": zip5,
        "city": clean_x12_text(patient.get("CITY", "BOSTON")),
        "state": clean_x12_text(patient.get("STATE", "MA"))[:2],
    }


def compute_waterfall(
    billed: float,
    in_network: bool,
    is_denied: bool,
    idx: int,
    prior_payer_paid: float = 0.0,
) -> dict:
    """Computes realistic US Payer/ACO financial adjudication waterfall (with optional COB)."""
    if is_denied:
        return {
            "total_billed": round(billed, 2),
            "total_allowed": 0.00,
            "prior_payer_paid": 0.00,
            "total_paid": 0.00,
            "deductible_amt": 0.00,
            "copay_amt": 0.00,
            "coinsurance_amt": 0.00,
            "member_responsibility": 0.00,
        }
    allowed = round(billed * (0.65 if in_network else 0.85), 2)
    effective_after_cob = max(round(allowed - prior_payer_paid, 2), 0.00)
    deductible = round(min(100.00, effective_after_cob * 0.20), 2) if (idx % 4 == 0 and prior_payer_paid == 0.0) else 0.00
    copay = 25.00 if (effective_after_cob - deductible) >= 25.00 else 0.00
    remaining = max(round(effective_after_cob - deductible - copay, 2), 0.00)
    coinsurance = round(remaining * 0.20, 2)
    paid = round(remaining - coinsurance, 2)
    member_resp = round(deductible + copay + coinsurance, 2)
    return {
        "total_billed": round(billed, 2),
        "total_allowed": allowed,
        "prior_payer_paid": round(prior_payer_paid, 2),
        "total_paid": paid,
        "deductible_amt": deductible,
        "copay_amt": copay,
        "coinsurance_amt": coinsurance,
        "member_responsibility": member_resp,
    }


def make_ndc11(raw_code: str, drug_name: str) -> str:
    """Generates deterministic 11-digit NDC string (5-4-2) from RxNorm/name."""
    digits = "".join(c for c in hashlib.md5(f"{raw_code}:{drug_name}".encode()).hexdigest() if c.isdigit())
    padded = (digits + "01234567890")[:11]
    return f"{padded[:5]}-{padded[5:9]}-{padded[9:11]}"


def build_x12_claim_transaction(tx_ctrl: int, rec: dict) -> list[str]:
    """Builds a valid ST..SE ANSI X12 837P or 837I CCLF-paired transaction for one claim."""
    is_inst = rec["claim_type"] == "837I"
    impl_ref = "005010X223A2" if is_inst else "005010X222A1"
    ctrl_str = f"{tx_ctrl:04d}"
    svc_d8 = rec["service_date"].replace("-", "")
    recv_d8 = rec["received_date"].replace("-", "")

    segs = [
        f"ST*837*{ctrl_str}*{impl_ref}~",
        f"BHT*0019*00*{rec['claim_id']}*{svc_d8}*1000*CH~",
        f"NM1*85*2*{rec['provider_name']}*****XX*{rec['provider_npi']}~",
        f"NM1*IL*1*{rec['patient_last_name']}*{rec['patient_first_name']}****MI*{rec['source_patient_id']}~",
        f"N4*{rec['patient_city']}*{rec['patient_state']}*{rec['patient_zip']}~",
        f"DMG*D8*{rec['patient_dob']}*{rec['patient_gender']}~",
    ]
    if rec.get("ssn_last4"):
        segs.append(f"REF*SY*{rec['ssn_last4']}~")

    segs.append(f"CLM*{rec['claim_id']}*{rec['total_billed']:.2f}***11:B:{rec['claim_version']}*Y*A*Y*Y~")
    segs.append(f"DTP*472*D8*{svc_d8}~")
    segs.append(f"DTP*050*D8*{recv_d8}~")
    if rec.get("prior_auth_id"):
        segs.append(f"REF*G1*{rec['prior_auth_id']}~")

    segs.append(f"AMT*B6*{rec['total_allowed']:.2f}~")
    segs.append(f"AMT*EAF*{rec['total_paid']:.2f}~")
    segs.append(f"AMT*F5*{rec['member_responsibility']:.2f}~")
    segs.append(
        f"NTE*ADD*STATUS={rec['claim_status']}|TYPE={rec['claim_type']}|"
        f"DED={rec['deductible_amt']:.2f}|COP={rec['copay_amt']:.2f}|COI={rec['coinsurance_amt']:.2f}~"
    )
    if rec.get("denial_reason_code"):
        grp, rsn = rec["denial_reason_code"].split("-", 1)
        segs.append(f"CAS*{grp}*{rsn}*{rec['total_billed']:.2f}~")

    if rec.get("drg_code"):
        segs.append(f"HI*DR:{rec['drg_code']}~")
    dx_list = rec.get("diagnoses", [])
    if dx_list:
        hi_parts = []
        for idx, (dx_code, _) in enumerate(dx_list[:8]):
            qual = "ABK" if idx == 0 else "ABF"
            hi_parts.append(f"{qual}:{clean_x12_text(dx_code)}")
        segs.append("HI*" + "*".join(hi_parts) + "~")
        segs.append("NTE*LIN*HCC=" + ",".join(h for _, h in dx_list[:8]) + "~")

    if rec.get("secondary_payer_id") or rec.get("prior_payer_paid", 0.0) > 0:
        other_payer = clean_x12_text(rec.get("secondary_payer_id") or "COMMERCIAL-PRI-01")
        segs.append(f"SBR*P*18*{other_payer}******CI~")
        segs.append(f"AMT*D*{rec['prior_payer_paid']:.2f}~")
        segs.append(f"CAS*OA*23*{rec['prior_payer_paid']:.2f}~")

    for ln in rec["lines"]:
        segs.append(f"LX*{ln['line_number']}~")
        segs.append(f"SV1*HC:{clean_x12_text(ln['procedure_code'])}*{ln['line_billed']:.2f}*UN*{ln['units']}***1~")
        segs.append(f"AMT*B6*{ln['line_allowed']:.2f}~")
        segs.append(f"AMT*EAF*{ln['line_paid']:.2f}~")

    seg_count = len(segs) + 1
    segs.append(f"SE*{seg_count}*{ctrl_str}~")
    return segs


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
    raw_meds = load_csv("medications.csv")

    # Remove old OptumPayer working folder cleanly when migrating to HealthcareACO
    old_optum_dir = os.path.join("Fabric Hackathon", "OptumPayer")
    if os.path.isdir(old_optum_dir):
        shutil.rmtree(old_optum_dir)
        print(f"Migrated folder: removed legacy -> {old_optum_dir}")

    provider_rows = []
    provider_map = {}
    for idx, p in enumerate(raw_providers, start=1):
        rec = {
            "provider_id": p["Id"],
            "npi": clean_npi(p.get("NPI", ""), 100000000 + idx),
            "provider_name": clean_x12_text(p["NAME"]),
            "specialty": clean_x12_text(p.get("SPECIALITY", "General Practice")),
            "city": clean_x12_text(p.get("CITY", "")),
            "state": clean_x12_text(p.get("STATE", ""))[:2],
            "zip_code": str(p.get("ZIP", ""))[:5],
            "in_network_flag": (idx % 5 != 0),
        }
        provider_rows.append(rec)
        provider_map[p["Id"]] = rec

    patient_icd = {}
    code_desc_map = {}
    diabetic_ids = set()
    for c in raw_conds:
        pid = c["PATIENT"]
        code_desc_map[c.get("CODE", "")] = c.get("DESCRIPTION", "")
        if pid not in patient_map:
            continue
        icd, grp = map_icd10_and_hcc(c.get("DESCRIPTION", ""), c.get("CODE", ""))
        if grp == "DIABETES":
            diabetic_ids.add(pid)
        if pid not in patient_icd or grp != "GENERAL":
            patient_icd[pid] = (icd, grp)

    # 1. Build 834 Enrollment rows for [OLTP].[MemberEnrollment_834]
    rows_834 = []
    seen_transitions = set()
    base_mod_ts = "2025-07-01T08:00:00"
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
        payer_name = payer_obj.get("NAME", "ACO Commercial Risk Plan")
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
            "annual_oopm_limit": 3000.00,
            "effective_start_date": start_dt,
            "effective_end_date": end_dt,
            "termination_type": "ACTIVE",
            "modified_at": base_mod_ts,
        })

    sample_pids = sorted(patient_map.keys())[:10]
    for idx, pid in enumerate(sample_pids, start=1):
        p = patient_map[pid]
        mbi = "MBI" + hashlib.md5(pid.encode()).hexdigest()[:8].upper()
        common = {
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
            "annual_oopm_limit": 3000.00,
            "modified_at": "2025-07-02T09:30:00",
        }
        if idx == 1:
            rows_834.append({
                **common,
                "payer_id": "ACO-RETRO-01",
                "payer_name": "ACO Risk Silver (Retro-Termed)",
                "plan_tier": "SILVER",
                "monthly_premium": 350.00,
                "effective_start_date": "2024-01-01",
                "effective_end_date": "2024-02-28",
                "termination_type": "RETRO_TERM",
            })
        elif idx == 2:
            rows_834.append({
                **common,
                "payer_id": "ACO-OVERLAP-01",
                "payer_name": "ACO Risk Gold (Overlap Guard Test)",
                "plan_tier": "GOLD",
                "monthly_premium": 520.00,
                "effective_start_date": "2025-06-20",
                "effective_end_date": "9999-12-31",
                "termination_type": "ACTIVE_OVERLAP_TEST",
            })
        else:
            rows_834.append({
                **common,
                "payer_id": "ACO-GOLD-01",
                "payer_name": "ACO Risk Gold",
                "plan_tier": "GOLD",
                "monthly_premium": 520.00,
                "effective_start_date": "2025-07-01",
                "effective_end_date": "9999-12-31",
                "termination_type": "ACTIVE",
            })

    # 2. Build 837 Claims + 278 PA + 835 Adjustments + COB + OOPM Traps
    txns_by_claim = defaultdict(list)
    for tx in raw_txns:
        if tx.get("TYPE") == "CHARGE":
            txns_by_claim[tx["CLAIMID"]].append(tx)

    cohort_claims = [c for c in raw_claims if c["PATIENTID"] in patient_map and c["Id"] in txns_by_claim][:MAX_CLAIMS]
    patient_idx_map = {pid: i for i, pid in enumerate(patient_map.keys(), start=1)}
    drg_catalog = ["470", "291", "193", "638", "871"]

    claim_records = []
    prior_auths = []
    adjustments = []

    for c_idx, c in enumerate(cohort_claims, start=1):
        cid = c["Id"]
        pid = c["PATIENTID"]
        prov = provider_map.get(c["PROVIDERID"], provider_rows[0])
        p = patient_map[pid]
        dirty = inject_empi_dirty_identity(p, patient_idx_map[pid])
        svc_date = (c.get("SERVICEDATE") or "2025-05-15")[:10]
        recv_date = (datetime.strptime(svc_date, "%Y-%m-%d") + timedelta(days=5)).strftime("%Y-%m-%d")
        claim_type = "837I" if c.get("HEALTHCARECLAIMTYPEID1") == "1" else "837P"
        drg_code = drg_catalog[c_idx % len(drg_catalog)] if claim_type == "837I" else ""
        primary_icd, primary_hcc = patient_icd.get(pid, ("Z00.00", "PREVENTIVE"))
        charge_lines = txns_by_claim[cid][:8]

        dx_list = []
        seen_dx = set()
        for seq in range(1, 9):
            raw_dx = (c.get(f"DIAGNOSIS{seq}") or "").strip()
            if raw_dx:
                m_icd, m_hcc = map_icd10_and_hcc(code_desc_map.get(raw_dx, ""), raw_dx)
                if seq == 1 and primary_icd != "Z00.00":
                    m_icd, m_hcc = primary_icd, primary_hcc
                if m_icd not in seen_dx:
                    seen_dx.add(m_icd)
                    dx_list.append((m_icd, m_hcc))
        if not dx_list:
            dx_list.append((primary_icd, primary_hcc))

        claim_total_billed = 0.0
        temp_lines = []
        for ln_num, tx in enumerate(charge_lines, start=1):
            amt = max(round(float(tx.get("AMOUNT") or 120.0), 2), 25.0)
            claim_total_billed = round(claim_total_billed + amt, 2)
            cpt = map_cpt_code(tx.get("PROCEDURECODE", ""), (pid in diabetic_ids and ln_num == 1), ln_num)
            temp_lines.append({
                "line_number": ln_num,
                "procedure_code": cpt,
                "units": int(float(tx.get("UNITS") or 1)),
                "line_billed": amt,
            })

        pa_id = ""
        is_denied = False
        denial_code = ""
        if claim_type == "837I" or claim_total_billed >= 600.0:
            if c_idx % 25 == 0:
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
                    "approved_units": max(sum(t["units"] for t in temp_lines), 2),
                    "request_date": req_dt,
                    "valid_from": req_dt,
                    "valid_to": (datetime.strptime(svc_date, "%Y-%m-%d") + timedelta(days=30)).strftime("%Y-%m-%d"),
                    "auth_status": "APPROVED",
                    "modified_at": f"{req_dt}T11:00:00",
                })

        sec_payer = ""
        prior_payer_paid = 0.0
        if not is_denied and c_idx % 7 == 0:
            sec_payer = "COMMERCIAL-PRI-2320"
            est_allowed = round(claim_total_billed * (0.65 if prov["in_network_flag"] else 0.85), 2)
            prior_payer_paid = round(est_allowed * 0.55, 2)

        wf = compute_waterfall(claim_total_billed, prov["in_network_flag"], is_denied, c_idx, prior_payer_paid)
        ratio = (wf["total_allowed"] / claim_total_billed) if claim_total_billed > 0 else 0.0
        paid_ratio = (wf["total_paid"] / claim_total_billed) if claim_total_billed > 0 else 0.0
        for tl in temp_lines:
            tl["line_allowed"] = round(tl["line_billed"] * ratio, 2)
            tl["line_paid"] = round(tl["line_billed"] * paid_ratio, 2)

        claim_records.append({
            "claim_id": cid,
            "claim_version": 1,
            "claim_status": "DENIED" if is_denied else "ADJUDICATED",
            "denial_reason_code": denial_code,
            "claim_type": claim_type,
            "drg_code": drg_code,
            "secondary_payer_id": sec_payer,
            "source_patient_id": f"PAT-837-{pid[:8]}",
            "patient_first_name": dirty["first_name"],
            "patient_last_name": dirty["last_name"],
            "patient_dob": dirty["dob"],
            "patient_gender": p["GENDER"],
            "ssn_last4": dirty["ssn_last4"],
            "patient_city": dirty["city"],
            "patient_state": dirty["state"],
            "patient_zip": dirty["zip_code"],
            "provider_npi": prov["npi"],
            "provider_name": prov["provider_name"],
            "prior_auth_id": pa_id,
            "diagnoses": dx_list,
            "service_date": svc_date,
            "received_date": recv_date,
            "lines": temp_lines,
            **wf,
        })

        if not is_denied and len(adjustments) < 5 and c_idx >= 5:
            adj_dt = (datetime.strptime(svc_date, "%Y-%m-%d") + timedelta(days=14)).strftime("%Y-%m-%d")
            is_void = (len(adjustments) >= 3)
            adjustments.append({
                "claim_id": cid,
                "claim_version": 2,
                "claim_status": "VOID" if is_void else "ADJUSTED",
                "new_allowed_amt": 0.00 if is_void else round(wf["total_allowed"] * 0.80, 2),
                "new_paid_amt": 0.00 if is_void else round(wf["total_paid"] * 0.80, 2),
                "adjustment_reason": "VOID_DUPLICATE" if is_void else "CONTRACT_REPRICE_80PCT",
                "modified_at": f"{adj_dt}T14:30:00",
            })

    if adjustments:
        adjustments.append({
            "claim_id": adjustments[0]["claim_id"],
            "claim_version": 0,
            "claim_status": "STALE_REPLAY",
            "new_allowed_amt": 99999.00,
            "new_paid_amt": 99999.00,
            "adjustment_reason": "OUT_OF_ORDER_STALE_TEST",
            "modified_at": "2020-01-01T00:00:00",
        })

    if claim_records:
        base = {k: v for k, v in claim_records[0].items() if k not in ("lines", "diagnoses")}
        base_line = dict(claim_records[0]["lines"][0])
        base_dx = list(claim_records[0]["diagnoses"])

        def clone_trap(cid_name: str, overrides: dict, line_overrides: dict | None = None) -> dict:
            rec = {**base, "claim_id": cid_name, "diagnoses": list(base_dx), "prior_payer_paid": 0.0, "secondary_payer_id": "", **overrides}
            ln = {**base_line, **(line_overrides or {})}
            rec["lines"] = [ln]
            return rec

        claim_records.append(clone_trap("CLM-DLQ-MISMATCH", {"total_billed": round(base["total_billed"] + 250.0, 2)}))
        claim_records.append(clone_trap("CLM-DLQ-BAD-NPI", {"provider_npi": "9999999999"}))
        claim_records.append(clone_trap("CLM-DLQ-NEG-AMT", {"total_allowed": -150.00, "total_paid": -100.00}))
        claim_records.append(clone_trap(
            "CLM-DLQ-GENDER-TRAP",
            {"patient_gender": "M", "total_billed": 100.0, "total_allowed": 65.0, "total_paid": 40.0, "deductible_amt": 0.0, "copay_amt": 25.0, "coinsurance_amt": 0.0, "member_responsibility": 25.0},
            {"procedure_code": "59400", "line_billed": 100.0, "line_allowed": 65.0, "line_paid": 40.0},
        ))
        late_recv = (datetime.strptime(base["service_date"], "%Y-%m-%d") + timedelta(days=210)).strftime("%Y-%m-%d")
        claim_records.append(clone_trap(
            "CLM-LATE-CO29",
            {"received_date": late_recv, "claim_status": "DENIED", "denial_reason_code": "CO-29", "total_allowed": 0.0, "total_paid": 0.0, "deductible_amt": 0.0, "copay_amt": 0.0, "coinsurance_amt": 0.0, "member_responsibility": 0.0},
            {"line_allowed": 0.0, "line_paid": 0.0},
        ))
        claim_records.append(clone_trap("CLM-FWA-DUP-001", {}, {}))
        if prior_auths:
            pa0 = prior_auths[0]
            claim_records.append(clone_trap(
                "CLM-PA-UNIT-BREACH",
                {"prior_auth_id": pa0["auth_id"], "total_billed": 100.0, "total_allowed": 65.0, "total_paid": 40.0, "deductible_amt": 0.0, "copay_amt": 25.0, "coinsurance_amt": 0.0, "member_responsibility": 25.0},
                {"units": int(pa0["approved_units"]) + 6, "line_billed": 100.0, "line_allowed": 65.0, "line_paid": 40.0},
            ))
        claim_records.append(clone_trap(
            "CLM-COB-OVERPAY",
            {"secondary_payer_id": "COMMERCIAL-PRI-2320", "total_billed": 800.0, "total_allowed": 500.0, "prior_payer_paid": 400.0, "total_paid": 350.0, "deductible_amt": 0.0, "copay_amt": 0.0, "coinsurance_amt": 0.0, "member_responsibility": 0.0},
            {"line_billed": 800.0, "line_allowed": 500.0, "line_paid": 350.0},
        ))
        oopm_p = patient_map[sample_pids[0]]
        oopm_pat_common = {
            "source_patient_id": f"PAT-837-{sample_pids[0][:8]}",
            "patient_first_name": clean_x12_text(oopm_p["FIRST"]),
            "patient_last_name": clean_x12_text(oopm_p["LAST"]),
            "patient_dob": oopm_p["BIRTHDATE"][:10].replace("-", ""),
            "patient_gender": oopm_p["GENDER"],
            "ssn_last4": str(oopm_p.get("SSN", "0000"))[-4:],
            "patient_city": clean_x12_text(oopm_p.get("CITY", "BOSTON")),
            "patient_state": clean_x12_text(oopm_p.get("STATE", "MA"))[:2],
            "patient_zip": str(oopm_p.get("ZIP", "00000"))[:5],
        }
        claim_records.append(clone_trap(
            "CLM-OOPM-01",
            {**oopm_pat_common, "service_date": "2025-03-10", "received_date": "2025-03-15", "total_billed": 5000.0, "total_allowed": 3250.0, "total_paid": 750.0, "deductible_amt": 1000.0, "copay_amt": 0.0, "coinsurance_amt": 1500.0, "member_responsibility": 2500.0},
            {"line_billed": 5000.0, "line_allowed": 3250.0, "line_paid": 750.0},
        ))
        claim_records.append(clone_trap(
            "CLM-OOPM-02-OVER",
            {**oopm_pat_common, "service_date": "2025-08-18", "received_date": "2025-08-22", "total_billed": 2000.0, "total_allowed": 1300.0, "total_paid": 400.0, "deductible_amt": 0.0, "copay_amt": 0.0, "coinsurance_amt": 900.0, "member_responsibility": 900.0},
            {"line_billed": 2000.0, "line_allowed": 1300.0, "line_paid": 400.0},
        ))
        fwa_npi = provider_rows[0]["npi"]
        fwa_pname = provider_rows[0]["provider_name"]
        for f_idx in range(1, 16):
            claim_records.append(clone_trap(
                f"CLM-FWA-SPIKE-{f_idx:02d}",
                {"provider_npi": fwa_npi, "provider_name": fwa_pname, "service_date": "2025-06-10", "received_date": "2025-06-12", "total_billed": 150.0, "total_allowed": 97.5, "total_paid": 58.0, "deductible_amt": 0.0, "copay_amt": 25.0, "coinsurance_amt": 14.5, "member_responsibility": 39.5},
                {"line_billed": 150.0, "line_allowed": 97.5, "line_paid": 58.0},
            ))

    # Write 1: Authentic ANSI X12 837 file
    edi_dir = os.path.join(SOURCES_DIR, "edi_x12")
    os.makedirs(edi_dir, exist_ok=True)
    edi_path = os.path.join(edi_dir, "raw_claims_837_batch.edi")
    x12_lines = [
        "ISA*00*          *00*          *ZZ*ACOCLEARINGHSE *ZZ*USACOPAYER     *250702*1200*^*00501*000000901*0*P*:~",
        "GS*HC*ACOCLEARINGHSE*USACOPAYER*20250702*1200*901*X*005010X222A1~",
    ]
    for tx_idx, rec in enumerate(claim_records, start=1):
        x12_lines.extend(build_x12_claim_transaction(tx_idx, rec))
    x12_lines.extend([
        f"GE*{len(claim_records)}*901~",
        "IEA*1*000000901~",
    ])
    with open(edi_path, "w", encoding="utf-8") as f:
        f.write("\n".join(x12_lines) + "\n")
    print(f"Wrote {len(claim_records):>5} X12 837 transactions ({len(x12_lines)} segments) -> {edi_path}")

    # Write 2: Pharmacy NCPDP Nested JSON Lines (.jsonl)
    pbm_dir = os.path.join(SOURCES_DIR, "pharmacy_pbm")
    os.makedirs(pbm_dir, exist_ok=True)
    pbm_path = os.path.join(pbm_dir, "pharmacy_ncpdp_claims.jsonl")
    rx_count = 0
    with open(pbm_path, "w", encoding="utf-8") as f:
        for m_idx, m in enumerate(raw_meds, start=1):
            pid = m["PATIENT"]
            if pid not in patient_map:
                continue
            p = patient_map[pid]
            billed = max(round(float(m.get("TOTALCOST") or m.get("BASE_COST") or 45.0), 2), 10.0)
            paid = round(float(m.get("PAYER_COVERAGE") or round(billed * 0.75, 2)), 2)
            is_rev = (m_idx % 12 == 0)
            rx_count += 1
            evt = {
                "rx_claim_id": f"RX-NCPDP-{rx_count:05d}",
                "claim_version": 2 if is_rev else 1,
                "rx_status": "REVERSED_UNPICKED" if is_rev else "PAID",
                "fill_date": (m.get("START") or "2025-05-01")[:10],
                "member": {
                    "source_rx_patient_id": f"RX-99-{pid[:8]}",
                    "first_name": p["FIRST"].strip(),
                    "last_name": p["LAST"].strip(),
                    "dob": p["BIRTHDATE"][:10],
                    "zip_code": str(p.get("ZIP", "00000"))[:5],
                },
                "prescription": {
                    "ndc_code": make_ndc11(m.get("CODE", ""), m.get("DESCRIPTION", "")),
                    "drug_name": m.get("DESCRIPTION", "")[:80],
                    "days_supply": 30,
                },
                "financial": {
                    "billed_amt": billed,
                    "paid_amt": 0.00 if is_rev else paid,
                },
            }
            f.write(json.dumps(evt) + "\n")
            if rx_count >= 200:
                break
    print(f"Wrote {rx_count:>5} NCPDP JSONL events -> {pbm_path}")

    # Write 3: HL7 v2 ORU^R01 Lab Results (.hl7)
    hl7_dir = os.path.join(SOURCES_DIR, "labs_hl7")
    os.makedirs(hl7_dir, exist_ok=True)
    hl7_path = os.path.join(hl7_dir, "labs_oru_r01.hl7")
    lab_count = 0
    with open(hl7_path, "w", encoding="utf-8") as f:
        for o in raw_obs:
            pid = o["PATIENT"]
            if pid not in patient_map:
                continue
            desc = o.get("DESCRIPTION", "")
            if any(k in desc.lower() for k in ("hemoglobin a1c", "glucose", "body mass index")):
                p = patient_map[pid]
                lab_count += 1
                obs_dt = (o.get("DATE") or "2025-05-01")[:10].replace("-", "")
                dob_hl7 = p["BIRTHDATE"][:10].replace("-", "")
                msg_lines = [
                    f"MSH|^~\\&|QUEST_LAB|MA_FACILITY|USACOLH|EDW|{obs_dt}120000||ORU^R01|MSG-{lab_count:05d}|P|2.5.1",
                    f"PID|1||LAB-99-{pid[:6]}||{clean_hl7_text(p['LAST'])}^{clean_hl7_text(p['FIRST'])}||{dob_hl7}|{p['GENDER']}|||^^^{clean_hl7_text(p.get('STATE','MA'))}^{str(p.get('ZIP','00000'))[:5]}",
                    f"OBR|1|ORD-{lab_count:05d}|LAB-{lab_count:05d}|{clean_hl7_text(o.get('CODE',''))}^{clean_hl7_text(desc[:60])}^LN|||{obs_dt}",
                    f"OBX|1|NM|{clean_hl7_text(o.get('CODE',''))}^{clean_hl7_text(desc[:60])}^LN||{clean_hl7_text(o.get('VALUE','0'))}|{clean_hl7_text(o.get('UNITS',''))}|||||F",
                ]
                f.write("\n".join(msg_lines) + "\n")
                if lab_count >= 250:
                    break
    print(f"Wrote {lab_count:>5} HL7 v2 ORU^R01 messages -> {hl7_path}")

    # Write 4: T-SQL OLTP Seed Script for SqlACO (834, 278, 835)
    sql_dir = os.path.join(SOURCES_DIR, "oltp_sql")
    os.makedirs(sql_dir, exist_ok=True)
    sql_path = os.path.join(sql_dir, "seed_aco_oltp.sql")
    with open(sql_path, "w", encoding="utf-8") as f:
        f.write("-- ============================================================================\n")
        f.write("-- US Healthcare ACO Core Admin OLTP Simulation (RIS Billing / Payer) in Fabric SqlACO\n")
        f.write("-- Source for PL_ACO_Ingest_SQL_Watermark (modified_at incremental pull)\n")
        f.write("-- ============================================================================\n\n")
        f.write("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'OLTP') EXEC('CREATE SCHEMA [OLTP]');\nGO\n\n")
        f.write("DROP TABLE IF EXISTS [OLTP].[MemberEnrollment_834];\n")
        f.write("""CREATE TABLE [OLTP].[MemberEnrollment_834] (
    enrollment_row_id     INT IDENTITY(1,1) PRIMARY KEY,
    source_member_id      NVARCHAR(50) NOT NULL,
    member_uid_ref        NVARCHAR(80) NOT NULL,
    ssn_last4             NVARCHAR(10) NULL,
    mbi                   NVARCHAR(30) NULL,
    first_name            NVARCHAR(100) NOT NULL,
    last_name             NVARCHAR(100) NOT NULL,
    dob                   DATE NOT NULL,
    gender                CHAR(1) NULL,
    address               NVARCHAR(200) NULL,
    city                  NVARCHAR(100) NULL,
    state                 NVARCHAR(10) NULL,
    zip_code              NVARCHAR(10) NULL,
    payer_id              NVARCHAR(80) NOT NULL,
    payer_name            NVARCHAR(150) NOT NULL,
    plan_tier             NVARCHAR(30) NOT NULL,
    monthly_premium       DECIMAL(10,2) NOT NULL,
    annual_oopm_limit     DECIMAL(10,2) NOT NULL,
    effective_start_date  DATE NOT NULL,
    effective_end_date    DATE NOT NULL,
    termination_type      NVARCHAR(40) NOT NULL,
    modified_at           DATETIME2(0) NOT NULL
);\n\n""")

        def write_batched_inserts(table: str, cols: list[str], vals_list: list[str], batch_size: int = 200):
            col_hdr = ", ".join(cols)
            for i in range(0, len(vals_list), batch_size):
                chunk = vals_list[i:i + batch_size]
                f.write(f"INSERT INTO {table} ({col_hdr}) VALUES\n")
                f.write(",\n".join(chunk) + ";\n")
            f.write("GO\n\n")

        cols_834 = [
            "source_member_id", "member_uid_ref", "ssn_last4", "mbi", "first_name", "last_name",
            "dob", "gender", "address", "city", "state", "zip_code", "payer_id", "payer_name",
            "plan_tier", "monthly_premium", "annual_oopm_limit", "effective_start_date",
            "effective_end_date", "termination_type", "modified_at",
        ]
        vals_834 = [
            "(" + ", ".join([
                sql_str(r["source_member_id"]), sql_str(r["member_uid_ref"]), sql_str(r["ssn_last4"]),
                sql_str(r["mbi"]), sql_str(r["first_name"]), sql_str(r["last_name"]),
                sql_str(r["dob"]), sql_str(r["gender"]), sql_str(r["address"]),
                sql_str(r["city"]), sql_str(r["state"]), sql_str(r["zip_code"]),
                sql_str(r["payer_id"]), sql_str(r["payer_name"]), sql_str(r["plan_tier"]),
                f"{r['monthly_premium']:.2f}", f"{r['annual_oopm_limit']:.2f}",
                sql_str(r["effective_start_date"]), sql_str(r["effective_end_date"]),
                sql_str(r["termination_type"]), sql_str(r["modified_at"]),
            ]) + ")"
            for r in rows_834
        ]
        write_batched_inserts("[OLTP].[MemberEnrollment_834]", cols_834, vals_834)

        f.write("DROP TABLE IF EXISTS [OLTP].[PriorAuth_278];\n")
        f.write("""CREATE TABLE [OLTP].[PriorAuth_278] (
    auth_id           NVARCHAR(50) PRIMARY KEY,
    source_member_id  NVARCHAR(50) NOT NULL,
    provider_npi      NVARCHAR(20) NOT NULL,
    procedure_code    NVARCHAR(20) NOT NULL,
    approved_units    INT NOT NULL,
    request_date      DATE NOT NULL,
    valid_from        DATE NOT NULL,
    valid_to          DATE NOT NULL,
    auth_status       NVARCHAR(30) NOT NULL,
    modified_at       DATETIME2(0) NOT NULL
);\n\n""")
        cols_278 = ["auth_id", "source_member_id", "provider_npi", "procedure_code", "approved_units", "request_date", "valid_from", "valid_to", "auth_status", "modified_at"]
        vals_278 = [
            "(" + ", ".join([
                sql_str(r["auth_id"]), sql_str(r["source_member_id"]), sql_str(r["provider_npi"]),
                sql_str(r["procedure_code"]), str(r["approved_units"]), sql_str(r["request_date"]),
                sql_str(r["valid_from"]), sql_str(r["valid_to"]), sql_str(r["auth_status"]),
                sql_str(r["modified_at"]),
            ]) + ")"
            for r in prior_auths
        ]
        if vals_278:
            write_batched_inserts("[OLTP].[PriorAuth_278]", cols_278, vals_278)

        f.write("DROP TABLE IF EXISTS [OLTP].[ClaimAdjustment_835];\n")
        f.write("""CREATE TABLE [OLTP].[ClaimAdjustment_835] (
    adj_row_id         INT IDENTITY(1,1) PRIMARY KEY,
    claim_id           NVARCHAR(80) NOT NULL,
    claim_version      INT NOT NULL,
    claim_status       NVARCHAR(30) NOT NULL,
    new_allowed_amt    DECIMAL(12,2) NOT NULL,
    new_paid_amt       DECIMAL(12,2) NOT NULL,
    adjustment_reason  NVARCHAR(100) NOT NULL,
    modified_at        DATETIME2(0) NOT NULL
);\n\n""")
        cols_835 = ["claim_id", "claim_version", "claim_status", "new_allowed_amt", "new_paid_amt", "adjustment_reason", "modified_at"]
        vals_835 = [
            "(" + ", ".join([
                sql_str(r["claim_id"]), str(r["claim_version"]), sql_str(r["claim_status"]),
                f"{r['new_allowed_amt']:.2f}", f"{r['new_paid_amt']:.2f}",
                sql_str(r["adjustment_reason"]), sql_str(r["modified_at"]),
            ]) + ")"
            for r in adjustments
        ]
        if vals_835:
            write_batched_inserts("[OLTP].[ClaimAdjustment_835]", cols_835, vals_835)

    print(f"Wrote OLTP SQL seed ({len(rows_834)} 834, {len(prior_auths)} 278, {len(adjustments)} 835) -> {sql_path}")

    # Write 5: Live REST API Contract JSON (for PL_ACO_Ingest_API)
    api_dir = os.path.join(SOURCES_DIR, "api_contracts")
    os.makedirs(api_dir, exist_ok=True)
    api_path = os.path.join(api_dir, "live_api_endpoints.json")
    api_cfg = {
        "apis": [
            {
                "contract_name": "CMS_NPPES_NPI_Registry_Live",
                "base_url": "https://npiregistry.cms.hhs.gov",
                "relative_url": "/api/?version=2.1&state=MA&limit=100",
                "auth_type": "Anonymous",
                "target_lakehouse_path": "Files/landing/api/nppes_providers/nppes_ma.json",
                "purpose": "Live US Government Provider NPI Reference API pulled directly by Fabric Copy/Web Activity",
            },
            {
                "contract_name": "HAPI_FHIR_R4_ExplanationOfBenefit_Live",
                "base_url": "https://hapi.fhir.org",
                "relative_url": "/baseR4/ExplanationOfBenefit?_count=50&_format=json",
                "auth_type": "Anonymous",
                "target_lakehouse_path": "Files/landing/api/fhir_eob/fhir_eob_bundle.json",
                "purpose": "Live CARIN Blue Button (C4BB) Payer-Provider Interoperability API JSON Bundle",
            },
            {
                "contract_name": "HAPI_FHIR_R4_Observation_Live",
                "base_url": "https://hapi.fhir.org",
                "relative_url": "/baseR4/Observation?category=laboratory&_count=50&_format=json",
                "auth_type": "Anonymous",
                "target_lakehouse_path": "Files/landing/api/fhir_labs/fhir_obs_bundle.json",
                "purpose": "Live FHIR R4 Laboratory Observation JSON Bundle",
            },
        ]
    }
    with open(api_path, "w", encoding="utf-8") as f:
        json.dump(api_cfg, f, indent=2)
    print(f"Wrote live REST API config -> {api_path}")


if __name__ == "__main__":
    main()
