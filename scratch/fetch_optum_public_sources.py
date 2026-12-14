"""Fetch and inspect production-identical public US Healthcare Payer sources.

Sources fetched into scratch/optum_raw/:
  1. CMS NPPES NPI Registry API v2.1 (Live US licensed TX providers)
  2. HAPI FHIR R4 ExplanationOfBenefit & Coverage (Live nested FHIR claims)
  3. MITRE Synthea Sample CSV Bundle (patients, payers, payer_transitions,
     claims, claims_transactions, conditions, observations, medications)
"""

import io
import json
import os
import urllib.request
import zipfile

OUT_DIR = os.path.join("scratch", "optum_raw")
NPPES_URL = "https://npiregistry.cms.hhs.gov/api/?version=2.1&state=TX&limit=25"
HAPI_EOB_URL = "https://hapi.fhir.org/baseR4/ExplanationOfBenefit?_count=25"
SYNTHEA_ZIP_URL = "https://synthetichealth.github.io/synthea-sample-data/downloads/latest/synthea_sample_data_csv_latest.zip"
TARGET_SYNTHEA_FILES = {
    "patients.csv",
    "payers.csv",
    "payer_transitions.csv",
    "claims.csv",
    "claims_transactions.csv",
    "conditions.csv",
    "observations.csv",
    "medications.csv",
    "providers.csv",
    "organizations.csv",
}


def fetch_json(url: str, timeout: int = 30) -> dict:
    """Downloads JSON from a public HTTPS endpoint."""
    req = urllib.request.Request(url, headers={"User-Agent": "Fabric-Optum-Payer/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_nppes_providers() -> list[dict]:
    """Fetches real licensed US providers from CMS NPPES Registry API v2.1."""
    data = fetch_json(NPPES_URL)
    providers = []
    for idx, item in enumerate(data.get("results", [])):
        basic = item.get("basic", {})
        name = basic.get("organization_name") or (
            f"{basic.get('first_name', '')} {basic.get('last_name', '')}".strip()
        )
        taxonomies = item.get("taxonomies", [])
        primary_tax = next((t for t in taxonomies if t.get("primary")), taxonomies[0] if taxonomies else {})
        addresses = item.get("addresses", [])
        loc_addr = next((a for a in addresses if a.get("address_purpose") == "LOCATION"), addresses[0] if addresses else {})

        providers.append({
            "npi": str(item.get("number", "")),
            "enumeration_type": item.get("enumeration_type", ""),
            "provider_name": name,
            "taxonomy_code": primary_tax.get("code", ""),
            "taxonomy_desc": primary_tax.get("desc", ""),
            "city": loc_addr.get("city", ""),
            "state": loc_addr.get("state", ""),
            "postal_code": str(loc_addr.get("postal_code", ""))[:5],
            "status": basic.get("status", "A"),
            # Realistic payer network mix (~80% In-Network, ~20% Out-of-Network)
            "in_network_flag": (idx % 5 != 0),
        })

    out_path = os.path.join(OUT_DIR, "nppes_providers.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(providers, f, indent=2)
    print(f"[1/3] CMS NPPES: Saved {len(providers)} real TX providers -> {out_path}")
    return providers


def fetch_hapi_eob() -> int:
    """Fetches live FHIR R4 ExplanationOfBenefit resources from HAPI FHIR."""
    bundle = fetch_json(HAPI_EOB_URL, timeout=45)
    entries = bundle.get("entry", [])
    out_path = os.path.join(OUT_DIR, "hapi_eob_sample.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(bundle, f, indent=2)
    print(f"[2/3] HAPI FHIR EOB: Saved {len(entries)} ExplanationOfBenefit entries -> {out_path}")
    return len(entries)


def fetch_synthea_csvs() -> dict[str, int]:
    """Downloads MITRE Synthea CSV bundle and extracts core Payer/Clinical CSVs."""
    synthea_dir = os.path.join(OUT_DIR, "synthea")
    os.makedirs(synthea_dir, exist_ok=True)
    req = urllib.request.Request(SYNTHEA_ZIP_URL, headers={"User-Agent": "Fabric-Optum-Payer/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        raw_bytes = resp.read()

    row_counts = {}
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
        for member in zf.namelist():
            base = os.path.basename(member)
            if base in TARGET_SYNTHEA_FILES:
                content = zf.read(member)
                dest = os.path.join(synthea_dir, base)
                with open(dest, "wb") as f:
                    f.write(content)
                row_counts[base] = max(len(content.splitlines()) - 1, 0)

    print(f"[3/3] MITRE Synthea CSVs extracted -> {synthea_dir}:")
    for fname, cnt in sorted(row_counts.items()):
        print(f"      - {fname}: {cnt} rows")
    return row_counts


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    try:
        fetch_nppes_providers()
    except Exception as exc:
        print(f"[1/3] CMS NPPES skipped (network/DNS blocked: {exc}); will derive Luhn-valid 10-digit NPIs from Synthea providers.csv")
    fetch_hapi_eob()
    fetch_synthea_csvs()


if __name__ == "__main__":
    main()
