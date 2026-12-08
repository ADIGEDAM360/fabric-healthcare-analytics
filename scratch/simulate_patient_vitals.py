import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

try:
    from azure.eventhub import EventData, EventHubProducerClient
except ImportError:
    EventHubProducerClient = None
    EventData = None

# ==============================================================================
# REAL-TIME ICU PATIENT TELEMETRY SIMULATOR FOR FABRIC EVENTSTREAM (SOURCE 4)
# ==============================================================================
# Reads live FHIR cohort patients from scratch/cohort_patients.json (1013280..)
# Reads Event Hub connection string securely from environment variables:
#   EVENTHUB_CONNECTION_STR  (Fabric Eventstream Custom Endpoint SAS string)
#   EVENTHUB_NAME            (Optional if EntityPath= is inside CONNECTION_STR)
# ==============================================================================

DEFAULT_COHORT_FILE = Path(__file__).resolve().parent / "cohort_patients.json"


def load_cohort_patients(cohort_path: Path = DEFAULT_COHORT_FILE) -> List[Dict[str, str]]:
    """Load live FHIR cohort patients so ICU telemetry joins cleanly to Gold.Patient360."""
    if not cohort_path.exists():
        raise FileNotFoundError(
            f"Cohort file not found at {cohort_path}. Run Block 1 cohort alignment first."
        )
    with open(cohort_path, "r", encoding="utf-8") as f:
        patients = json.load(f)
    if not patients:
        raise ValueError(f"Cohort file {cohort_path} is empty.")
    return patients


def generate_patient_telemetry(
    patients: List[Dict[str, str]], inject_glitches: bool = False
) -> Dict[str, Any]:
    """Generate one ICU bedside telemetry payload with normal, critical, or glitch states."""
    patient = random.choice(patients)
    roll = random.random()

    # Optional ~5% hardware sensor glitch for Pillar 3/4 streaming contract validation
    if inject_glitches and roll < 0.05:
        heart_rate = -15
        spo2 = 152.0
        systolic_bp = random.randint(112, 140)
        diastolic_bp = random.randint(70, 90)
        body_temp = 37.0
        alert_status = "SENSOR_GLITCH"
    # ~25% chance of genuine clinical anomaly (Tachycardia / Hypoxemia)
    elif roll < 0.30:
        heart_rate = random.randint(108, 145)
        spo2 = round(random.uniform(86.0, 91.5), 1)
        systolic_bp = random.randint(135, 172)
        diastolic_bp = random.randint(85, 105)
        body_temp = round(random.uniform(37.8, 39.6), 1)
        alert_status = "CRITICAL_ALERT"
    else:
        heart_rate = random.randint(62, 95)
        spo2 = round(random.uniform(96.0, 99.5), 1)
        systolic_bp = random.randint(110, 132)
        diastolic_bp = random.randint(70, 84)
        body_temp = round(random.uniform(36.4, 37.4), 1)
        alert_status = "NORMAL"

    return {
        "PatientId": str(patient["id"]),
        "PatientName": patient["name"],
        "HospitalWard": patient["ward"],
        "DeviceTimestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "HeartRate": heart_rate,
        "SpO2": spo2,
        "SystolicBP": systolic_bp,
        "DiastolicBP": diastolic_bp,
        "BodyTempC": body_temp,
        "AlertStatus": alert_status,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Stream live FHIR-aligned ICU telemetry to Microsoft Fabric Eventstream."
    )
    parser.add_argument("--events", type=int, default=30, help="Number of events to emit")
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between events")
    parser.add_argument("--inject-glitches", action="store_true", help="Include ~5% sensor glitches")
    parser.add_argument("--dry-run", action="store_true", help="Print payloads locally without sending")
    args = parser.parse_args()

    patients = load_cohort_patients()
    print(f"Loaded {len(patients)} live FHIR cohort patients from {DEFAULT_COHORT_FILE.name}")

    if args.dry_run:
        print("DRY RUN MODE — Printing sample payloads (not sending to Event Hub):")
        for idx in range(1, min(args.events, 5) + 1):
            payload = generate_patient_telemetry(patients, inject_glitches=args.inject_glitches)
            print(f"[{idx:02d}] {json.dumps(payload)}")
        return

    if EventHubProducerClient is None:
        print("ERROR: azure-eventhub is not installed. Run: pip install azure-eventhub", file=sys.stderr)
        sys.exit(1)

    conn_str = os.getenv("EVENTHUB_CONNECTION_STR", "").strip()
    eventhub_name = os.getenv("EVENTHUB_NAME", "").strip() or None

    if not conn_str:
        print(
            "ERROR: EVENTHUB_CONNECTION_STR environment variable is not set.\n"
            "In PowerShell, run:\n"
            '  $env:EVENTHUB_CONNECTION_STR = "<paste-fabric-eventstream-connection-string>"\n'
            '  $env:EVENTHUB_NAME = "<eventhub-entity-name-if-not-in-conn-str>"',
            file=sys.stderr,
        )
        sys.exit(1)

    print("Starting Live Patient ICU Telemetry Stream to Fabric Eventstream...")
    producer = EventHubProducerClient.from_connection_string(
        conn_str, eventhub_name=eventhub_name
    )

    with producer:
        for count in range(1, args.events + 1):
            data = generate_patient_telemetry(patients, inject_glitches=args.inject_glitches)
            batch = producer.create_batch()
            batch.add(EventData(json.dumps(data)))
            producer.send_batch(batch)
            print(
                f"[{count:02d}/{args.events}] Streamed -> Patient: {data['PatientId']} "
                f"({data['PatientName']}) | HR: {data['HeartRate']} bpm | "
                f"SpO2: {data['SpO2']}% | Status: {data['AlertStatus']}"
            )
            time.sleep(args.interval)

    print(f"\nSUCCESS! {args.events} Live Patient Vitals Streamed to Fabric Eventstream!")


if __name__ == "__main__":
    main()
