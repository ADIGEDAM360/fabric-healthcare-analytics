import sys
import time
import json
import random
from datetime import datetime
from azure.eventhub import EventHubProducerClient, EventData

# ==============================================================================
# REAL-TIME ICU PATIENT TELEMETRY SIMULATOR FOR FABRIC EVENTSTREAM
# ==============================================================================

CONNECTION_STR = "Endpoint=sb://esehsgc3j3dk5egmf73k2c.servicebus.windows.net/;SharedAccessKeyName=key_ad90428f-2597-4284-88ad-9bfffe2db92e;SharedAccessKey=yUC5AE+ZUWN1OYnkCgQrJ78h4Ix8YVf9J+AEhPD19/0="
EVENTHUB_NAME = "esehsgc3j3dk5egmf73k2c_eh"

patients = [
    {"id": "PT-101", "name": "John Doe", "ward": "ICU-Bed-01"},
    {"id": "PT-102", "name": "Sarah Smith", "ward": "ICU-Bed-02"},
    {"id": "PT-103", "name": "Michael Brown", "ward": "ICU-Bed-03"},
    {"id": "PT-104", "name": "Emily Davis", "ward": "ICU-Bed-04"}
]

def generate_patient_telemetry():
    patient = random.choice(patients)
    # 30% chance of critical anomaly (Tachycardia / Hypoxemia)
    is_anomaly = random.random() < 0.30
    
    if is_anomaly:
        heart_rate = random.randint(108, 145)  # Critical high
        spo2 = round(random.uniform(86.0, 91.5), 1)  # Hypoxemia
        alert_status = "CRITICAL_ALERT"
    else:
        heart_rate = random.randint(62, 95)   # Normal resting
        spo2 = round(random.uniform(96.0, 99.5), 1)  # Normal oxygen
        alert_status = "NORMAL"

    telemetry = {
        "PatientId": patient["id"],
        "PatientName": patient["name"],
        "HospitalWard": patient["ward"],
        "DeviceTimestamp": datetime.utcnow().isoformat() + "Z",
        "HeartRate": heart_rate,
        "SpO2": spo2,
        "SystolicBP": random.randint(112, 148),
        "DiastolicBP": random.randint(70, 92),
        "BodyTempC": round(random.uniform(36.5, 38.8), 1),
        "AlertStatus": alert_status
    }
    return telemetry

def main():
    print(f"Starting Live Patient ICU Telemetry Stream to Fabric Eventstream...")
    print(f"Target Event Hub: {EVENTHUB_NAME}")
    producer = EventHubProducerClient.from_connection_string(CONNECTION_STR, eventhub_name=EVENTHUB_NAME)
    
    count = 1
    total_events = 30
    with producer:
        while count <= total_events:
            data = generate_patient_telemetry()
            event_data_batch = producer.create_batch()
            event_data_batch.add(EventData(json.dumps(data)))
            producer.send_batch(event_data_batch)
            print(f"[{count:02d}/{total_events}] Streamed -> Patient: {data['PatientId']} | HR: {data['HeartRate']} bpm | SpO2: {data['SpO2']}% | Status: {data['AlertStatus']}")
            time.sleep(1) # 1 event per second
            count += 1
            
    print("\nSUCCESS! 30 Live Patient Vitals Streamed to Fabric Eventstream!")

if __name__ == "__main__":
    main()
