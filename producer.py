
import json
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

TOPIC = "campus-events"

# Synthetic event time in UTC
base_time = datetime.now(timezone.utc).replace(
    hour=7, minute=14, second=0, microsecond=0
)

events = [
    {
        "eventId": 1,
        "studentId": "ST001",
        "eventType": "check-in",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=5)).isoformat()
    },
    {
        "eventId": 2,
        "studentId": "ST002",
        "eventType": "check-in",
        "department": "Mathematics",
        "eventTime": (base_time + timedelta(seconds=15)).isoformat()
    },
    {
        "eventId": 3,
        "studentId": "ST003",
        "eventType": "check-in",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=25)).isoformat()
    },
    {
        "eventId": 4,
        "studentId": "ST004",
        "eventType": "check-in",
        "department": "Physics",
        "eventTime": (base_time + timedelta(seconds=90)).isoformat()
    },
    {
        "eventId": 5,
        "studentId": "ST005",
        "eventType": "check-in",
        "department": "Mathematics",
        "eventTime": (base_time + timedelta(seconds=12)).isoformat()
    },
    {
        "eventId": 6,
        "studentId": "ST006",
        "eventType": "check-in",
        "department": "Physics",
        "eventTime": (base_time + timedelta(seconds=110)).isoformat()
    },
    {
        "eventId": 7,
        "studentId": "ST007",
        "eventType": "open-course",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=120)).isoformat()
    }
]

print("Sending events to Kafka...\n")

for event in events:
    producer.send(TOPIC, value=event)
    print("Sent:", event)
    time.sleep(1)

producer.flush()
producer.close()

print("\nAll events sent successfully!")
