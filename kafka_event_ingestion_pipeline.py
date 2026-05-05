#!/usr/bin/env python3
"""
Kafka Event Ingestion Pipeline

Reads Kafka-style JSON events, validates required fields, and writes clean
output for downstream analytics.
"""

import argparse
import json
import os
from dataclasses import dataclass
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DEMO_SCENARIOS = SCRIPT_DIR / "demo_data" / "kafka_event_scenarios.json"


RAW_KAFKA_COLUMNS = [
    "topic",
    "partition",
    "offset",
    "message_key",
    "kafka_ts",
    "payload_json",
    "quality_signal",
]

CLEAN_EVENT_COLUMNS = [
    "event_id",
    "account_id",
    "user_id",
    "event_ts",
    "event_name",
    "plan",
    "surface",
    "source_topic",
    "source_partition",
    "source_offset",
    "quality_status",
]

QUARANTINE_COLUMNS = [
    *RAW_KAFKA_COLUMNS,
    "reason_code",
    "recommended_action",
]


@dataclass(frozen=True)
class StreamStats:
    raw_messages: int
    clean_messages: int
    quarantined_messages: int
    duplicate_keys: int
    schema_errors: int
    missing_required_fields: int

    @property
    def valid_rate(self):
        return 0.0 if self.raw_messages == 0 else round(self.clean_messages / self.raw_messages * 100, 2)


def parse_args():
    parser = argparse.ArgumentParser(description="Kafka event ingestion pipeline.")
    parser.add_argument("--mode", choices=["local", "spark"], default="local")
    parser.add_argument("--output", type=Path, default=Path("kafka_ingestion_demo_output"))
    parser.add_argument("--scenario", default="healthy")
    parser.add_argument("--scenario-file", type=Path, default=DEFAULT_DEMO_SCENARIOS)
    parser.add_argument("--input-json", type=Path, help="Optional JSON file with Kafka-style records.")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "product.events.v1"))
    return parser.parse_args()


def load_json(path):
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def normalize_kafka_record(rec):
    payload_json = rec.get("payload_json")
    if payload_json is None:
        payload_json = json.dumps(rec.get("payload", {}), separators=(",", ":"))

    return {
        "topic": rec.get("topic", ""),
        "partition": rec.get("partition", ""),
        "offset": rec.get("offset", ""),
        "message_key": rec.get("message_key", ""),
        "kafka_ts": rec.get("kafka_ts", ""),
        "payload_json": payload_json,
        "quality_signal": rec.get("quality_signal", "unknown"),
    }


def load_kafka_records(path):
    data = load_json(path)
    records = data["records"] if isinstance(data, dict) and "records" in data else data
    if not isinstance(records, list):
        raise ValueError(f"Expected a JSON array or object with 'records': {path}")
    return [normalize_kafka_record(r) for r in records if isinstance(r, dict)]


def load_demo_scenario(path, scenario_name):
    data = load_json(path)
    if scenario_name not in data:
        raise ValueError(f"Unknown scenario '{scenario_name}'. Have: {', '.join(sorted(data))}")

    scenario = data[scenario_name]
    if not isinstance(scenario, dict) or not isinstance(scenario.get("records"), list):
        raise ValueError(f"Scenario '{scenario_name}' must have a records array")

    label = str(scenario.get("label", scenario_name))
    return label, [normalize_kafka_record(r) for r in scenario["records"] if isinstance(r, dict)]


def parse_event_payload(raw_json):
    try:
        payload = json.loads(raw_json)
    except json.JSONDecodeError:
        return None, "invalid_json"

    required = ["event_id", "account_id", "user_id", "event_ts", "event_name"]
    missing = [field for field in required if not payload.get(field)]
    if missing:
        if "event_ts" in missing and payload.get("event_time"):
            return None, "schema_drift_event_time"
        return None, "missing_" + "_".join(missing)

    return payload, None


def main():
    args = parse_args()

    if args.input_json:
        scenario_label = args.input_json.name
        raw_messages = load_kafka_records(args.input_json)
    else:
        scenario_label, raw_messages = load_demo_scenario(args.scenario_file, args.scenario)

    print(f"Scenario: {scenario_label}")
    print(f"Raw Kafka messages: {len(raw_messages):,}")


if __name__ == "__main__":
    main()
