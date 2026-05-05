#!/usr/bin/env python3
"""
Kafka Event Ingestion Pipeline

Reads Kafka-style JSON events, validates required fields, and writes clean
output for downstream analytics.
"""

import argparse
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


def main():
    args = parse_args()
    print(f"Mode: {args.mode}")
    print(f"Scenario: {args.scenario}")
    print(f"Output folder: {args.output.resolve()}")


if __name__ == "__main__":
    main()
