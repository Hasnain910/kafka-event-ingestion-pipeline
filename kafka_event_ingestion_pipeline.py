#!/usr/bin/env python3
"""
Kafka Event Ingestion Pipeline

Reads Kafka-style JSON events, validates required fields, and writes clean
output for downstream analytics.
"""

import argparse
import csv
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
    parser.add_argument("--checkpoint-base", default=os.environ.get("STREAM_CHECKPOINT_BASE", "/tmp/checkpoints/kafka-event-ingestion"))
    parser.add_argument("--clean-table", default=os.environ.get("CLEAN_KAFKA_EVENTS_TABLE", "analytics.clean_kafka_events"))
    parser.add_argument("--quarantine-table", default=os.environ.get("QUARANTINE_KAFKA_EVENTS_TABLE", "analytics.quarantine_kafka_events"))
    return parser.parse_args()


def write_csv(path, rows, columns):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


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


def clean_kafka_messages(messages):
    seen = set()
    clean_rows = []
    quarantine_rows = []
    duplicate_count = 0
    schema_errors = 0
    missing_fields = 0

    for msg in messages:
        payload, reason = parse_event_payload(str(msg["payload_json"]))

        if payload:
            event_id = str(payload["event_id"])
            if event_id in seen:
                duplicate_count += 1
                reason = "duplicate_event_id"
            else:
                seen.add(event_id)

        if reason:
            if "schema" in reason or reason == "invalid_json":
                schema_errors += 1
            if "missing" in reason:
                missing_fields += 1
            quarantine_rows.append({
                **msg,
                "reason_code": reason,
                "recommended_action": _suggest_fix(reason),
            })
            continue

        clean_rows.append({
            "event_id": payload["event_id"],
            "account_id": payload["account_id"],
            "user_id": payload["user_id"],
            "event_ts": payload["event_ts"],
            "event_name": payload["event_name"],
            "plan": payload.get("plan") or "unknown",
            "surface": payload.get("surface") or "unknown",
            "source_topic": msg["topic"],
            "source_partition": msg["partition"],
            "source_offset": msg["offset"],
            "quality_status": "passed",
        })

    stats = StreamStats(
        raw_messages=len(messages),
        clean_messages=len(clean_rows),
        quarantined_messages=len(quarantine_rows),
        duplicate_keys=duplicate_count,
        schema_errors=schema_errors,
        missing_required_fields=missing_fields,
    )
    return clean_rows, quarantine_rows, stats


def _suggest_fix(reason):
    if reason == "duplicate_event_id":
        return "review producer idempotency"
    if "schema" in reason:
        return "update producer contract or schema mapping"
    if "missing" in reason:
        return "enforce required payload fields upstream"
    return "inspect raw message"


def run_local_pipeline(output_dir, raw_messages):
    clean_rows, quarantine_rows, stats = clean_kafka_messages(raw_messages)

    write_csv(output_dir / "raw_kafka_json_events.csv", raw_messages, RAW_KAFKA_COLUMNS)
    write_csv(output_dir / "clean_kafka_events.csv", clean_rows, CLEAN_EVENT_COLUMNS)
    write_csv(output_dir / "quarantine_kafka_events.csv", quarantine_rows, QUARANTINE_COLUMNS)
    return stats


def run_spark_streaming_pipeline(
    bootstrap_servers,
    topic="product.events.v1",
    checkpoint_base="/tmp/checkpoints/kafka-event-ingestion",
    clean_table="analytics.clean_kafka_events",
    quarantine_table="analytics.quarantine_kafka_events",
):
    """Structured Streaming version for Databricks / Spark + Kafka connector."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    spark = SparkSession.builder.appName("kafka-event-ingestion-pipeline").getOrCreate()

    event_schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("account_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("event_ts", StringType(), True),
            StructField("event_name", StringType(), True),
            StructField("surface", StringType(), True),
            StructField("plan", StringType(), True),
        ]
    )

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw.select(
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("key").cast("string").alias("message_key"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("value").cast("string").alias("payload_json"),
            F.from_json(F.col("value").cast("string"), event_schema).alias("event"),
        )
        .withColumn(
            "reason_code",
            F.concat_ws(
                " | ",
                F.when(F.col("event").isNull(), F.lit("invalid_json")),
                F.when(F.col("event.event_id").isNull(), F.lit("missing_event_id")),
                F.when(F.col("event.account_id").isNull(), F.lit("missing_account_id")),
                F.when(F.col("event.user_id").isNull(), F.lit("missing_user_id")),
                F.when(F.col("event.event_ts").isNull(), F.lit("missing_event_ts")),
                F.when(F.col("event.event_name").isNull(), F.lit("missing_event_name")),
            ),
        )
    )

    valid = parsed.filter(F.col("reason_code") == "")
    clean = (
        valid.withWatermark("kafka_ts", "10 minutes")
        .dropDuplicates(["event.event_id"])
        .select(
            F.col("event.event_id").alias("event_id"),
            F.col("event.account_id").alias("account_id"),
            F.col("event.user_id").alias("user_id"),
            F.col("event.event_ts").alias("event_ts"),
            F.col("event.event_name").alias("event_name"),
            F.coalesce(F.col("event.plan"), F.lit("unknown")).alias("plan"),
            F.coalesce(F.col("event.surface"), F.lit("unknown")).alias("surface"),
            F.col("topic").alias("source_topic"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            F.lit("passed").alias("quality_status"),
        )
    )

    quarantine = (
        parsed.filter(F.col("reason_code") != "")
        .select("topic", "partition", "offset", "message_key", "kafka_ts", "payload_json", "reason_code")
        .withColumn("recommended_action", F.lit("review producer contract"))
    )

    clean.writeStream.format("delta").outputMode("append").option(
        "checkpointLocation", f"{checkpoint_base}/clean"
    ).toTable(clean_table)

    quarantine.writeStream.format("delta").outputMode("append").option(
        "checkpointLocation", f"{checkpoint_base}/quarantine"
    ).toTable(quarantine_table)


def main():
    args = parse_args()

    if args.mode == "spark":
        run_spark_streaming_pipeline(
            args.bootstrap,
            args.topic,
            args.checkpoint_base,
            args.clean_table,
            args.quarantine_table,
        )
        print(f"Started Spark stream from Kafka topic: {args.topic}")
        return

    try:
        if args.input_json:
            scenario_label = args.input_json.name
            raw_messages = load_kafka_records(args.input_json)
        else:
            scenario_label, raw_messages = load_demo_scenario(args.scenario_file, args.scenario)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        raise SystemExit(str(error)) from error

    stats = run_local_pipeline(args.output, raw_messages)

    print(f"Scenario: {scenario_label}")
    print(f"Raw Kafka messages: {stats.raw_messages:,}")
    print(f"Clean output rows: {stats.clean_messages:,}")
    print(f"Quarantined messages: {stats.quarantined_messages:,}")
    print(f"Duplicate event IDs: {stats.duplicate_keys:,}")
    print(f"Valid rate: {stats.valid_rate}%")
    print(f"Output folder: {args.output.resolve()}")


if __name__ == "__main__":
    main()
