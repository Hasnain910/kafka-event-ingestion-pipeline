# Kafka Event Ingestion Pipeline

Event ingestion pipeline that validates JSON payloads from Kafka, deduplicates by `event_id`, and routes bad records to quarantine instead of silently dropping them.

## Quick start

```bash
python kafka_event_ingestion_pipeline.py --mode local --scenario dirty --output ./kafka_demo
```

Output:
```
Scenario: Dirty Producer
Raw Kafka messages: 8
Clean output rows: 3
Quarantined messages: 5
Duplicate event IDs: 1
Valid rate: 37.5%
Output folder: ./kafka_demo
```

Three CSVs get written: raw events (with Kafka metadata preserved), clean events ready for analytics, and quarantined records with reason codes.

## The scenarios

Demo fixtures live in `demo_data/kafka_event_scenarios.json`. Three scenarios:

| Scenario | What's wrong with it |
|----------|---------------------|
| `healthy` | Mostly clean, occasional dup or missing field |
| `burst` | High volume, more collisions |
| `dirty` | Aggressive: schema drift, missing accounts, frequent duplicates |

You can also point it at your own JSON:

```bash
python kafka_event_ingestion_pipeline.py --mode local --input-json ./my_events.json
```

## What gets quarantined

- `invalid_json` : payload didn't parse
- `missing_*` : required fields absent (event_id, account_id, user_id, event_ts, event_name)
- `schema_drift_event_time` : producer sent `event_time` instead of `event_ts` (common rename issue)
- `duplicate_event_id` : already seen in this batch

Each quarantined row gets a `recommended_action` pointing back at the producer.

## Spark Structured Streaming version

`run_spark_streaming_pipeline()` reads from a real Kafka topic, parses with `from_json`, deduplicates with `withWatermark` + `dropDuplicates`, and writes clean/quarantine streams to Delta tables. Needs a Spark cluster with the Kafka connector. The local mode exists so you can see the logic without one.

## TODO

- Schema registry / Avro support instead of raw JSON
- Per-producer quality metrics (which service sends the most bad events?)
