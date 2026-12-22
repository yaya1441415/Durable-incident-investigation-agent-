import random
from datetime import datetime, timedelta, timezone
import psycopg
from psycopg.types.json import Jsonb

SCENARIO = "kinesis-poison-record"
START = datetime(2026, 3, 10, 13, 0, tzinfo=timezone.utc)
END = START + timedelta(hours=3)
STALL = datetime(2026, 3, 10, 14, 15, tzinfo=timezone.utc)
SHARDS = ["shardId-000", "shardId-001", "shardId-002"]


#what was the iterator for this shard at this minute?
def iterator_age(shard, ts, rng):
    normal = 200 + rng.uniform (-50, 50)
    if shard == "shardId-002" and ts >= STALL:
        minute_stuck = (ts - STALL) / timedelta(minutes=1)
        return normal + minute_stuck * 60_000
    return normal

def seed(url):
    rng = random.Random(42)
    with psycopg.connect(url) as conn:
        with conn.transaction():
            for table in ("metrics", "log_events", "resources"):
                conn.execute(f"DELETE FROM {table} WHERE scenario_id = %s", (SCENARIO,))
            conn.execute("DELETE FROM scenarios WHERE id = %s", (SCENARIO,))

            conn.execute(
                """
                INSERT INTO scenarios (id, title, symptom, root_cause, window_start, window_end)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    SCENARIO,
                    "Kinesis shard stalled by a poison record",
                    "A third of yesterday's records are missing.",
                    "One malformed 17-byte record on shardId-002 fails parsing on every "
                    "retry and blocks that shard; the other two shards keep processing.",
                    START,
                    END,
                ),
            )

            rows = []
            ts = START

            while ts <= END:
                for shard in SHARDS:
                    rows.append((SCENARIO, "IteratorAge", shard, ts, iterator_age(shard, ts, rng)))
                ts += timedelta(minutes=1)

            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO metrics (scenario_id, name, dimension, ts, value)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    rows,                    
                ) 

            STREAM = "orders-stream"
            LAMBDA = "orders-consumer"
            POISON_SEQ = "49650891338492173384920014583992103245078190125846790146"

            logs = []
            ts = START
            while ts <= END:
                if ts.minute % 5 == 0:
                    for shard in SHARDS:
                        if shard == "shardId-002" and ts >= STALL:
                            continue
                        logs.append((
                            SCENARIO, ts, LAMBDA, "INFO",
                            "Processed batch of 100 records",
                            Jsonb({"shardId": shard}),
                        ))
                if ts >= STALL:
                    logs.append((
                        SCENARIO, ts, LAMBDA, "ERROR",
                        "Failed to parse record: unexpected end of JSON input",
                        Jsonb({
                            "shardId": "shardId-002",
                            "sequenceNumber": POISON_SEQ,
                            "recordSizeBytes": 17,
                        }),
                    ))
                ts += timedelta(minutes=1)

            resources = [
                (SCENARIO, STREAM, "kinesis_stream", Jsonb({
                    "shardCount": 3,
                    "retentionPeriodHours": 24,
                    "streamMode": "PROVISIONED",
                })),
                (SCENARIO, LAMBDA, "lambda_function", Jsonb({
                    "runtime": "python3.12",
                    "eventSourceMapping": {
                        "eventSourceArn": f"arn:aws:kinesis:us-east-1:123456789012:stream/{STREAM}",
                        "batchSize": 100,
                        "startingPosition": "TRIM_HORIZON",
                        "maximumRetryAttempts": -1,
                        "bisectBatchOnFunctionError": False,
                        "destinationConfig": {"onFailure": None},
                    },
                })),
            ]

            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO log_events (scenario_id, ts, source, level, message, fields)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    logs,
                )
                cur.executemany(
                    """
                    INSERT INTO resources (scenario_id, resource_id, kind, config)
                    VALUES (%s, %s, %s, %s)
                    """,
                    resources,
                )

    print(f"seeded {SCENARIO}: {len(rows)} metrics, {len(logs)} logs, {len(resources)} resources")
    


if __name__ == "__main__":
    from engine_project.config import settings
    seed(settings.database_url)



