import random
from datetime import datetime, timedelta, timezone
import psycopg
from psycopg.types.json import Jsonb

#incidnet 1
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

def seed_kinesis_poison_record(conn, rng):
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
    
def seed_kinesis_hot_partition(conn, rng):
    scenario = "kinesis-hot-partition"
    start = datetime(2026, 3, 11, 13, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    deploy = datetime(2026, 3, 11, 14, 0, tzinfo=timezone.utc)
    shards = [f"shardId-{i:03d}" for i in range(8)]
    hot = "shardId-005"
    stream = "clickstream"
    producer = "clickstream-producer"
    consumer = "clickstream-consumer"

    # Rerunnable: remove this scenario's old rows first.
    for table in ("metrics", "log_events", "resources"):
        conn.execute(f"DELETE FROM {table} WHERE scenario_id = %s", (scenario,))
    conn.execute("DELETE FROM scenarios WHERE id = %s", (scenario,))

    conn.execute(
        """
        INSERT INTO scenarios (id, title, symptom, root_cause, window_start, window_end)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (
            scenario,
            "Kinesis hot partition after producer deploy",
            "Records reaching analytics dropped about 73% since this afternoon.",
            "At 14:00, clickstream-producer 2.4.0 changed the partition key from "
            "user_id to tenant_id. One tenant (tenant-acme) produces 88% of traffic, "
            "so most writes hash to shardId-005, which throttles at its 1,000 "
            "records/s limit. The producer drops records after exhausting retries "
            "while the other 7 shards sit nearly idle. Adding shards would not help.",
            start,
            end,
        ),
    )

    #Metrics: one row per shard, per metric, per minute 
    metrics = []
    ts = start

    while ts <= end:
        after = ts >= deploy
        for shard in shards:
            if not after:
                incoming = 45_000 + rng.uniform(-1_500, 1_500)
                throttled = 0
            elif shard == hot:
                incoming = 60_000                        # flat: capped at the limit
                throttled = 262_000 + rng.uniform(-5_000, 5_000)
            else:
                incoming = 5_400 + rng.uniform(-300, 300)
                throttled = 0
            iterator = 200 + rng.uniform(-50, 50)       # consumer is healthy

            metrics.append((scenario, "IncomingRecords", shard, ts, incoming))
            metrics.append((scenario, "WriteProvisionedThroughputExceeded", shard, ts, throttled))
            metrics.append((scenario, "IteratorAge", shard, ts, iterator))
        ts += timedelta(minutes=1)

    # Logs
    logs = []
    ts = start
    while ts <= end:
        if ts.minute % 5 == 0:
            logs.append((scenario, ts, producer, "INFO",
                        "PutRecords batch sent", Jsonb({"batchSize": 500})))
            logs.append((scenario, ts, consumer, "INFO",
                        "Processed batch of 100 records", Jsonb({})))
        if ts == deploy:
            logs.append((scenario, ts, producer, "INFO",
                        "Deployed version 2.4.0", Jsonb({"version": "2.4.0"})))
        if ts > deploy:
            logs.append((scenario, ts, producer, "ERROR",
                        "PutRecords failed: ProvisionedThroughputExceededException",
                        Jsonb({
                            "shardId": hot,
                            "partitionKey": "tenant-acme",
                            "failedRecordCount": 262_000,
                            "retriesExhausted": True,
                        })))
        ts += timedelta(minutes=1)

    #Ressources:
    resources = [
        (scenario, stream, "kinesis_stream", Jsonb({
            "shardCount": 8,
            "streamMode": "PROVISIONED",
            "retentionPeriodHours": 24,
        })),
        (scenario, producer, "service", Jsonb({
            "version": "2.4.0",
            "partitionKeyField": "tenant_id",
            "maxRetries": 3,
            "deployHistory": [
                {"version": "2.3.1", "partitionKeyField": "user_id",
                "deployedAt": "2026-02-20T10:00:00Z"},
                {"version": "2.4.0", "partitionKeyField": "tenant_id",
                "deployedAt": "2026-03-11T14:00:00Z"},
            ],
        })),
        (scenario, consumer, "lambda_function", Jsonb({
            "runtime": "python3.12",
            "eventSourceMapping": {
                "eventSourceArn": f"arn:aws:kinesis:us-east-1:123456789012:stream/{stream}",
                "batchSize": 100,
                "startingPosition": "LATEST",
                "maximumRetryAttempts": 3,
                "bisectBatchOnFunctionError": True,
                "destinationConfig": {"onFailure": {"destination": "arn:aws:sqs:us-east-1:123456789012:clickstream-dlq"}},
            },
        })),
    ]
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO metrics (scenario_id, name, dimension, ts, value) VALUES (%s, %s, %s, %s, %s)",
            metrics,
        )
        cur.executemany(
            "INSERT INTO log_events (scenario_id, ts, source, level, message, fields) VALUES (%s, %s, %s, %s, %s, %s)",
            logs,
        )
        cur.executemany(
            "INSERT INTO resources (scenario_id, resource_id, kind, config) VALUES (%s, %s, %s, %s)",
            resources,
        )

def seed_kinesis_silent_drop(conn, rng):
    scenario = "kinesis-silent-drop"
    start = datetime(2026, 3, 12, 13, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    shards = [f"shardId-{i:03d}" for i in range(4)]
    stream = "orders-events"
    consumer = "orders-sink"
    warehouse = "orders-warehouse"

    for table in ("metrics", "log_events", "resources"):
        conn.execute(f"DELETE FROM {table} WHERE scenario_id = %s", (scenario,))
    conn.execute("DELETE FROM scenarios WHERE id = %s", (scenario,))

    conn.execute(
        """
        INSERT INTO scenarios (id, title, symptom, root_cause, window_start, window_end)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (
            scenario,
            "Silent record loss from capped retries with no failure destination",
            "Reconciliation shows about 0.2% of this afternoon's orders never "
            "reached the warehouse. No alarms fired.",
            "orders-sink's event source mapping has maximumRetryAttempts=2 and no "
            "on-failure destination. Writes to orders-warehouse time out "
            "intermittently; batches that fail 3 attempts in a row are discarded "
            "by Lambda with no record, about 2 batches (200 records) per minute. "
            "IteratorAge stays healthy because discarded batches do not block the shard.",
            start,
            end,
        ),
    )

    # Metrics: every dashboard looks healthy
    metrics = []
    ts = start
    while ts <= end:
        for shard in shards:
            metrics.append((scenario, "IncomingRecords", shard, ts,
                            30_000 + rng.uniform(-1_000, 1_000)))
            metrics.append((scenario, "IteratorAge", shard, ts,
                            200 + rng.uniform(-50, 50)))
        metrics.append((scenario, "Invocations", consumer, ts,
                         1_206 + rng.uniform(-20, 20)))
        metrics.append((scenario, "Errors", consumer, ts, 8))
        ts += timedelta(minutes=1)

    # Logs: failures are logged, drops are not
    error_msg = "Batch failed: write to orders-warehouse timed out after 3000ms"
    logs = []
    ts = start
    while ts < end:
        if ts.minute % 5 == 0:
            logs.append((scenario, ts, consumer, "INFO",
                         "Processed 100 batches", Jsonb({})))

        # 2 batches per minute fail all 3 attempts, then vanish (dropped)
        for b in range(2):
            shard = shards[rng.randrange(len(shards))]
            seq = str(rng.getrandbits(160))
            for attempt in range(3):
                logs.append((scenario, ts + timedelta(seconds=b * 20 + attempt * 5 + 5),
                             consumer, "ERROR", error_msg,
                             Jsonb({"shardId": shard,
                                    "batchFirstSequenceNumber": seq,
                                    "batchSize": 100})))

        # 2 batches per minute fail once, then succeed on retry
        for b in range(2):
            shard = shards[rng.randrange(len(shards))]
            seq = str(rng.getrandbits(160))
            logs.append((scenario, ts + timedelta(seconds=45 + b * 5),
                         consumer, "ERROR", error_msg,
                         Jsonb({"shardId": shard,
                                "batchFirstSequenceNumber": seq,
                                "batchSize": 100})))
        ts += timedelta(minutes=1)

    # Resources: only the consumer's config shows the problem
    resources = [
        (scenario, stream, "kinesis_stream", Jsonb({
            "shardCount": 4,
            "streamMode": "PROVISIONED",
            "retentionPeriodHours": 24,
        })),
        (scenario, consumer, "lambda_function", Jsonb({
            "runtime": "python3.12",
            "timeoutSeconds": 30,
            "eventSourceMapping": {
                "eventSourceArn": f"arn:aws:kinesis:us-east-1:123456789012:stream/{stream}",
                "batchSize": 100,
                "startingPosition": "LATEST",
                "maximumRetryAttempts": 2,
                "maximumRecordAgeInSeconds": -1,
                "bisectBatchOnFunctionError": False,
                "destinationConfig": {"onFailure": None},
            },
        })),
        (scenario, warehouse, "dynamodb_table", Jsonb({
            "billingMode": "PAY_PER_REQUEST",
            "tableStatus": "ACTIVE",
        })),
    ]

    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO metrics (scenario_id, name, dimension, ts, value) VALUES (%s, %s, %s, %s, %s)",
            metrics,
        )
        cur.executemany(
            "INSERT INTO log_events (scenario_id, ts, source, level, message, fields) VALUES (%s, %s, %s, %s, %s, %s)",
            logs,
        )
        cur.executemany(
            "INSERT INTO resources (scenario_id, resource_id, kind, config) VALUES (%s, %s, %s, %s)",
            resources,
        )


def seed(url):
    rng = random.Random(42)
    with psycopg.connect(url) as conn:
        with conn.transaction():
            seed_kinesis_poison_record(conn, rng)
            seed_kinesis_hot_partition(conn, rng)
            seed_kinesis_silent_drop(conn, rng)
    print("seeded all scenarios")

if __name__ == "__main__":
    from engine_project.config import settings
    seed(settings.database_url)



