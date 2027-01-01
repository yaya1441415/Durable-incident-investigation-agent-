from psycopg_pool import AsyncConnectionPool
from engine_project.agent.telemetry import PostgresTelemetrySource
from datetime import datetime, timezone
from collections import Counter
import asyncio

HOT = "kinesis-hot-partition"

def test_list_metrics(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            result = await source.list_metrics("kinesis-poison-record")

        assert len(result) == 1
        assert result[0].name == "IteratorAge"
        assert result[0].dimensions == ["shardId-000", "shardId-001", "shardId-002"]

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)
        
def test_get_metric(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 13, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 14, 0, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)
            points = await source.get_metric(
                "kinesis-poison-record",
                "IteratorAge",
                start,
                end
            )
            assert len(points) == 61
            for p in points:
                assert p.dimension is None
                assert 150 < p.value and 250 > p.value

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

# Can the test see the stuck shard. 
def test_get_metric_split_maximum(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 15, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 15, 10, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)
            points = await source.get_metric(
                        "kinesis-poison-record",
                        "IteratorAge",
                        start,
                        end, 
                        statistic="MAXIMUM",
                        split_by_dimension=True,
                    )

            assert len(points) == 33 # 11 minutes*3 
            for p in points:
                if p.dimension == "shardId-002":
                    assert p.value > 1_000_000
                else:
                    assert p.value < 300
        
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_get_metric_average_hides_stuck_shard(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 15, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 15, 10, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)

            avg_points = await source.get_metric(
                "kinesis-poison-record", "IteratorAge", start, end
            )

            split_points = await source.get_metric(
                "kinesis-poison-record", "IteratorAge", start, end,
                statistic="MAXIMUM",
                split_by_dimension=True,
            )

            shard2_points = [p for p in split_points if p.dimension == "shardId-002"]

            assert len(avg_points) == 11
            assert len(shard2_points) == 11
            for avg_p, max_p in zip(avg_points, shard2_points):
                assert avg_p.ts == max_p.ts
                assert avg_p.value < max_p.value / 2
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_get_metric_period_buckets(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 13, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 16, 0, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)
            points = await source.get_metric(
                        "kinesis-poison-record",
                        "IteratorAge",
                        start,
                        end, 
                        statistic="MAXIMUM",
                        split_by_dimension=True,
                        period_minutes=15
                    )

            assert len(points) == 39
        
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_get_metric_period_maximum_keeps_spike(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 13, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 16, 0, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)
            points = await source.get_metric(
                "kinesis-poison-record",
                "IteratorAge",
                start,
                end,
                statistic="MAXIMUM",
                split_by_dimension=True,
                period_minutes=15,
            )

            stuck = [p for p in points if p.dimension == "shardId-002"]
            healthy = [p for p in points if p.dimension != "shardId-002"]

            # the last bucket of the stuck shard keeps its huge max
            assert stuck[-1].value > 1_000_000

            #before the stall (14:15) the stuck looked normal
            assert stuck[0].value < 300

            # the other shards stay normal in every bucket
            for p in healthy:
                assert p.value < 300

def test_query_logs(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 14, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 16, 0, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)

            lines = await source.query_logs(
                        "kinesis-poison-record",
                        start,
                        end,
                        filter="parse"
                    )
        assert len(lines) > 0
        for line in lines:
            assert line.level == "ERROR"
            assert line.fields["shardId"] == "shardId-002"
        seqs = {line.fields["sequenceNumber"] for line in lines}
        assert len(seqs) == 1
    
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_query_logs_level_filter(db_url):
    # The query from the first end-to-end run, with level set: the whole
    # incident window on the stuck shard, but only ERROR lines.
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 13, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 16, 0, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)

            lines = await source.query_logs(
                "kinesis-poison-record", start, end,
                filter="shardId-002", level="ERROR",
            )

        assert len(lines) > 0
        for line in lines:
            assert line.level == "ERROR"

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_query_logs_limit_and_window(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            start = datetime(2026, 3, 10, 14, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 10, 16, 0, tzinfo=timezone.utc)
            source = PostgresTelemetrySource(pool)

            lines = await source.query_logs(
                "kinesis-poison-record", start, end, limit=5
            )

        assert len(lines) == 5
        for line in lines:
            assert start <= line.ts <= end

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_describe_resource(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)

            lam = await source.describe_resource(
                "kinesis-poison-record", "orders-consumer"
            )
            missing = await source.describe_resource(
                "kinesis-poison-record", "does-not-exist"
            )

        assert lam is not None
        assert lam.kind == "lambda_function"
        esm = lam.config["eventSourceMapping"]
        assert esm["maximumRetryAttempts"] == -1
        assert esm["bisectBatchOnFunctionError"] is False
        assert esm["destinationConfig"]["onFailure"] is None

        assert missing is None

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_hot_partition_full_seed(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            start = datetime(2026, 3, 11, 13, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 11, 14, 0, tzinfo=timezone.utc)
            points = await source.get_metric(
                HOT, "IncomingRecords", start, end, split_by_dimension=True
            )
        assert len(points) == 61 * 8
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_hot_partition_throttling_one_shard(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            start = datetime(2026, 3, 11, 14, 1, tzinfo=timezone.utc)
            end = datetime(2026, 3, 11, 14, 10, tzinfo=timezone.utc)
            points = await source.get_metric(
                HOT, "WriteProvisionedThroughputExceeded", start, end,
                statistic="MAXIMUM",
                split_by_dimension=True,
            )

            assert len(points) == 10 * 8
            for p in points:
                if p.dimension == "shardId-005":
                    assert p.value > 0
                else:
                    assert p.value == 0

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_hot_partition_capped_shard(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            start = datetime(2026, 3, 11, 14, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 11, 14, 10, tzinfo=timezone.utc)
            points = await source.get_metric(
                HOT, "IncomingRecords", start, end, split_by_dimension=True
            )

        hot_points = [p for p in points if p.dimension == "shardId-005"]
        assert len(hot_points) == 11
        for p in hot_points:
            assert p.value == 60_000
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

#the evidence for "batches silently dropped" really exists in the loop
# and it can be told apart from ordinary retries 
def test_silent_drop_retry_pattern(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            start = datetime(2026, 3, 12, 14, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 12, 14, 10, tzinfo=timezone.utc)
            lines = await source.query_logs(
                "kinesis-silent-drop", start, end, filter="timed out"
            )

        assert len(lines) == 10 * 8
        counts = Counter(line.fields["batchFirstSequenceNumber"] for line in lines)
        assert set(counts.values()) == {1, 3}

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_silent_drop_metrics_look_clean(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            start = datetime(2026, 3, 12, 13, 0, tzinfo=timezone.utc)
            end = datetime(2026, 3, 12, 16, 0, tzinfo=timezone.utc)
            points = await source.get_metric(
                "kinesis-silent-drop", "IteratorAge", start, end,
                statistic="MAXIMUM",
                split_by_dimension=True,
            )

        assert len(points) == 181 * 4
        for p in points:
            assert p.value < 300

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

def test_silent_drop_config(db_url):
    async def main():
        async with AsyncConnectionPool(db_url, open=False) as pool:
            source = PostgresTelemetrySource(pool)
            sink = await source.describe_resource("kinesis-silent-drop", "orders-sink")

        assert sink is not None
        esm = sink.config["eventSourceMapping"]
        assert esm["maximumRetryAttempts"] == 2
        assert esm["destinationConfig"]["onFailure"] is None
        assert esm["bisectBatchOnFunctionError"] is False

    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)

