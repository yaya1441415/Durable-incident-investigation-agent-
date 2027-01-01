#the AI investigates th evevidence of a reported 
#problem until it finds the cause, telemetry is that
#evidence, it's data the running system leaves 
#behind about itself.
from datetime import datetime
from typing import Literal, Protocol
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel


Statistic = Literal["AVERAGE", "MAXIMUM"]


class MetricInfo(BaseModel):
    name: str
    dimensions: list[str]

class MetricPoint(BaseModel):
    ts: datetime
    value: float
    dimension: str | None = None   # filled only when split

class LogLine(BaseModel):
    ts: datetime
    source: str
    level: str
    message: str
    fields: dict

class Resource(BaseModel):
    resource_id: str
    kind: str
    config: dict

#talks to the data, nvere heard of an LLM
class TelemetrySource(Protocol):

    async def list_metrics(self, scenario_id: str) -> list[MetricInfo]: ...

    async def get_metric(
        self,
        scenario_id: str,
        name: str,
        start: datetime,
        end: datetime,
        statistic: Statistic = "AVERAGE",
        split_by_dimension: bool = False,
        period_minutes: int = 1,
    ) -> list[MetricPoint]: ...

    async def query_logs(
        self,
        scenario_id: str,
        start: datetime,
        end: datetime,
        filter: str | None = None,
        level: str | None = None,
        limit: int = 100,
    ) -> list[LogLine]: ...

    async def describe_resource(
        self, scenario_id: str, resource_id: str
    ) -> Resource | None: ...

class PostgresTelemetrySource:
    def __init__(self, pool: AsyncConnectionPool):
        self.pool = pool

    async def list_metrics(self, scenario_id: str) -> list[MetricInfo]:
        async with self.pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT name,
                           COALESCE(
                               array_agg(DISTINCT dimension ORDER BY dimension)
                                   FILTER (WHERE dimension IS NOT NULL),
                               '{}'
                           ) AS dimensions
                    FROM metrics
                    WHERE scenario_id = %s
                    GROUP BY name
                    ORDER BY name
                    """,
                    (scenario_id,),
                )
                rows = await cur.fetchall()
        return [MetricInfo(**row) for row in rows]        

    #Answers what this metric look like,per bucket, in this time 
    #window?
    async def get_metric(
        self,
        scenario_id: str,
        name: str,
        start: datetime,
        end: datetime,
        statistic: Statistic = "AVERAGE",
        split_by_dimension: bool = False,
        period_minutes: int = 1,
    ) -> list[MetricPoint]:
        #Pick the MAth 
        fn = {"AVERAGE": "avg", "MAXIMUM": "max"}[statistic]
        #Pick the grouping
        if split_by_dimension:
            dim_select, group_by = "dimension", "1, 3"
        else:
            dim_select, group_by = "NULL", "1"

        async with self.pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                        SELECT date_bin(make_interval(mins => %s), ts, %s) AS ts, {fn}(value) AS value, {dim_select} AS dimension
                        FROM metrics
                        WHERE scenario_id = %s AND name = %s 
                        AND ts BETWEEN %s AND %s
                        GROUP BY {group_by}
                        ORDER BY ts, dimension
                    """,
                    (period_minutes, start, scenario_id, name, start, end),
                )
                rows = await cur.fetchall()
        return [MetricPoint(**row) for row in rows]

    #return log lines for a scenario in a time window, optionally only those containing
    #some text.
    async def query_logs(
        self, 
        scenario_id: str,
        start: datetime,
        end: datetime,
        filter: str | None = None,
        level: str | None = None,
        limit: int = 100,
    ) -> list[LogLine]:
        async with self.pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                """
                SELECT ts, source, level, message, fields
                FROM log_events
                WHERE scenario_id = %(scenario_id)s
                    AND ts BETWEEN %(start)s AND %(end)s
                    AND (
                        %(filter)s::text IS NULL
                        OR message      ILIKE '%%' || %(filter)s || '%%'
                        OR source       ILIKE '%%' || %(filter)s || '%%'
                        OR fields::text ILIKE '%%' || %(filter)s || '%%'
                        )
                    AND (%(level)s::text IS NULL OR level = %(level)s)
                ORDER BY ts
                LIMIT %(limit)s
                """,
                {"scenario_id": scenario_id,
                    "start": start,
                    "end": end,
                    "filter": filter,
                    "level": level,
                    "limit": limit,
                },
                )
                rows = await cur.fetchall()
        return [LogLine(**row) for row in rows]

    #    
    async def describe_resource(
        self, scenario_id: str, resource_id: str
    ) -> Resource | None:
        async with self.pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                """
                SELECT resource_id, kind, config
                FROM resources
                WHERE scenario_id = %s AND resource_id = %s
                """, (scenario_id, resource_id)
                )
                row = await cur.fetchone()
        return Resource(**row) if row else None
    