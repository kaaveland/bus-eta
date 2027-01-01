"""
legs -> leg_stats (monthly), plus the small lookup tables the webapp uses.
"""

import logging
from datetime import date

from duckdb import DuckDBPyConnection

from . import lake

_datasources = """
SELECT dataSource, max_by(dataSourceName, operatingDate) as dataSourceName
FROM arrivals
GROUP BY dataSource
"""

_datasource_lines = """
SELECT DISTINCT dataSource, lineRef
FROM legs
"""

_stop_line = """
SELECT DISTINCT lineRef, dataSource, from_stop, to_stop, from_stop_id, to_stop_id
FROM legs
"""


def write_lookups(db: DuckDBPyConnection):
    db.execute(f"create or replace table datasources as {_datasources}")
    db.execute(f"create or replace table datasource_line as {_datasource_lines}")
    db.execute(f"create or replace table stop_line as {_stop_line}")


def leg_stats_months(
    db: DuckDBPyConnection, invalidate: bool, from_date: date
) -> list[date]:
    available = lake.months_in(db, "legs", "operatingDate")
    if not available:
        return []
    if invalidate:
        need = available
    else:
        have = lake.months_in(db, "leg_stats", "month")
        # The latest month is still filling up, so always recalculate it.
        need = {max(available)} | (available - have)
    return sorted(m for m in need if m >= from_date)


# Reads legs with a range on operatingDate rather than date_trunc(...) = $month,
# so DuckLake can skip files outside the month. month_legs is used twice:
# without NOT MATERIALIZED, DuckDB keeps the whole month of legs in memory,
# which runs out of memory at 4GB.
#
# median and quantile_disc keep every value of a group in memory, so one month
# in one query needs more than 4GB too. Each month is therefore computed in
# buckets of from_stop; every group lands in exactly one bucket, so the result
# is the same. 4 buckets peak at about 1.6GB.
STATS_BUCKETS = 4

_leg_stats = """
with month_legs as not materialized (
  from legs
  select
    dataSource, from_stop, to_stop, start_time,
    actual_duration, delay, deviation, air_distance_meters,
    from_lat, from_lon, to_lat, to_lon,
    date_trunc('month', operatingDate) :: date as month
  where
    operatingDate >= $month and operatingDate < ($month + interval 1 month) :: date
    and hash(from_stop) % $buckets = $bucket
    and extract(weekday from start_time) != 0 and extract(weekday from start_time) != 6
), hourly as (
  from month_legs
  select
    dataSource,
    from_stop,
    to_stop,
    month,
    extract(hour from start_time) as hour,
    quantile_disc(
      actual_duration, .75
    ) as hourly_quartile,
    median(actual_duration) :: int2 as hourly_duration,
    median(delay) :: int2 as hourly_delay,
    median(deviation) :: int2 as hourly_deviation,
    mean(actual_duration) :: int2 as mean_hourly_duration,
    count(*) as hourly_count
  group by month, hour, dataSource, from_stop, to_stop
), monthly as (
  from month_legs
  select
    dataSource,
    from_stop,
    to_stop,
    month,
    median(actual_duration) :: int2 as monthly_duration,
      quantile_disc(
      actual_duration, .75
    ) as monthly_quartile,
    median(delay) :: int2 as monthly_delay,
    median(deviation) :: int2 as monthly_deviation,
    mean(actual_duration) :: int2 as mean_monthly_duration,
    count(*) as monthly_count,
    any_value(air_distance_meters) as air_distance_meters,
    any_value(from_lat) as from_lat,
    any_value(from_lon) as from_lon,
    any_value(to_lat) as to_lat,
    any_value(to_lon) as to_lon,
  group by month, dataSource, from_stop, to_stop
)
from hourly join monthly using(dataSource, from_stop, to_stop, month)
where hourly_count > 20 and air_distance_meters > 50
"""


def write_leg_stats(db: DuckDBPyConnection, invalidate: bool, from_date: date):
    for month in leg_stats_months(db, invalidate, from_date):
        logging.info("Write leg stats for %s", month.strftime("%Y-%m"))
        db.begin()
        try:
            db.execute("delete from leg_stats where month = $month", dict(month=month))
            for bucket in range(STATS_BUCKETS):
                db.execute(
                    f"insert into leg_stats by name ({_leg_stats})",
                    dict(month=month, buckets=STATS_BUCKETS, bucket=bucket),
                )
            db.commit()
        except Exception:
            lake.rollback_quietly(db)
            raise


def run_job(db: DuckDBPyConnection, invalidate: bool, from_date: date):
    logging.info("Write datasources, datasource lines and stops for lines")
    write_lookups(db)
    logging.info("Write leg stats")
    write_leg_stats(db, invalidate, from_date.replace(day=1))
