from datetime import date

import duckdb
import pandas as pd
from duckdb import DuckDBPyConnection


def datasources_by_name(db: DuckDBPyConnection) -> dict[str, str]:
    return {
        row[1]: row[0]
        for row
        # TODO: Fix SOF differently
        in db.query("""
        select dataSourceName, dataSource 
        from datasources 
        where dataSource != 'SOF' 
        order by dataSourceName""").fetchall()
    }


def lines_for_datasource(db: DuckDBPyConnection, data_source: str) -> dict[str, str]:
    return {
        row[0].split(":")[-1]: row[0]
        for row in db.query(
            """select lineRef from datasource_line 
               where dataSource = $data_source and regexp_matches(lineRef, '\\d+$')
               order by cast(regexp_extract(lineRef, '(\\d+)$') as int)""",
            params=dict(data_source=data_source),
        ).fetchall()
    }


def months(db: DuckDBPyConnection) -> list[date]:
    return [
        row[0]
        for row in db.query(
            "select month from partitions order by month asc"
        ).fetchall()
    ]


def legs(
    db: DuckDBPyConnection,
    month: date,
    hour: int,
    data_source: str,
    line_ref: str | None = None,
) -> pd.DataFrame:
    return (
        db.sql(
            """
SELECT distinct on (from_stop, to_stop, dataSource)
  from_stop || ' to ' || to_stop as name,
  from_stop,
  to_stop,
  air_distance_meters,
  from_lat,
  from_lon,
  to_lat,
  to_lon,    
  from_lat * .985 + to_lat * .015 as lat,
  from_lon * .985 + to_lon * .015 as lon,
  round(hourly_quartile / monthly_duration, 1) as rush_intensity,
  hourly_quartile as hourly_quartile,
  hourly_duration as hourly_duration,
  monthly_duration as monthly_duration,
  monthly_delay as monthly_delay,
  hourly_delay as hourly_delay,
  monthly_deviation as monthly_deviation,
  hourly_deviation as hourly_deviation,
  mean_hourly_duration,
  mean_monthly_duration,        
  monthly_count,
  hourly_count,
  dataSource as data_source,
FROM leg_stats JOIN stop_line USING (dataSource, from_stop, to_stop)
WHERE month = $month and hour = $hour and dataSource = $data_source AND ($line_ref is null OR $line_ref = stop_line.lineRef)
    """,
            params=dict(
                month=month, hour=hour, data_source=data_source, line_ref=line_ref
            ),
        )
        .df()
        .sort_values(by="rush_intensity", ascending=True)
    )


def hot_spots(
    db: DuckDBPyConnection, month: date, hour: int, limit: int = 1000
) -> pd.DataFrame:
    return (
        db.sql(
            """
    SELECT distinct on (from_stop, to_stop, dataSource)
      from_stop || ' to ' || to_stop as name,
      from_stop,
      to_stop,        
      air_distance_meters,
      from_lat,
      from_lon,
      to_lat,
      to_lon,  
      from_lat * .985 + to_lat * .015 as lat,
      from_lon * .985 + to_lon * .015 as lon,
      round(hourly_quartile / monthly_duration, 1) as rush_intensity,
      hourly_quartile as hourly_quartile,
      hourly_duration as hourly_duration,
      monthly_duration as monthly_duration,
      monthly_delay as monthly_delay,
      hourly_delay as hourly_delay,
      monthly_deviation as monthly_deviation,
      hourly_deviation as hourly_deviation,
      mean_hourly_duration,
      mean_monthly_duration,        
      monthly_count,
      hourly_count,
      dataSource as data_source
    FROM leg_stats
    WHERE month = $month and hour = $hour
    ORDER BY rush_intensity DESC
    LIMIT $limit
        """,
            params=dict(month=month, hour=hour, limit=limit),
        )
        .df()
        .sort_values(by="rush_intensity", ascending=True)
    )


def total_transports(db: DuckDBPyConnection) -> int:
    r = db.sql("select sum(hourly_count) as count from leg_stats").fetchall()
    return r[0][0]


def min_max_date(db: DuckDBPyConnection) -> tuple[date, date]:
    r = db.sql(
        """
    select min_date, max_date
    from arrivals_stats
    """
    ).fetchall()
    return tuple(r[0])


def total_arrivals(db: DuckDBPyConnection) -> int | None:
    try:
        r = db.sql(
            """
            select total_arrivals
            from arrivals_stats
        """
        ).fetchall()
        return r[0][0]
    except duckdb.Error:
        return None


def leg_stat_count(db: DuckDBPyConnection) -> int:
    return db.sql("select count(*) from leg_stats").fetchall()[0][0]


def duckdb_memory(db: DuckDBPyConnection) -> int:
    return db.sql("select sum(memory_usage_bytes) from duckdb_memory();").fetchall()[0][
        0
    ]


_comparisons = """
with prev as (
  from leg_stats where hour = $hour and month = $prev_month
), cur as (
  from leg_stats where hour = $hour and month = $cur_month
)
from prev join cur using(dataSource, from_stop, to_stop)
    join stop_line using(dataSource, from_stop, to_stop)
select distinct on (from_stop, to_stop, dataSource)
  from_stop || ' to ' || to_stop as name,
  cur.mean_hourly_duration - prev.mean_hourly_duration as net_change_seconds,
  (100 * (net_change_seconds :: int4) / 
    (cur.mean_hourly_duration + prev.mean_hourly_duration)) :: int4 as net_change_proportion,
  ((100 * net_change_seconds :: int4) / prev.mean_hourly_duration) :: int4 as net_change_pct,
  from_stop,
  to_stop,        
  cur.air_distance_meters,
  cur.from_lat,
  cur.from_lon,
  cur.to_lat,
  cur.to_lon,  
  cur.from_lat * .985 + cur.to_lat * .015 as lat,
  cur.from_lon * .985 + cur.to_lon * .015 as lon,
  cur.hourly_quartile as cur_hourly_quartile,
  prev.hourly_quartile as prev_hourly_quartile,
  cur.hourly_duration as cur_hourly_duration,
  prev.hourly_duration as prev_hourly_duration,
  cur.hourly_delay as cur_hourly_delay,
  prev.hourly_delay as prev_hourly_delay,
  cur.hourly_deviation as cur_hourly_deviation,
  prev.hourly_deviation as prev_hourly_deviation,
  cur.mean_hourly_duration as cur_mean_hourly_duration,
  prev.mean_hourly_duration as prev_mean_hourly_duration,
  cur.monthly_count as cur_month_count,
  prev.monthly_count as prev_monthly_count,
  cur.hourly_count as cur_hourly_count,
  prev.hourly_count as prev_hourly_count,
  dataSource as data_source,
  abs(net_change_proportion) as abs_net_change_proportion
where cur.month != prev.month
  and ($data_source is null or $data_source = dataSource)
  and ($line_ref is null OR $line_ref = stop_line.lineRef)
order by abs_net_change_proportion desc
"""


def comparisons(
    db: DuckDBPyConnection,
    prev_month: date,
    cur_month: date,
    hour: int,
    limit: int = 2000,
    data_source: str | None = None,
    line_ref: str | None = None,
) -> pd.DataFrame:
    params = dict(
        prev_month=prev_month,
        cur_month=cur_month,
        hour=hour,
        data_source=data_source,
        line_ref=line_ref,
    )
    return (
        db.sql(
            _comparisons + ("limit $limit;" if data_source is None else ";"),
            params={"limit": limit, **params} if data_source is None else params,
        )
        .df()
        .sort_values(by="abs_net_change_proportion")
    )


def latest_call_date(db: DuckDBPyConnection) -> date | None:
    # Until the ETL has written calls_range, the last day of arrivals is close
    return db.sql(
        "select coalesce("
        "(select max(last_date) from calls_range), "
        "(select max(max_date) from arrivals_stats))"
    ).fetchall()[0][0]


def _like_escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _line_label(line_ref: str) -> str:
    return line_ref.split(":")[-1].split("_")[-1]


_stop_group_candidates = """
select group_id, any_value(group_name) as group_name, list(stop_id) as stop_ids,
  avg(lat) as lat, avg(lon) as lon
from stop_groups
where stop_groups.group_name ilike $prefix escape '\\'
  or stop_groups.group_name ilike $word escape '\\'
  or stop_groups.name ilike $prefix escape '\\'
group by group_id
order by any_value(stop_groups.group_name ilike $prefix escape '\\') desc,
  length(any_value(stop_groups.group_name)), any_value(stop_groups.group_name)
limit 50
"""

_lines_at_stops = """
select stop_id, dataSource, lineRef, count(*) as calls
from calls
where operatingDate > $since and list_contains($stop_ids, stop_id)
group by all
"""


def search_stop_groups(
    db: DuckDBPyConnection, text: str, since: date, limit: int = 15
) -> list[dict]:
    """Stop groups whose name matches, with the lines that called there since `since`."""
    escaped = _like_escape(text)
    candidates = db.execute(
        _stop_group_candidates,
        dict(prefix=f"{escaped}%", word=f"% {escaped}%"),
    ).fetchall()
    stop_ids = [stop_id for c in candidates for stop_id in c[2]]
    if not stop_ids:
        return []
    group_of = {stop_id: c[0] for c in candidates for stop_id in c[2]}
    lines: dict[str, dict[tuple[str, str], int]] = {}
    for stop_id, data_source, line_ref, calls in db.execute(
        _lines_at_stops, dict(since=since, stop_ids=stop_ids)
    ).fetchall():
        per_group = lines.setdefault(group_of[stop_id], {})
        per_group[(data_source, line_ref)] = (
            per_group.get((data_source, line_ref), 0) + calls
        )
    found = []
    for group_id, name, _, lat, lon in candidates:
        if group_id not in lines:
            continue
        busiest = sorted(lines[group_id].items(), key=lambda kv: -kv[1])
        found.append(
            dict(
                id=group_id,
                name=name,
                lat=lat,
                lon=lon,
                data_sources=sorted({ds for (ds, _) in lines[group_id]}),
                lines=[_line_label(ref) for (_, ref), _ in busiest[:8]],
            )
        )
    return found[:limit]


def stop_group(db: DuckDBPyConnection, group_id: str) -> tuple[str, list[str]] | None:
    rows = db.execute(
        "select any_value(group_name), list(stop_id) from stop_groups where group_id = $id",
        dict(id=group_id),
    ).fetchall()
    if not rows or rows[0][0] is None:
        return None
    return rows[0][0], rows[0][1]


# Times are seconds after local midnight of the operating day, so a trip after
# midnight is past 86400. Measured times are null when the call was estimated.
_planner_trips = """
with a as (
  from calls
  where operatingDate between $first and $last and list_contains($from_ids, stop_id)
), b as (
  from calls
  where operatingDate between $first and $last and list_contains($to_ids, stop_id)
), trips as (
  select
    a.operatingDate,
    a.dataSource,
    a.lineRef,
    a.aimedDepartureTime as sched_dep,
    case when not a.estimated then a.aimedDepartureTime + to_seconds(a.departure_delay) end as dep,
    b.aimedArrivalTime as sched_arr,
    case when not b.estimated then b.aimedArrivalTime + to_seconds(b.arrival_delay) end as arr
  from a join b using (operatingDate, serviceJourneyId)
  where a.sequenceNr < b.sequenceNr and a.aimedDepartureTime is not null
    and epoch(timezone('Europe/Oslo', a.aimedDepartureTime) - a.operatingDate::timestamp)
      between $start and $end
  -- A journey that passes A several times is a departure from each pass
  qualify row_number() over (
    partition by a.operatingDate, a.serviceJourneyId, a.sequenceNr order by b.sequenceNr
  ) = 1
)
select
  strftime(operatingDate, '%Y-%m-%d') as date,
  isodow(operatingDate) as weekday,
  dataSource as data_source,
  lineRef as line_ref,
  epoch(timezone('Europe/Oslo', sched_dep) - operatingDate::timestamp)::int as sched_dep,
  epoch(timezone('Europe/Oslo', dep) - operatingDate::timestamp)::int as dep,
  epoch(timezone('Europe/Oslo', sched_arr) - operatingDate::timestamp)::int as sched_arr,
  epoch(timezone('Europe/Oslo', arr) - operatingDate::timestamp)::int as arr
from trips
order by date, sched_dep
"""


def planner_trips(
    db: DuckDBPyConnection,
    from_ids: list[str],
    to_ids: list[str],
    first: date,
    last: date,
    start: int = 0,
    end: int = 2 * 86400,
) -> pd.DataFrame:
    """Trips that leave A between `start` and `end`, in seconds after midnight."""
    df = db.execute(
        _planner_trips,
        dict(
            from_ids=from_ids,
            to_ids=to_ids,
            first=first,
            last=last,
            start=start,
            end=end,
        ),
    ).df()
    df["line"] = df["line_ref"].map(_line_label)
    return df
