"""
arrivals -> valid_journeys -> clean_arrivals (view) -> route_name, legs, calls

Each step works one operatingDate at a time, and only on days that its
source has and its destination lacks (or every day from `from_date` when
invalidating).
"""

import logging
from datetime import date

from duckdb import DuckDBPyConnection

from . import lake

# A journey is valid when it is not cancelled, none of its calls are extra,
# and the time between two calls never differs from the plan by 2 hours or more.
# This drops the whole journey. Estimated and cancelled calls only drop legs:
# many good journeys have one. The Parquet-based ETL used a running bool_or
# over an ordered window, which kept the calls before the first bad one.
_valid_journeys = """
with calls as (
  from arrivals
  select
    operatingDate,
    serviceJourneyId,
    dataSource,
    lineRef,
    directionRef,
    extraCall,
    journeyCancellation,
    coalesce(extract(epoch from arrivalTime - coalesce(
      lag(arrivalTime) over journey,
      lag(departureTime) over journey
    )), 0) as actual_gap,
    coalesce(extract(epoch from aimedArrivalTime - coalesce(
      lag(aimedArrivalTime) over journey,
      lag(aimedDepartureTime) over journey
    )), 0) as planned_gap
  where operatingDate between $first and $last
    and not coalesce(stopCancellation, false)
  window journey as (
    partition by serviceJourneyId, operatingDate
    order by sequenceNr, recordedAtTime desc, aimedArrivalTime desc
  )
)
from calls
select
  operatingDate,
  serviceJourneyId,
  any_value(dataSource) as dataSource,
  any_value(lineRef) as lineRef,
  any_value(directionRef) as directionRef,
  count(*) as calls
group by operatingDate, serviceJourneyId
having not (
  bool_or(extraCall)
  or bool_or(journeyCancellation)
  or bool_or(abs(actual_gap - planned_gap) > 7200)
)
"""

_route_name = """
with journeys as (
  from batch_arrivals
  select
    operatingDate,
    dataSource,
    serviceJourneyId,
    lineRef,
    directionRef,
    max_by(stop, sequenceNr) as destination,
    min_by(stop, sequenceNr) as origin
  group by all
), counts as (
  from journeys
  select
    operatingDate,
    dataSource,
    lineRef,
    directionRef,
    destination,
    origin,
    count(*) as count
  group by all
)
-- The most common origin and destination pair, with ties broken by name so
-- that the result (and the canonical direction derived from it) is stable.
from counts
select
  operatingDate,
  dataSource,
  lineRef,
  directionRef,
  destination,
  origin
qualify row_number() over (
  partition by operatingDate, dataSource, lineRef, directionRef
  order by count desc, destination, origin
) = 1
"""

_legs = """
with canonical as (
    -- Only the lines in this batch; the window is per line, so this is safe
    from route_name
    semi join (
      select distinct dataSource, lineRef from batch_arrivals
    ) batch_lines using (dataSource, lineRef)
    select
      operatingDate, lineRef, dataSource, directionRef,
      -- The directionRef seen first, ties broken by name
      min_by(directionRef, {'day': operatingDate, 'ref': directionRef}) over (
        partition by dataSource, lineRef, origin, destination
      ) as direction
), calls as (
  -- Each call, with the call before it on the same journey
  from batch_arrivals join canonical using(operatingDate, lineRef, dataSource, directionRef)
  select
    operatingDate,
    lineRef,
    dataSource,
    directionRef,
    canonical.direction as direction,
    serviceJourneyId,
    lag(sequenceNr) over w as sequenceNr,
    coalesce(lag(arrivalTime) over w, lag(departureTime) over w) as start_time,
    coalesce(lag(aimedArrivalTime) over w, lag(aimedDepartureTime) over w) as planned_start_time,
    arrivalTime,
    aimedArrivalTime,
    departureTime,
    aimedDepartureTime,
    stop as to_stop,
    lag(stop) over w as from_stop,
    stop_id as to_stop_id,
    lag(stop_id) over w as from_stop_id,
    estimated as to_estimated,
    lag(estimated) over w as from_estimated,
    lat as to_lat,
    lon as to_lon,
    lag(lat) over w as from_lat,
    lag(lon) over w as from_lon
  window w as (
    partition by operatingDate, serviceJourneyId order by sequenceNr asc
  )
), timed as (
  from calls
  select
    * exclude (
      planned_start_time, arrivalTime, aimedArrivalTime, departureTime, aimedDepartureTime,
      to_estimated, from_estimated
    ),
    (extract(epoch from arrivalTime - start_time)) :: int4 as actual_duration,
    (extract(epoch from aimedArrivalTime - planned_start_time)) :: int4 as planned_duration,
    (extract(epoch from coalesce(
      arrivalTime - aimedArrivalTime,
      departureTime - aimedDepartureTime))) :: int4 as delay
  where from_stop is not null and start_time is not null
    -- An estimated time is a prediction, not a recording
    and not coalesce(to_estimated, false) and not coalesce(from_estimated, false)
), plausible as (
  from timed
  select *, actual_duration - planned_duration as deviation
  where
    abs(delay) < 7200
    and planned_duration between 0 and 7200
    and abs(actual_duration - planned_duration) < 7200
    and actual_duration > 1
), placed as (
  -- The distance is only calculated for legs that passed the checks above
  from plausible
  select *, st_distance_spheroid(st_point(from_lon, from_lat), st_point(to_lon, to_lat)) :: int as air_distance_meters
)
from placed
where
  air_distance_meters > 0
  and (air_distance_meters / 1000) / (actual_duration / 3600) < 250
order by operatingDate, from_stop, lineRef
"""


# Sorted so that looking up one stop reads few row groups
_calls = """
from batch_arrivals
select
  operatingDate,
  dataSource,
  lineRef,
  directionRef,
  serviceJourneyId,
  sequenceNr,
  stop_id,
  aimedArrivalTime,
  aimedDepartureTime,
  -- Some feeds have placeholder times, such as year 1
  case when abs(extract(epoch from arrivalTime - aimedArrivalTime)) < 7200
    then extract(epoch from arrivalTime - aimedArrivalTime) :: int4 end as arrival_delay,
  case when abs(extract(epoch from departureTime - aimedDepartureTime)) < 7200
    then extract(epoch from departureTime - aimedDepartureTime) :: int4 end as departure_delay,
  estimated
order by stop_id, operatingDate
"""


def _need(
    db: DuckDBPyConnection, source: str, dest: str, invalidate: bool, from_date: date
) -> list[date]:
    have = set() if invalidate else lake.days_in(db, dest)
    return sorted(d for d in lake.days_in(db, source) - have if d >= from_date)


def run_job(
    db: DuckDBPyConnection, invalidate: bool, from_date: date, batch_days: int = 1
):
    """
    Work through the needed days in batches of up to `batch_days` consecutive
    days. A week per batch is about 12% faster than a day, but needs about 70%
    more memory (6.4GB against 3.8GB at 4 threads and a 4GB DuckDB limit). Batching does not change the result: the canonical direction of a
    route comes from its earliest day, which later days in a batch cannot change.
    """
    need = _need(db, "arrivals", "valid_journeys", invalidate, from_date)
    logging.info("Need to find valid journeys for %s days", len(need))
    for first, last in lake.day_batches(need, batch_days):
        logging.info(
            "Find valid journeys for %s to %s", first.isoformat(), last.isoformat()
        )
        lake.replace_days(db, "valid_journeys", first, last, _valid_journeys)

    # route_name, legs and calls share a batch of clean arrivals
    need = sorted(
        set(_need(db, "valid_journeys", "legs", invalidate, from_date))
        | set(_need(db, "valid_journeys", "calls", invalidate, from_date))
    )
    logging.info("Need to calculate legs for %s days", len(need))
    for first, last in lake.day_batches(need, batch_days):
        logging.info("Calculate legs for %s to %s", first.isoformat(), last.isoformat())
        db.execute(
            "create or replace temp table batch_arrivals as "
            "from clean_arrivals where operatingDate between $first and $last",
            dict(first=first, last=last),
        )
        lake.replace_days(db, "route_name", first, last, _route_name)
        lake.replace_days(db, "legs", first, last, _legs)
        lake.replace_days(db, "calls", first, last, _calls)
    db.execute("drop table if exists batch_arrivals")
    db.execute(
        "create or replace table calls_range as "
        "select min(operatingDate) as first_date, max(operatingDate) as last_date "
        "from calls"
    )
