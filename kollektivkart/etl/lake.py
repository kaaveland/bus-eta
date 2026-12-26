"""
The DuckLake that holds every ETL dataset.

The catalog is a SQLite file and the data files live in a folder beside it:

    {root}/catalog.sqlite   catalog (metadata, snapshots, file lists)
    {root}/lake/         Parquet data files, referenced relative to this folder

Both can be copied elsewhere (for example to object storage) and attached
again with a different DATA_PATH, because the catalog stores relative paths.

Day-partitioned datasets are refreshed one operatingDate at a time: delete
the day and insert it again in the same transaction, so every refresh is one
DuckLake snapshot and rerunning a day never duplicates rows.
"""

import logging
import os
from datetime import date

import duckdb
from duckdb import DuckDBPyConnection

LAKE = "lake"

_tables = """
create table if not exists arrivals (
  recordedAtTime timestamptz,
  lineRef varchar,
  directionRef varchar,
  operatingDate date,
  serviceJourneyId varchar,
  operatorRef varchar,
  extraJourney boolean,
  journeyCancellation boolean,
  stopPointRef varchar,
  sequenceNr bigint,
  originName varchar,
  destinationName varchar,
  extraCall boolean,
  stopCancellation boolean,
  aimedArrivalTime timestamptz,
  arrivalTime timestamptz,
  aimedDepartureTime timestamptz,
  departureTime timestamptz,
  dataSource varchar,
  dataSourceName varchar,
  estimated boolean
);

create table if not exists stops (
  id varchar,
  version bigint,
  publicCode varchar,
  transportMode varchar,
  name varchar,
  shortName varchar,
  description varchar,
  location_longitude double,
  location_latitude double,
  topographicPlaceRef struct("version" bigint, ref varchar),
  alternativeNames struct(name varchar)[],
  tariffZoneRefs struct("version" bigint, ref varchar)[],
  fareZoneRefs struct("version" bigint, ref varchar)[],
  validBetween struct("toDate" timestamptz, "fromDate" timestamptz),
  parentRef struct(ref varchar, "version" bigint)
);

create table if not exists quays (
  id varchar,
  version bigint,
  publicCode varchar,
  name varchar,
  shortName varchar,
  description varchar,
  location_longitude double,
  location_latitude double,
  stopPlaceRef varchar
);

-- One row per journey that passes the journey-level quality checks.
create table if not exists valid_journeys (
  operatingDate date,
  serviceJourneyId varchar,
  dataSource varchar,
  lineRef varchar,
  directionRef varchar,
  calls bigint
);

create table if not exists route_name (
  operatingDate date,
  dataSource varchar,
  lineRef varchar,
  directionRef varchar,
  destination varchar,
  origin varchar
);

create table if not exists legs (
  operatingDate date,
  lineRef varchar,
  dataSource varchar,
  directionRef varchar,
  direction varchar,
  serviceJourneyId varchar,
  sequenceNr bigint,
  start_time timestamptz,
  actual_duration integer,
  planned_duration integer,
  delay integer,
  deviation integer,
  to_stop varchar,
  from_stop varchar,
  to_lat double,
  to_lon double,
  from_lat double,
  from_lon double,
  air_distance_meters integer,
  -- Stop names are not unique
  from_stop_id varchar,
  to_stop_id varchar
);

-- Not partitioned: partitioned writes do not keep the stop_id order
create table if not exists calls (
  operatingDate date,
  dataSource varchar,
  lineRef varchar,
  directionRef varchar,
  serviceJourneyId varchar,
  sequenceNr bigint,
  stop_id varchar,
  aimedArrivalTime timestamptz,
  aimedDepartureTime timestamptz,
  -- Delays compress much better than timestamps
  arrival_delay integer,
  departure_delay integer,
  estimated boolean
);

-- Finding these in calls takes a second, too slow for the webapp
create table if not exists calls_range (first_date date, last_date date);

-- month is last, matching the column order of the old Parquet-based stats.db.
create table if not exists leg_stats (
  dataSource varchar,
  from_stop varchar,
  to_stop varchar,
  hour bigint,
  hourly_quartile integer,
  hourly_duration smallint,
  hourly_delay smallint,
  hourly_deviation smallint,
  mean_hourly_duration smallint,
  hourly_count bigint,
  monthly_duration smallint,
  monthly_quartile integer,
  monthly_delay smallint,
  monthly_deviation smallint,
  mean_monthly_duration smallint,
  monthly_count bigint,
  air_distance_meters integer,
  from_lat double,
  from_lon double,
  to_lat double,
  to_lon double,
  month date
);
"""

_added_columns = [
    ("legs", "from_stop_id", "varchar"),
    ("legs", "to_stop_id", "varchar"),
]

# Monthly partitions: a daily partition would give ~1300 folders per table.
# DuckLake also skips files using per-file min/max statistics, so a filter on
# a single operatingDate only reads the files that can contain that day.
_partitioned_by_month = [
    "arrivals",
    "valid_journeys",
    "route_name",
    "legs",
]

_views = """
create or replace view stopdata as
from stops join quays on stops.id = quays.stopPlaceRef
select
  quays.id as quay_id,
  stops.id as stop_id,
  coalesce(stops.location_latitude, quays.location_latitude) as lat,
  coalesce(stops.location_longitude, quays.location_longitude) as lon,
  coalesce(stops.name, quays.name) as name;

-- Arrivals from valid journeys, placed on a stop, with one row per
-- journey and stop. Filtering on operatingDate reaches the arrivals scan,
-- because every window here is partitioned by operatingDate.
create or replace view clean_arrivals as
with placed as (
  (from arrivals join stopdata on arrivals.stopPointRef = stopdata.quay_id select *)
  union all
  (from arrivals join stopdata on arrivals.stopPointRef = stopdata.stop_id select *)
)
from placed semi join valid_journeys using (operatingDate, serviceJourneyId)
select
  lineRef,
  directionRef,
  operatingDate,
  serviceJourneyId,
  operatorRef,
  extraJourney,
  name as stop,
  stop_id,
  lat,
  lon,
  sequenceNr,
  originName,
  destinationName,
  aimedArrivalTime,
  arrivalTime,
  aimedDepartureTime,
  departureTime,
  dataSource,
  dataSourceName,
  estimated
window stops as (
  partition by serviceJourneyId, operatingDate, stop_id, quay_id
  -- A call can be recorded more than once with the same sequenceNr: keep the latest
  order by sequenceNr, recordedAtTime desc, aimedArrivalTime desc
)
qualify
  row_number() over stops = 1
  -- After picking the latest record, so a reinstated call is kept
  and not coalesce(stopCancellation, false)
  and (
    (extract (epoch from coalesce(
        arrivalTime - aimedArrivalTime,
        departureTime - aimedDepartureTime))) is null
    or abs((extract (epoch from coalesce(
        arrivalTime - aimedArrivalTime,
        departureTime - aimedDepartureTime)))) < 7200
  );
"""


def default_catalog(root: str) -> str:
    return os.path.join(root, "catalog.sqlite")


def default_data_path(root: str) -> str:
    return os.path.join(root, "lake", "")


def connect(
    catalog: str,
    data_path: str,
    threads: int | None = None,
    memory_limit_gb: int | None = None,
) -> DuckDBPyConnection:
    """
    Open an in-memory DuckDB with the lake attached as `lake` and selected as
    the default database. Set DUCKDB_EXTENSION_DIRECTORY to load extensions
    from somewhere other than ~/.duckdb/extensions.
    """
    config: dict[str, str | bool | int | float | list[str]] = {}
    extension_directory = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
    if extension_directory:
        config["extension_directory"] = extension_directory
    db = duckdb.connect(":memory:", config=config)
    if threads:
        db.execute(f"set threads = {int(threads)}")
    if memory_limit_gb:
        db.execute(f"set memory_limit = '{int(memory_limit_gb)}GB'")
    db.execute("set preserve_insertion_order = false")
    for extension in ["ducklake", "sqlite", "spatial"]:
        db.execute(f"install {extension}; load {extension};")
    db.execute("set geometry_always_xy = true")
    # WAL lets readers (such as `mise run lake`) keep transactions open while
    # the ETL commits. In SQLite's default journal mode the commit fails.
    db.execute(
        f"attach 'ducklake:sqlite:{catalog}' as {LAKE} "
        f"(data_path '{data_path}', meta_journal_mode 'WAL')"
    )
    db.execute(f"use {LAKE}")
    return db


def create_schema(db: DuckDBPyConnection):
    existing = {
        row[0]
        for row in db.execute(
            "select table_name from duckdb_tables() where database_name = $lake",
            dict(lake=LAKE),
        ).fetchall()
    }
    # Trade off slower writes for smaller files
    db.execute(f"call {LAKE}.set_option('parquet_compression', 'zstd')")
    db.execute(_tables)
    for table, column, kind in _added_columns:
        db.execute(f"alter table {table} add column if not exists {column} {kind}")
    for table in set(_partitioned_by_month) - existing:
        db.execute(
            f"alter table {table} set partitioned by (year(operatingDate), month(operatingDate))"
        )
    db.execute(_views)


def days_in(db: DuckDBPyConnection, table: str) -> set[date]:
    return {
        row[0]
        for row in db.execute(f"select distinct operatingDate from {table}").fetchall()
    }


def months_in(db: DuckDBPyConnection, table: str, column: str) -> set[date]:
    return {
        row[0]
        for row in db.execute(
            f"select distinct date_trunc('month', {column}) :: date from {table}"
        ).fetchall()
    }


def rollback_quietly(db: DuckDBPyConnection):
    try:
        db.rollback()
    except duckdb.TransactionException:
        pass  # A failed commit has already rolled back


def day_batches(days: list[date], max_days: int) -> list[tuple[date, date]]:
    """
    Group sorted days into (first, last) ranges of consecutive days, at most
    `max_days` long and never crossing a month boundary, so each batch writes
    into a single partition.
    """
    batches: list[tuple[date, date]] = []
    for day in days:
        if batches:
            first, last = batches[-1]
            if (
                (day - last).days == 1
                and (day - first).days < max_days
                and (day.year, day.month) == (first.year, first.month)
            ):
                batches[-1] = (first, day)
                continue
        batches.append((day, day))
    return batches


def replace_days(
    db: DuckDBPyConnection, table: str, first: date, last: date, query: str
):
    """
    Replace the operatingDates from `first` to `last` (inclusive) of `table`
    with the rows of `query`, which can refer to the range as $first and
    $last. Runs in its own transaction.
    """
    params = dict(first=first, last=last)
    db.begin()
    try:
        db.execute(
            f"delete from {table} where operatingDate between $first and $last", params
        )
        db.execute(
            # No parentheses: they would lose the query's order by
            f"insert into {table} by name {query}",
            {k: v for k, v in params.items() if f"${k}" in query} or None,
        )
        db.commit()
    except Exception:
        rollback_quietly(db)
        raise


def replace_day(db: DuckDBPyConnection, table: str, day: date, query: str):
    replace_days(db, table, day, day, query)


def replace_all(db: DuckDBPyConnection, table: str, query: str, **params):
    db.begin()
    try:
        db.execute(f"delete from {table}")
        db.execute(f"insert into {table} by name ({query})", params or None)
        db.commit()
    except Exception:
        rollback_quietly(db)
        raise


def maintain(db: DuckDBPyConnection, keep_days: int):
    """
    Merge the small daily files, then forget snapshots and delete the files
    that only older snapshots use. Anything that still needs files from an
    older snapshot (such as a copy of the catalog in a backup) has `keep_days`
    days before those files are deleted.
    """
    logging.info("Merge small data files")
    db.execute(f"call ducklake_merge_adjacent_files('{LAKE}')")
    logging.info("Expire snapshots and delete files older than %s days", keep_days)
    db.execute(
        f"call ducklake_expire_snapshots('{LAKE}', older_than => now() - to_days({int(keep_days)}))"
    )
    db.execute(
        f"call ducklake_cleanup_old_files('{LAKE}', older_than => now() - to_days({int(keep_days)}))"
    )
