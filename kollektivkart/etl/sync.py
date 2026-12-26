import logging
from datetime import date, timedelta

from duckdb import DuckDBPyConnection
from google.cloud import bigquery
from pyarrow import Table

from . import lake

_fetch_arrivals = """
SELECT
  recordedAtTime,
  lineRef,
  directionRef,
  operatingDate,
  serviceJourneyId,
  operatorRef,
  extraJourney,
  journeyCancellation,
  stopPointRef,
  sequenceNr,
  originName,
  destinationName,
  extraCall,
  stopCancellation,
  aimedArrivalTime,
  arrivalTime,
  aimedDepartureTime,
  departureTime,
  dataSource,
  dataSourceName,
  estimated
FROM `ent-data-sharing-ext-prd.realtime_siri_et.realtime_siri_et_last_recorded`
WHERE operatingDate = @operating_date
"""


def fetch_arrivals_partition(client: bigquery.Client, partition: date) -> Table:
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("operating_date", "DATE", partition)
        ]
    )
    return client.query(_fetch_arrivals, job_config=job_config).to_arrow()


_fetch_quays = """
SELECT
  id,
  version,
  publicCode,
  name,
  shortName,
  description,
  location_longitude,
  location_latitude,
  stopPlaceRef
FROM `ent-data-sharing-ext-prd.national_stop_registry.quays_last_version`
"""


def fetch_quays(client: bigquery.Client) -> Table:
    return client.query(_fetch_quays).to_arrow()


_fetch_stops = """
SELECT
  id,
  version,
  publicCode,
  transportMode,
  name,
  shortName,
  description,
  location_longitude,
  location_latitude,
  topographicPlaceRef,
  alternativeNames,
  tariffZoneRefs,
  fareZoneRefs,
  validBetween,
  parentRef
FROM `ent-data-sharing-ext-prd.national_stop_registry.stop_places_last_version`
"""


def fetch_stops(client: bigquery.Client) -> Table:
    return client.query(_fetch_stops).to_arrow()


def _replace_all_from_arrow(db: DuckDBPyConnection, table: str, data: Table):
    db.register("batch", data)
    try:
        lake.replace_all(db, table, "from batch")
    finally:
        db.unregister("batch")


def sync_stops(client: bigquery.Client, db: DuckDBPyConnection):
    _replace_all_from_arrow(db, "stops", fetch_stops(client))


def sync_quays(client: bigquery.Client, db: DuckDBPyConnection):
    _replace_all_from_arrow(db, "quays", fetch_quays(client))


def sync_arrivals(
    client: bigquery.Client,
    db: DuckDBPyConnection,
    from_date: date,
    to_date: date,
):
    wanted = {
        from_date + timedelta(days=i)
        for i in range((to_date - from_date) // timedelta(days=1))
    }
    need = wanted - lake.days_in(db, "arrivals")
    for partition in sorted(need):
        logging.info("Syncing %s from arrivals", partition.isoformat())
        batch = fetch_arrivals_partition(client, partition)
        db.register("batch", batch)
        try:
            lake.replace_day(db, "arrivals", partition, "from batch")
        finally:
            db.unregister("batch")


def run_job(
    client: bigquery.Client,
    db: DuckDBPyConnection,
    from_date: date,
    to_date: date,
):
    logging.info("Syncing stops from BQ")
    sync_stops(client, db)
    logging.info("Syncing quays from BQ")
    sync_quays(client, db)
    logging.info("Syncing arrivals from BQ")
    sync_arrivals(client, db, from_date, to_date)
