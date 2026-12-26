"""
Export the tables the webapp needs from the lake into stats.db, and stops
and quays to Parquet for other apps that read the data folder.
"""

import logging
import os
import tempfile

from duckdb import DuckDBPyConnection

_tables = """
create table stats.leg_stats as
  from leg_stats select * order by month, hour, dataSource;
create table stats.partitions as
  select distinct month from stats.leg_stats order by month;
create table stats.datasources as
  from datasources join stats.leg_stats using(dataSource)
  select distinct dataSource, dataSourceName;
create table stats.datasource_line as from datasource_line;
create table stats.stop_line as from stop_line;
create table stats.arrivals_stats as
  select
    min(operatingDate) as min_date,
    max(operatingDate) as max_date,
    count(*) as total_arrivals
  from arrivals;
"""


def export_parquet(db: DuckDBPyConnection, root: str, table: str):
    """
    Write `table` to {root}/{table}.parquet for other apps that read the data
    folder (forsinka reads stops and quays). The file is written next to the
    destination and renamed into place, so readers never see a partial file.
    """
    dest = os.path.join(root, f"{table}.parquet")
    (fd, tmp) = tempfile.mkstemp(suffix=".parquet.tmp", dir=root)
    os.close(fd)
    try:
        db.execute(f"copy {table} to '{tmp}' (format parquet)")
        os.replace(tmp, dest)
        logging.info("Placed %s at %s", table, dest)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def run_job(db: DuckDBPyConnection, root: str):
    for table in ["stops", "quays"]:
        export_parquet(db, root, table)
    (fd, db_f) = tempfile.mkstemp(suffix=".db", dir=root)
    os.close(fd)
    os.unlink(db_f)
    logging.info("Created new duckdb file at %s", db_f)
    try:
        db.execute(f"attach '{db_f}' as stats")
        try:
            db.execute(_tables)
        finally:
            db.execute("detach stats")
        os.rename(db_f, os.path.join(root, "stats.db"))
        logging.info("Placed new duckdb file at %s", os.path.join(root, "stats.db"))
    finally:
        if os.path.exists(db_f):
            os.unlink(db_f)
