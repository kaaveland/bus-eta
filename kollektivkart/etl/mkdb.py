"""
Export the tables the webapp needs from the lake into stats.db.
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


def run_job(db: DuckDBPyConnection, root: str):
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
