"""
Import arrivals, stops and quays from the Parquet layout of the old ETL into
the lake. Arrivals are imported a month at a time, and days that are already
in the lake are skipped, so the import can be stopped and run again.
Stops and quays are replaced.
"""

import logging
import os
from argparse import ArgumentParser, RawDescriptionHelpFormatter
from itertools import groupby

import duckdb

from . import lake

parser = ArgumentParser(
    description=__doc__, formatter_class=RawDescriptionHelpFormatter
)
parser.add_argument(
    "source",
    help="Folder with arrivals.parquet/operatingDate=.../, stops.parquet and quays.parquet",
)
parser.add_argument("root", help="Folder that holds the lake (catalog and data files)")
parser.add_argument("--catalog", help="Catalog file (default {root}/catalog.sqlite)")
parser.add_argument("--data-path", help="Data files folder (default {root}/lake/)")
parser.add_argument("--memory-limit-gb", type=int, default=None)


def import_arrivals(db: duckdb.DuckDBPyConnection, source: str):
    pattern = os.path.join(source, "arrivals.parquet", "*", "*.parquet")
    available = {
        row[0]
        for row in db.execute(
            "select distinct operatingDate from read_parquet($pattern, hive_partitioning = true)",
            dict(pattern=pattern),
        ).fetchall()
    }
    need = sorted(available - lake.days_in(db, "arrivals"))
    logging.info(
        "%s days of arrivals in %s, %s not in the lake",
        len(available),
        source,
        len(need),
    )
    for month, days in groupby(need, key=lambda d: d.replace(day=1)):
        days = list(days)
        files = [
            os.path.join(
                source,
                "arrivals.parquet",
                f"operatingDate={day.isoformat()}",
                "*.parquet",
            )
            for day in days
        ]
        logging.info(
            "Import %s days of arrivals for %s", len(days), month.strftime("%Y-%m")
        )
        db.execute(
            "insert into arrivals by name from read_parquet($files, hive_partitioning = true)",
            dict(files=files),
        )


def import_table(db: duckdb.DuckDBPyConnection, source: str, table: str):
    path = os.path.join(source, f"{table}.parquet")
    logging.info("Replace %s with %s", table, path)
    lake.replace_all(db, table, "from read_parquet($path)", path=path)


def run_job(db: duckdb.DuckDBPyConnection, source: str):
    lake.create_schema(db)
    import_table(db, source, "stops")
    import_table(db, source, "quays")
    import_arrivals(db, source)


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    opts = parser.parse_args()
    db = lake.connect(
        opts.catalog or lake.default_catalog(opts.root),
        opts.data_path or lake.default_data_path(opts.root),
        memory_limit_gb=opts.memory_limit_gb,
    )
    run_job(db, opts.source)


if __name__ == "__main__":
    main()
