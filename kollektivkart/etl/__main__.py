"""
Run kollektivkart ETL jobs
"""

import logging
from argparse import ArgumentParser, RawDescriptionHelpFormatter
from datetime import date, timedelta

import psutil

from . import lake, leg_stats, legs, mkdb, stop_groups

parser = ArgumentParser(
    description=__doc__, formatter_class=RawDescriptionHelpFormatter
)

parser.add_argument(
    "--invalidate",
    action="store_true",
    help="Invalidate and recalculate all datasets except BQ",
)
parser.add_argument(
    "--max-cpus",
    default=psutil.cpu_count(logical=False),
    help="Limit the number of CPU cores used",
    type=int,
)
parser.add_argument(
    "--memory-limit-gb",
    default=int(0.8 * psutil.virtual_memory().available / 1e9),
    help="GB of memory to allow DuckDB (default 80%% of available)",
    type=int,
)
parser.add_argument(
    "--from-date",
    default="2024-01-01",
    type=date.fromisoformat,
    help="Which date to start retrieving/invalidating from",
)
parser.add_argument(
    "--skip-bq", action="store_true", help="Do not fetch new data in BigQuery"
)
parser.add_argument(
    "--skip-maintenance",
    action="store_true",
    help="Do not merge small files or delete files from expired snapshots",
)
parser.add_argument(
    "--keep-days",
    default=7,
    type=int,
    help="Days to keep expired snapshots and their files (default 7)",
)
parser.add_argument(
    "--batch-days",
    default=1,
    type=int,
    help="Days to process per query when calculating legs (default 1; 7 is ~12%% faster but needs ~70%% more memory)",
)
parser.add_argument(
    "--catalog", help="Lake catalog file (default {data}/catalog.sqlite)"
)
parser.add_argument("--data-path", help="Lake data files folder (default {data}/lake/)")
parser.add_argument(
    "data", help="Folder for the lake and the stats.db the webapp reads", type=str
)


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    opts = parser.parse_args()
    root = opts.data
    logging.info(
        "Allow resource usage: cpu=%s ram=%sGB", opts.max_cpus, opts.memory_limit_gb
    )
    db = lake.connect(
        opts.catalog or lake.default_catalog(root),
        opts.data_path or lake.default_data_path(root),
        threads=opts.max_cpus,
        memory_limit_gb=opts.memory_limit_gb,
    )
    lake.create_schema(db)
    from_date = opts.from_date
    if not opts.skip_bq:
        from google.cloud.bigquery import Client

        from . import sync

        sync.run_job(
            Client(),
            db,
            from_date=from_date,
            to_date=date.today() - timedelta(days=1),
        )
    stop_groups.run_job(db)
    if opts.invalidate:
        logging.info("Invalidate downstream of BQ")
    legs.run_job(db, opts.invalidate, from_date=from_date, batch_days=opts.batch_days)
    leg_stats.run_job(db, opts.invalidate, from_date=from_date)
    mkdb.run_job(db, root)
    if not opts.skip_maintenance:
        lake.maintain(db, keep_days=opts.keep_days)


if __name__ == "__main__":
    main()
