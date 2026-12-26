"""
Maintain the lake without running the ETL: merge small data files, then
forget snapshots older than --keep-days and delete the files only they use.
The ETL does the same at the end of every run, unless --skip-maintenance.
"""

import logging
from argparse import ArgumentParser, RawDescriptionHelpFormatter

from . import lake

parser = ArgumentParser(
    description=__doc__, formatter_class=RawDescriptionHelpFormatter
)
parser.add_argument("root", help="Folder that holds the lake (catalog and data files)")
parser.add_argument("--catalog", help="Catalog file (default {root}/catalog.sqlite)")
parser.add_argument("--data-path", help="Data files folder (default {root}/lake/)")
parser.add_argument(
    "--keep-days",
    default=7,
    type=int,
    help="Days to keep expired snapshots and their files (default 7; 0 frees the space now)",
)
parser.add_argument("--memory-limit-gb", type=int, default=None)
parser.add_argument("--max-cpus", type=int, default=None)


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    opts = parser.parse_args()
    db = lake.connect(
        opts.catalog or lake.default_catalog(opts.root),
        opts.data_path or lake.default_data_path(opts.root),
        threads=opts.max_cpus,
        memory_limit_gb=opts.memory_limit_gb,
    )
    lake.maintain(db, keep_days=opts.keep_days)


if __name__ == "__main__":
    main()
