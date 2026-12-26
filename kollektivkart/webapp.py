import os

import duckdb
import flask
from flask import g, jsonify

from . import api

root = os.environ.get("PARQUET_LOCATION", "data")

# The tables the queries use, as views over the lake. They stand in for the
# tables that mkdb copies into stats.db.
_lake_views = """
create view leg_stats as from lake.leg_stats;
create view partitions as select distinct month from lake.leg_stats;
create view datasources as
  from lake.datasources
  semi join (select distinct dataSource from lake.leg_stats) used using (dataSource)
  select dataSource, dataSourceName;
create view datasource_line as from lake.datasource_line;
create view stop_line as from lake.stop_line;
create view calls as from lake.calls;
create view calls_range as from lake.calls_range;
create view stop_groups as from lake.stop_groups;
create view arrivals_stats as
  select
    min(operatingDate) as min_date,
    max(operatingDate) as max_date,
    count(*) as total_arrivals
  from lake.arrivals;
"""


def _connect_lake(catalog: str, data_path: str) -> duckdb.DuckDBPyConnection:
    """
    Attach the lake read-only. Every query reads the latest snapshot, so what
    the ETL commits is served without a restart.
    """
    config: dict[str, str | bool | int | float | list[str]] = {}
    if os.environ.get("DUCKDB_EXTENSION_DIRECTORY"):
        config["extension_directory"] = os.environ["DUCKDB_EXTENSION_DIRECTORY"]
    lake_db = duckdb.connect(":memory:", config=config)
    for extension in ["ducklake", "sqlite"]:
        lake_db.execute(f"install {extension}; load {extension};")
    lake_db.execute(
        f"attach 'ducklake:sqlite:{catalog}' as lake "
        f"(data_path '{data_path}', read_only, meta_journal_mode 'WAL')"
    )
    lake_db.execute(_lake_views)
    return lake_db


# No gunicorn --preload: the lake's SQLite catalog must not be shared across a fork
if os.environ.get("STATS_SOURCE", "stats.db") == "lake":
    db = _connect_lake(
        os.environ.get("LAKE_CATALOG", os.path.join(root, "catalog.sqlite")),
        os.environ.get("LAKE_DATA_PATH", os.path.join(root, "lake", "")),
    )
else:
    db = duckdb.connect(os.path.join(root, "stats.db"), read_only=True)
db.execute("set threads = 2;")
db.execute("set memory_limit = '512MB';")
server = flask.Flask(__name__)
server.register_blueprint(api.app, url_prefix="/api")


@server.before_request
def connect_db():
    g.db = db.cursor()


@server.after_request
def close_db(r):
    g.db.close()
    return r


@server.after_request
def set_route_header(r):
    # Expose the matched route pattern (never the concrete path) so Caddy can
    # log it and we can group request latency per endpoint. url_rule is None
    # when routing failed (404/405), in which case we leave the header out.
    # after_request also runs for responses from error handlers and for
    # unhandled exceptions turned into a 500.
    if flask.request.url_rule is not None:
        r.headers["X-Route"] = flask.request.url_rule.rule
    return r


@server.get("/ready")
def ready():
    return jsonify(dict(state="up"))
