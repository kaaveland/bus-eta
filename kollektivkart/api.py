import sys
from datetime import UTC, date, datetime, timedelta

import orjson
import pandas as pd
from flask import Response, g, jsonify, request
from flask.blueprints import Blueprint
from pandas.api.types import is_numeric_dtype

from . import queries

app = Blueprint("api", __name__)


@app.after_request
def set_headers(response: Response) -> Response:
    response.headers.add("Access-Control-Allow-Origin", "*")
    response.headers.add("Access-Control-Allow-Methods", "GET,OPTIONS")
    response.headers["Cache-Control"] = "public, max-age=5400"
    response.headers["Expires"] = (
        datetime.now(UTC) + timedelta(seconds=5400)
    ).strftime("%a, %d %b %Y %H:%M:%S GMT")
    response.headers.add("Vary", "line_ref")
    response.headers.add("Vary", "data_source")
    return response


def columns(df: pd.DataFrame) -> dict[str, object]:
    return {
        column: df[column].to_numpy()
        if is_numeric_dtype(df[column])
        else df[column].tolist()
        for column in df.columns
    }


def json_response(data: object, status: int = 200) -> Response:
    resp = orjson.dumps(data, option=orjson.OPT_SERIALIZE_NUMPY | orjson.OPT_NAIVE_UTC)
    return Response(resp, status=status, content_type="application/json")


def to_json(df: pd.DataFrame) -> Response:
    return json_response(columns(df))


@app.route("/hot-spots/<int:year>/<int:month>/<int:hour>")
def hot_spots(year: int, month: int, hour: int) -> Response:
    partition = date(year, month, 1)
    data = queries.hot_spots(g.db, partition, hour, limit=1000)
    return to_json(data)


@app.route("/leg-stats/<int:year>/<int:month>/<int:hour>/<datasource>")
def leg_stats(year: int, month: int, hour: int, datasource: str) -> Response:
    partition = date(year, month, 1)
    line_ref = request.args.get("line_ref")
    data = queries.legs(g.db, partition, hour, datasource, line_ref)
    return to_json(data)


@app.route(
    "/comparison/<int:cur_year>/<int:cur_month>/<int:prev_year>/<int:prev_month>/<int:hour>"
)
def comparison(
    cur_year: int, cur_month: int, prev_year: int, prev_month: int, hour: int
) -> Response:
    data_source = request.args.get("data_source")
    line_ref = request.args.get("line_ref")
    cur = date(cur_year, cur_month, 1)
    prev = date(prev_year, prev_month, 1)
    data = queries.comparisons(
        g.db,
        prev_month=prev,
        cur_month=cur,
        hour=hour,
        data_source=data_source,
        line_ref=line_ref,
        limit=2000,
    )
    return to_json(data)


@app.route("/datasource-names")
def datasources() -> Response:
    return jsonify(queries.datasources_by_name(g.db))


@app.route("/partitions")
def partitions() -> Response:
    return jsonify(
        [
            {"year": d.year, "month": d.month}
            for d in queries.months(g.db)
            # Hide partitions that have too little data
            if d <= date.today() - timedelta(days=7)
        ]
    )


def label_key(label: str) -> tuple[int, str]:
    try:
        return int(label.split("_")[-1]), label
    except ValueError:
        return sys.maxsize, label


@app.route("/lines/<datasource>")
def lines(datasource: str) -> Response:
    data = (
        {"label": label, "line_ref": ref}
        for label, ref in queries.lines_for_datasource(g.db, datasource).items()
    )
    return jsonify(sorted(data, key=lambda item: label_key(item["label"])))


def get_stats() -> dict[str, object]:
    start, end = queries.min_max_date(g.db)
    return dict(
        memory=queries.duckdb_memory(g.db),
        leg_count=queries.total_transports(g.db),
        arrivals_count=queries.total_arrivals(g.db),
        date_range=dict(start=start.isoformat(), end=end.isoformat()),
        aggregated_count=queries.leg_stat_count(g.db),
    )


@app.route("/stats")
def stats() -> Response:
    return jsonify(get_stats())


@app.route("/ready")
def readycheck():
    _, latest_data = queries.min_max_date(g.db)
    stale = latest_data < date.today() - timedelta(days=3)
    response = dict(status="up", data_date=latest_data.isoformat(), stale=stale)
    return Response(
        orjson.dumps(response),
        status=500 if stale else 200,
        content_type="application/json",
    )


PLANNER_DAYS = 90


@app.route("/planner/stops")
def planner_stops() -> Response:
    text = request.args.get("q", "").strip()
    latest = queries.latest_call_date(g.db)
    if len(text) < 2 or latest is None:
        return json_response([])
    found = queries.search_stop_groups(g.db, text, since=latest - timedelta(days=14))
    return json_response(found)


@app.route("/planner/trips/<from_group>/<to_group>")
def planner_trips(from_group: str, to_group: str) -> Response:
    origin = queries.stop_group(g.db, from_group)
    destination = queries.stop_group(g.db, to_group)
    latest = queries.latest_call_date(g.db)
    if origin is None or destination is None or latest is None:
        return json_response(dict(error="unknown stop"), status=404)
    first = latest - timedelta(days=PLANNER_DAYS - 1)
    start = request.args.get("start", 0, type=int)
    end = request.args.get("end", 2 * 86400, type=int)
    trips = queries.planner_trips(
        g.db, origin[1], destination[1], first, latest, start=start, end=end
    )
    return json_response(
        {
            "from": dict(id=from_group, name=origin[0]),
            "to": dict(id=to_group, name=destination[0]),
            "first": first.isoformat(),
            "last": latest.isoformat(),
            "trips": columns(trips),
        }
    )
