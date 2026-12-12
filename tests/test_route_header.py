import importlib
import os
from datetime import date, timedelta

import duckdb
import flask
import pandas as pd
import pytest


@pytest.fixture(scope="session")
def webapp(tmp_path_factory):
    # webapp opens $PARQUET_LOCATION/stats.db read-only at import time,
    # so give it an empty database to open.
    root = tmp_path_factory.mktemp("data")
    duckdb.connect(str(root / "stats.db")).close()
    os.environ["PARQUET_LOCATION"] = str(root)
    return importlib.import_module("kollektivkart.webapp")


@pytest.fixture
def client(webapp):
    return webapp.server.test_client()


def test_path_parameters_give_pattern_not_concrete_path(client, monkeypatch):
    from kollektivkart import queries

    monkeypatch.setattr(
        queries, "hot_spots", lambda *args, **kwargs: pd.DataFrame({"x": [1]})
    )
    response = client.get("/api/hot-spots/2026/10/12")
    assert response.status_code == 200
    assert response.headers["X-Route"] == "/api/hot-spots/<int:year>/<int:month>/<int:hour>"


def test_blueprint_route_includes_prefix(client, monkeypatch):
    from kollektivkart import queries

    monkeypatch.setattr(queries, "datasources_by_name", lambda db: {})
    response = client.get("/api/datasource-names")
    assert response.status_code == 200
    assert response.headers["X-Route"] == "/api/datasource-names"


def test_unprefixed_route(client):
    response = client.get("/ready")
    assert response.headers["X-Route"] == "/ready"


def test_unknown_path_has_no_route_header(client):
    response = client.get("/api/does-not-exist/123")
    assert response.status_code == 404
    assert "X-Route" not in response.headers


def test_error_status_from_handler_sets_header(client, monkeypatch):
    from kollektivkart import api

    stale = (date.today() - timedelta(days=30)).isoformat()
    monkeypatch.setattr(
        api, "get_stats", lambda: {"date_range": {"end": stale}}
    )
    response = client.get("/api/ready")
    assert response.status_code == 500
    assert response.headers["X-Route"] == "/api/ready"


def test_abort_sets_header(client, monkeypatch):
    from kollektivkart import queries

    def abort(db, datasource):
        flask.abort(400)

    monkeypatch.setattr(queries, "lines_for_datasource", abort)
    response = client.get("/api/lines/some-source")
    assert response.status_code == 400
    assert response.headers["X-Route"] == "/api/lines/<datasource>"


def test_unhandled_exception_sets_header(webapp, client, monkeypatch):
    from kollektivkart import queries

    def boom(db, datasource):
        raise RuntimeError("boom")

    monkeypatch.setattr(queries, "lines_for_datasource", boom)
    # Testing mode would re-raise instead of producing a 500 response.
    monkeypatch.setitem(webapp.server.config, "PROPAGATE_EXCEPTIONS", False)
    response = client.get("/api/lines/some-source")
    assert response.status_code == 500
    assert response.headers["X-Route"] == "/api/lines/<datasource>"
