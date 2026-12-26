import os

import pytest

from kollektivkart.etl import lake


@pytest.fixture
def db(tmp_path, monkeypatch):
    # Extensions installed into the project, e.g. on a sandboxed laptop (see mise.toml)
    if "DUCKDB_EXTENSION_DIRECTORY" not in os.environ and os.path.isdir(
        ".duckdb/extensions"
    ):
        monkeypatch.setenv(
            "DUCKDB_EXTENSION_DIRECTORY", os.path.abspath(".duckdb/extensions")
        )
    db = lake.connect(str(tmp_path / "catalog.sqlite"), str(tmp_path / "lake") + os.sep)
    lake.create_schema(db)
    return db
