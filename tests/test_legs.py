import os
from datetime import UTC, date, datetime, timedelta

import pytest

from kollektivkart.etl import lake, legs

DAY = date(2025, 10, 7)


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


def add_journey(db, journey_id: str, estimated: list[bool]):
    """A journey calling at stops S0, S1, ... about 550 m apart, 30 s late at each."""
    start = datetime(2025, 10, 7, 8, 0, tzinfo=UTC)
    for seq, est in enumerate(estimated):
        aimed = start + timedelta(minutes=2 * seq)
        actual = aimed + timedelta(seconds=30)
        db.execute(
            """
            insert into arrivals by name select
              $recorded as recordedAtTime, 'L:1' as lineRef, 'Outbound' as directionRef,
              $day as operatingDate, $journey as serviceJourneyId, 'OP' as operatorRef,
              false as extraJourney, false as journeyCancellation, $quay as stopPointRef,
              $seq as sequenceNr, 'S0' as originName, $dest as destinationName,
              false as extraCall, false as stopCancellation,
              $aimed as aimedArrivalTime, $actual as arrivalTime,
              $aimed as aimedDepartureTime, $actual as departureTime,
              'SRC' as dataSource, 'Source' as dataSourceName, $est as estimated
            """,
            dict(
                recorded=actual,
                day=DAY,
                journey=journey_id,
                quay=f"Q{seq}",
                seq=seq,
                dest=f"S{len(estimated) - 1}",
                aimed=aimed,
                actual=actual,
                est=est,
            ),
        )


def add_stops(db, count: int):
    for i in range(count):
        lat = 63.4 + 0.005 * i
        db.execute(
            "insert into stops by name select $id as id, $name as name, "
            "10.4 as location_longitude, $lat as location_latitude",
            dict(id=f"S{i}", name=f"S{i}", lat=lat),
        )
        db.execute(
            "insert into quays by name select $id as id, $stop as stopPlaceRef, "
            "$name as name, 10.4 as location_longitude, $lat as location_latitude",
            dict(id=f"Q{i}", stop=f"S{i}", name=f"S{i}", lat=lat),
        )


def stop_pairs(db, journey_id: str) -> list[tuple[str, str]]:
    return db.execute(
        "select from_stop, to_stop from legs where serviceJourneyId = $j order by sequenceNr",
        dict(j=journey_id),
    ).fetchall()


def test_estimated_call_drops_only_its_legs(db):
    add_stops(db, 5)
    add_journey(db, "J", [False, False, True, False, False])
    legs.run_job(db, False, from_date=DAY)

    assert db.execute("select serviceJourneyId from valid_journeys").fetchall() == [
        ("J",)
    ]
    # S1 -> S2 and S2 -> S3 touch the estimated call at S2
    assert stop_pairs(db, "J") == [("S0", "S1"), ("S3", "S4")]


def test_journey_without_estimated_calls_keeps_all_legs(db):
    add_stops(db, 3)
    add_journey(db, "J", [False, False, False])
    legs.run_job(db, False, from_date=DAY)

    assert stop_pairs(db, "J") == [("S0", "S1"), ("S1", "S2")]
