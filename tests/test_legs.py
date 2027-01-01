from datetime import UTC, date, datetime, timedelta

from kollektivkart.etl import lake, leg_stats, legs

DAY = date(2025, 10, 7)


def add_call(
    db,
    journey_id: str,
    seq: int,
    calls: int,
    estimated: bool = False,
    cancelled: bool = False,
    recorded_earlier_by: timedelta = timedelta(0),
):
    """Call `seq` of a journey at stops S0, S1, ... about 550 m apart, 30 s late at each."""
    aimed = datetime(2025, 10, 7, 8, 0, tzinfo=UTC) + timedelta(minutes=2 * seq)
    actual = aimed + timedelta(seconds=30)
    db.execute(
        """
        insert into arrivals by name select
          $recorded as recordedAtTime, 'L:1' as lineRef, 'Outbound' as directionRef,
          $day as operatingDate, $journey as serviceJourneyId, 'OP' as operatorRef,
          false as extraJourney, false as journeyCancellation, $quay as stopPointRef,
          $seq as sequenceNr, 'S0' as originName, $dest as destinationName,
          false as extraCall, $cancelled as stopCancellation,
          $aimed as aimedArrivalTime, $actual as arrivalTime,
          $aimed as aimedDepartureTime, $actual as departureTime,
          'SRC' as dataSource, 'Source' as dataSourceName, $est as estimated
        """,
        dict(
            recorded=actual - recorded_earlier_by,
            day=DAY,
            journey=journey_id,
            quay=f"Q{seq}",
            seq=seq,
            dest=f"S{calls - 1}",
            aimed=aimed,
            actual=actual,
            est=estimated,
            cancelled=cancelled,
        ),
    )


def add_journey(
    db, journey_id: str, estimated: list[bool], cancelled: list[bool] | None = None
):
    cancelled = cancelled or [False] * len(estimated)
    for seq, (est, canc) in enumerate(zip(estimated, cancelled, strict=True)):
        add_call(db, journey_id, seq, len(estimated), estimated=est, cancelled=canc)


def add_stops(db, count: int, name_prefix: str = "S"):
    for i in range(count):
        lat = 63.4 + 0.005 * i
        db.execute(
            "insert into stops by name select $id as id, $name as name, "
            "10.4 as location_longitude, $lat as location_latitude",
            dict(id=f"S{i}", name=f"{name_prefix}{i}", lat=lat),
        )
        db.execute(
            "insert into quays by name select $id as id, $stop as stopPlaceRef, "
            "$name as name, 10.4 as location_longitude, $lat as location_latitude",
            dict(id=f"Q{i}", stop=f"S{i}", name=f"{name_prefix}{i}", lat=lat),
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


def test_cancelled_call_gives_one_leg_across_it(db):
    add_stops(db, 5)
    add_journey(db, "J", [False] * 5, cancelled=[False, False, True, False, False])
    legs.run_job(db, False, from_date=DAY)

    assert db.execute("select serviceJourneyId from valid_journeys").fetchall() == [
        ("J",)
    ]
    assert stop_pairs(db, "J") == [("S0", "S1"), ("S1", "S3"), ("S3", "S4")]
    planned = db.execute(
        "select planned_duration from legs where from_stop = 'S1'"
    ).fetchall()
    assert planned == [(240,)]


def test_reinstated_call_is_kept(db):
    add_stops(db, 3)
    add_journey(db, "J", [False] * 3)
    add_call(db, "J", 1, 3, cancelled=True, recorded_earlier_by=timedelta(minutes=10))
    legs.run_job(db, False, from_date=DAY)

    assert stop_pairs(db, "J") == [("S0", "S1"), ("S1", "S2")]


def test_legs_carry_stop_place_ids(db):
    add_stops(db, 3)
    add_journey(db, "J", [False] * 3)
    legs.run_job(db, False, from_date=DAY)

    assert db.execute(
        "select from_stop_id, to_stop_id from legs order by sequenceNr"
    ).fetchall() == [("S0", "S1"), ("S1", "S2")]


def test_stop_line_carries_stop_place_ids(db):
    add_stops(db, 3, name_prefix="Stop ")
    add_journey(db, "J", [False] * 3)
    legs.run_job(db, False, from_date=DAY)
    leg_stats.write_lookups(db)

    assert db.execute(
        "select lineRef, dataSource, from_stop, to_stop, from_stop_id, to_stop_id "
        "from stop_line order by from_stop_id"
    ).fetchall() == [
        ("L:1", "SRC", "Stop 0", "Stop 1", "S0", "S1"),
        ("L:1", "SRC", "Stop 1", "Stop 2", "S1", "S2"),
    ]


def test_schema_adds_stop_id_columns_to_existing_legs(db):
    db.execute("alter table legs drop column from_stop_id")
    db.execute("alter table legs drop column to_stop_id")
    lake.create_schema(db)
    columns = {row[0] for row in db.execute("describe legs").fetchall()}
    assert {"from_stop_id", "to_stop_id"} <= columns


def calls(db) -> list[tuple[str, int, str, int]]:
    return db.execute(
        "select serviceJourneyId, sequenceNr, stop_id, arrival_delay from calls "
        "order by serviceJourneyId, sequenceNr"
    ).fetchall()


def test_calls_has_every_kept_call_with_stop_ids(db):
    add_stops(db, 3)
    add_journey(db, "J1", [False, True, False])
    add_journey(db, "J2", [False] * 3, cancelled=[False, True, False])
    legs.run_job(db, False, from_date=DAY)

    assert calls(db) == [
        ("J1", 0, "S0", 30),
        ("J1", 1, "S1", 30),
        ("J1", 2, "S2", 30),
        ("J2", 0, "S0", 30),
        ("J2", 2, "S2", 30),
    ]
    assert db.execute(
        "select estimated from calls where serviceJourneyId = 'J1' order by sequenceNr"
    ).fetchall() == [(False,), (True,), (False,)]


def test_calls_range_has_the_first_and_last_day(db):
    add_stops(db, 2)
    add_journey(db, "J1", [False, False])
    legs.run_job(db, False, from_date=DAY)

    assert db.execute("select first_date, last_date from calls_range").fetchall() == [
        (DAY, DAY)
    ]


def test_days_with_legs_but_no_calls_get_calls(db):
    add_stops(db, 3)
    add_journey(db, "J", [False] * 3)
    legs.run_job(db, False, from_date=DAY)
    db.execute("delete from calls")

    legs.run_job(db, False, from_date=DAY)

    assert [row[2] for row in calls(db)] == ["S0", "S1", "S2"]
    assert stop_pairs(db, "J") == [("S0", "S1"), ("S1", "S2")]


def test_lake_writes_zstd(db):
    # Small inserts are inlined in the catalog, so check the setting itself
    assert db.execute(
        "select value from lake.options() where option_name = 'parquet_compression'"
    ).fetchall() == [("zstd",)]


def test_implausible_times_give_no_delay_in_calls(db):
    add_stops(db, 3)
    add_journey(db, "J", [False] * 3)
    db.execute(
        "update arrivals set departureTime = '0001-01-01 01:17:28+00' where sequenceNr = 1"
    )
    legs.run_job(db, False, from_date=DAY)

    assert db.execute(
        "select arrival_delay, departure_delay from calls where sequenceNr = 1"
    ).fetchall() == [(30, None)]
