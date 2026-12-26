from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from kollektivkart import queries

OSLO = ZoneInfo("Europe/Oslo")


def add_group(db, group_id: str, name: str, stop_ids: list[str]):
    db.execute(
        """create table if not exists stop_groups (
          group_id varchar, group_name varchar, stop_id varchar, name varchar,
          lat double, lon double)"""
    )
    for stop_id in stop_ids:
        db.execute(
            "insert into stop_groups values ($g, $n, $s, $n, 63.4, 10.4)",
            dict(g=group_id, n=name, s=stop_id),
        )


def add_call(
    db,
    day: date,
    journey: str,
    seq: int,
    stop_id: str,
    planned: datetime,
    delay: int | None = 0,
    estimated: bool = False,
    line: str = "ATB:Line:2_14",
):
    db.execute(
        """insert into calls by name select
          $day as operatingDate, 'ATB' as dataSource, $line as lineRef,
          'Outbound' as directionRef, $journey as serviceJourneyId,
          $seq as sequenceNr, $stop as stop_id,
          $planned as aimedArrivalTime, $planned as aimedDepartureTime,
          $delay as arrival_delay, $delay as departure_delay,
          $estimated as estimated""",
        dict(
            day=day,
            line=line,
            journey=journey,
            seq=seq,
            stop=stop_id,
            planned=planned,
            delay=delay,
            estimated=estimated,
        ),
    )


def local(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=OSLO)


def test_trips_from_a_to_b_in_seconds_after_local_midnight(db):
    # The day summer time starts: 08:00 is still 8 hours after midnight
    day = date(2025, 3, 30)
    add_group(db, "A", "Home", ["A1", "A2"])
    add_group(db, "B", "Work", ["B1"])
    add_call(db, day, "J1", 1, "A2", local(day, 8, 0), delay=60)
    add_call(db, day, "J1", 2, "B1", local(day, 8, 12), delay=90)
    # Going the other way does not count
    add_call(db, day, "J2", 1, "B1", local(day, 8, 5))
    add_call(db, day, "J2", 2, "A1", local(day, 8, 15))

    trips = queries.planner_trips(db, ["A1", "A2"], ["B1"], day, day)

    assert trips[["line", "sched_dep", "dep", "sched_arr", "arr"]].values.tolist() == [
        ["14", 8 * 3600, 8 * 3600 + 60, 8 * 3600 + 720, 8 * 3600 + 810]
    ]


def test_estimated_times_are_unknown(db):
    day = date(2025, 10, 7)
    add_group(db, "A", "Home", ["A1"])
    add_group(db, "B", "Work", ["B1"])
    add_call(db, day, "J1", 1, "A1", local(day, 8, 0), estimated=True)
    add_call(db, day, "J1", 2, "B1", local(day, 8, 12))

    trips = queries.planner_trips(db, ["A1"], ["B1"], day, day)

    assert trips["dep"].isna().tolist() == [True]
    assert trips["arr"].tolist() == [8 * 3600 + 720]


def test_trips_are_limited_to_departures_in_the_window(db):
    day = date(2025, 10, 7)
    add_group(db, "A", "Home", ["A1"])
    add_group(db, "B", "Work", ["B1"])
    for i, hour in enumerate([7, 8, 9]):
        add_call(db, day, f"J{i}", 1, "A1", local(day, hour, 0))
        add_call(db, day, f"J{i}", 2, "B1", local(day, hour, 12))

    trips = queries.planner_trips(
        db, ["A1"], ["B1"], day, day, start=8 * 3600, end=8 * 3600 + 3599
    )

    assert trips["sched_dep"].tolist() == [8 * 3600]


def test_search_finds_groups_with_service_and_their_lines(db):
    day = date(2025, 10, 7)
    add_group(db, "LERK", "Lerkendal", ["L1"])
    add_group(db, "GARD", "Lerkendal gård", ["G1"])
    add_group(db, "QUIET", "Lerkevegen", ["Q1"])
    add_call(db, day, "J1", 1, "L1", local(day, 8, 0))
    add_call(db, day, "J2", 1, "L1", local(day, 8, 10), line="ATB:Line:2_3")
    add_call(db, day, "J3", 1, "L1", local(day, 8, 20), line="ATB:Line:2_3")
    add_call(db, day, "J4", 1, "G1", local(day, 8, 0))

    found = queries.search_stop_groups(db, "lerk", since=day - timedelta(days=1))

    assert [(g["id"], g["lines"]) for g in found] == [
        ("LERK", ["3", "14"]),
        ("GARD", ["14"]),
    ]


def test_search_treats_wildcards_as_text(db):
    day = date(2025, 10, 7)
    add_group(db, "A", "Lerkendal", ["L1"])
    add_call(db, day, "J1", 1, "L1", local(day, 8, 0))

    assert queries.search_stop_groups(db, "%", since=day - timedelta(days=1)) == []


def test_latest_call_date_falls_back_to_arrivals(db):
    db.execute(
        "create view arrivals_stats as select max(operatingDate) as max_date from arrivals"
    )
    db.execute("insert into arrivals by name select date '2025-10-07' as operatingDate")
    assert queries.latest_call_date(db) == date(2025, 10, 7)

    db.execute("insert into calls_range values (date '2025-10-01', date '2025-10-06')")
    assert queries.latest_call_date(db) == date(2025, 10, 6)
