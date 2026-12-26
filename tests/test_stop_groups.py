from kollektivkart.etl import stop_groups


def add_stop(db, stop_id: str, name: str, lat: float, lon: float, parent=None):
    db.execute(
        "insert into stops by name select $id as id, $name as name, "
        "$lat as location_latitude, $lon as location_longitude, "
        "case when $parent is null then null "
        "else {'ref': $parent, 'version': 1} end as parentRef",
        dict(id=stop_id, name=name, lat=lat, lon=lon, parent=parent),
    )


def groups(db) -> dict[str, set[str]]:
    stop_groups.run_job(db)
    result: dict[str, set[str]] = {}
    for group_id, stop_id in db.execute(
        "select group_id, stop_id from stop_groups"
    ).fetchall():
        result.setdefault(group_id, set()).add(stop_id)
    return result


def test_stop_places_under_one_parent_are_one_group(db):
    add_stop(db, "P", "Station", 59.74, 10.205)
    add_stop(db, "RAIL", "Station", 59.7401, 10.2052, parent="P")
    add_stop(db, "BUS", "Station bus", 59.7398, 10.2044, parent="P")

    assert sorted(groups(db).values()) == [{"BUS", "RAIL"}]


def test_same_name_close_together_is_one_group(db):
    # About 520 m apart
    add_stop(db, "A", "Stadium", 63.413, 10.4096)
    add_stop(db, "B", "Stadium", 63.4125, 10.3992)

    assert sorted(groups(db).values()) == [{"A", "B"}]


def test_same_name_far_apart_is_two_groups(db):
    add_stop(db, "TRD", "Farm", 63.412, 10.4631)
    add_stop(db, "TROMS", "Farm", 69.0981, 19.6958)
    add_stop(db, "ROAD1", "Road", 60.38, 5.33)
    add_stop(db, "ROAD2", "Road", 60.389, 5.33)  # About 1 km apart

    assert sorted(map(sorted, groups(db).values())) == [
        ["ROAD1"],
        ["ROAD2"],
        ["TRD"],
        ["TROMS"],
    ]


def test_different_names_close_together_are_two_groups(db):
    add_stop(db, "A", "North", 63.413, 10.40)
    add_stop(db, "B", "South", 63.4131, 10.40)

    assert len(groups(db)) == 2


def test_group_is_named_by_its_parent(db):
    add_stop(db, "P", "Station", 59.74, 10.205)
    add_stop(db, "S1", "Station rail", 59.7401, 10.2052, parent="P")
    add_stop(db, "S2", "Station bus", 59.7398, 10.2044, parent="P")
    stop_groups.run_job(db)

    assert db.execute("select distinct group_name from stop_groups").fetchall() == [
        ("Station",)
    ]


def test_group_without_parent_is_named_by_its_most_common_name(db):
    add_stop(db, "A", "Stadium", 63.413, 10.4096)
    add_stop(db, "B", "Stadium", 63.4125, 10.3992)
    add_stop(db, "C", "Stadium", 63.4128, 10.4044)
    stop_groups.run_job(db)

    assert db.execute("select distinct group_name from stop_groups").fetchall() == [
        ("Stadium",)
    ]
