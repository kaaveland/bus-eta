"""
stops -> stop_groups: the stop places a rider thinks of as one stop.

Stop places are in the same group when they share a parent stop place, or
have the same name and are less than MERGE_DISTANCE_METERS apart, directly
or through other stop places in the group.
"""

import logging

import pyarrow as pa
from duckdb import DuckDBPyConnection

# The platforms of one stop can be spread over a few hundred metres, while
# different stops along a road named after the same place can be a kilometre
# apart
MERGE_DISTANCE_METERS = 600

# Nothing calls at the parents that only group other stop places
_stop_places = """
select
  stops.id,
  stops.name,
  stops.parentRef.ref as parent,
  parent.name as parent_name,
  stops.location_latitude as lat,
  stops.location_longitude as lon
from stops left join stops parent on parent.id = stops.parentRef.ref
where stops.id not in (select parentRef.ref from stops where parentRef.ref is not null)
"""

_near_same_name = """
select a.id as a, b.id as b
from places a join places b on a.name = b.name and a.id < b.id
where
  a.lat is not null and b.lat is not null
  and st_distance_spheroid(st_point(a.lon, a.lat), st_point(b.lon, b.lat)) < $meters
"""


class _Components:
    def __init__(self):
        self.parent: dict[str, str] = {}

    def find(self, x: str) -> str:
        self.parent.setdefault(x, x)
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: str, b: str):
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            # Group ids that do not depend on the order of the links
            self.parent[max(ra, rb)] = min(ra, rb)


def stop_groups(db: DuckDBPyConnection) -> pa.Table:
    places = db.sql(_stop_places).to_arrow_table()
    db.register("places", places)
    try:
        near = db.execute(
            _near_same_name, dict(meters=MERGE_DISTANCE_METERS)
        ).fetchall()
    finally:
        db.unregister("places")

    components = _Components()
    ids = places.column("id").to_pylist()
    parents = places.column("parent").to_pylist()
    for stop_id, parent in zip(ids, parents, strict=True):
        components.find(stop_id)
        if parent is not None:
            components.union(stop_id, parent)
    for a, b in near:
        components.union(a, b)

    group_ids = [components.find(stop_id) for stop_id in ids]
    return places.select(["id", "name", "parent_name", "lat", "lon"]).append_column(
        "group_id", pa.array(group_ids, pa.string())
    )


_write = """
create or replace table stop_groups as
with named as (
  from groups
  -- The parent stop place's name is the one the stop is known by
  select group_id, coalesce(mode(parent_name), mode(name)) as group_name
  group by group_id
)
from groups join named using (group_id)
select group_id, group_name, id as stop_id, name, lat, lon
order by group_id, stop_id
"""


def run_job(db: DuckDBPyConnection):
    groups = stop_groups(db)
    logging.info(
        "Write %s stop places in %s stop groups",
        groups.num_rows,
        len(set(groups.column("group_id").to_pylist())),
    )
    db.register("groups", groups)
    try:
        db.execute(_write)
    finally:
        db.unregister("groups")
