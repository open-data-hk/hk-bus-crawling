import sys
from pathlib import Path

import pytest

# mergeRoutes imports its siblings as top-level modules (it is run as a script)
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "crawling"))

import mergeRoutes  # noqa: E402

STOPS = {
    "1": {
        "name_en": "A",
        "name_tc": "甲",
        "name_sc": "甲",
        "lat": "22.30",
        "lng": "114.10",
    },
    "2": {
        "name_en": "B",
        "name_tc": "乙",
        "name_sc": "乙",
        "lat": "22.31",
        "lng": "114.11",
    },
}


def nlb_route(route_key, **extra):
    """An NLB operator route as routeFareList.nlb.cleansed.json lists it."""
    return {
        "route": "N1",
        "bound": "O",
        "service_type": "3",
        "orig_en": "Mui Wo Ferry Pier",
        "orig_tc": "梅窩碼頭",
        "orig_sc": "梅窝码头",
        "dest_en": "Tai O",
        "dest_tc": "大澳",
        "dest_sc": "大澳",
        "stops": ["1", "2"],
        "co": ["nlb"],
        "route_key": route_key,
        **extra,
    }


def import_nlb(monkeypatch, routes):
    files = {"routeFareList.nlb.cleansed.json": routes, "stopList.nlb.json": STOPS}
    monkeypatch.setattr(mergeRoutes, "loadJson", lambda path: files[Path(path).name])
    whole_route_list, whole_stop_list, operator_routes = [], {}, {}
    mergeRoutes.importRouteListJson(
        "nlb", whole_route_list, whole_stop_list, operator_routes
    )
    return whole_route_list


@pytest.mark.parametrize("matched_first", [True, False])
def test_entry_keeps_gtfs_id_whatever_order_the_copies_arrive(
    monkeypatch, matched_first
):
    original = nlb_route("nlb|N1|40||")
    matched = nlb_route(
        "nlb|N1|40|1736|1", gtfs=["1736"], gtfs_route_id="1736", gtfs_route_seq="1"
    )
    copies = [matched, original] if matched_first else [original, matched]

    entries = import_nlb(monkeypatch, {c["route_key"]: c for c in copies})

    assert len(entries) == 1
    assert entries[0]["gtfs_route_id"] == "1736"
    assert entries[0]["gtfs_route_seq"] == "1"
    assert set(entries[0]["operator_routes"]) == {"nlb|N1|40||", "nlb|N1|40|1736|1"}


def test_route_without_a_gtfs_match_stays_without_one(monkeypatch):
    original = nlb_route("nlb|N1|40||")

    entries = import_nlb(monkeypatch, {original["route_key"]: original})

    assert len(entries) == 1
    assert "gtfs_route_id" not in entries[0]


def test_several_gtfs_routes_with_the_same_stops_end_up_in_one_entry(monkeypatch):
    """NLB 11 -> Tung Chung has two GTFS routes for one operator route."""
    first = nlb_route(
        "nlb|N1|40|8563|1", gtfs=["8563"], gtfs_route_id="8563", gtfs_route_seq="1"
    )
    second = nlb_route(
        "nlb|N1|40|8564|1", gtfs=["8564"], gtfs_route_id="8564", gtfs_route_seq="1"
    )
    original = nlb_route("nlb|N1|40||")

    entries = import_nlb(
        monkeypatch, {c["route_key"]: c for c in [original, first, second]}
    )
    # a route with a different GTFS id is not merged into the other's entry...
    assert {e.get("gtfs_route_id") for e in entries} == {"8563", "8564"}

    # ...but buildRouteListDict joins entries of the same route, name and
    # direction; the first one (matched first, in listed order) keeps its GTFS id
    merged = list(mergeRoutes.buildRouteListDict(entries).values())
    assert len(merged) == 1
    assert merged[0]["gtfs_route_id"] == "8563"
    assert set(merged[0]["operator_routes"]) == {
        "nlb|N1|40||",
        "nlb|N1|40|8563|1",
        "nlb|N1|40|8564|1",
    }
