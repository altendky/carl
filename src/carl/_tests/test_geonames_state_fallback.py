"""Exact postal-locality evidence resolves state-qualified place-name ambiguity."""

# Inspect the entirely offline lookup; no provider calls or popularity guesses.
# pyright: reportPrivateUsage=false

import sqlite3
from pathlib import Path

import pytest

from carl.core.travel import TravelCoordinate
from carl.io.geonames import GeonamesFailure, LocalGeonamesGeocoder


@pytest.fixture
def database(tmp_path: Path) -> Path:
    path = tmp_path / "places.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.executescript("""
            CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            INSERT INTO metadata VALUES('schema_version','2'),('country_code','US'),('dataset_identifier','fixture');
            CREATE TABLE state_names(name TEXT PRIMARY KEY,code TEXT NOT NULL);
            INSERT INTO state_names VALUES('pa','PA'),('pennsylvania','PA'),('de','DE'),('delaware','DE');
            CREATE TABLE places(identifier INTEGER PRIMARY KEY,state_code TEXT,latitude REAL,longitude REAL);
            INSERT INTO places VALUES
                (4560638,'PA',39.87817,-75.6816),
                (4560639,'PA',39.90093,-76.6058),
                (5207794,'PA',40.48065,-75.61602),
                (4047730,'DE',39.60845,-75.66382),
                (100,'PA',40.1,-76.2);
            CREATE TABLE names(name TEXT,place_identifier INTEGER,is_canonical INTEGER);
            INSERT INTO names VALUES('red lion',4560638,1),('red lion',4560639,1),('red lion',5207794,1),('red lion',4047730,1),('unique town',100,1);
            CREATE TABLE postal(postal_code TEXT,name TEXT,state_code TEXT,latitude REAL,longitude REAL);
            INSERT INTO postal VALUES('17356','red lion','PA',39.9026,-76.6081),('99999','red lion','DE',39.6,-75.6),('10000','unique town','PA',41.1,-76.2);
        """)
    return path


@pytest.mark.parametrize(
    "label",
    (
        "Red Lion, PA",
        "Red Lion PA",
        "Red Lion, Pennsylvania",
        "Red Lion Pennsylvania",
        "RED LION, pa",
        "Red Lion, PA, US",
        "Red Lion PA U.S.A.",
    ),
)
def test_unique_state_qualified_postal_locality_is_approximate_fallback(
    database: Path, label: str
) -> None:
    before = database.read_bytes()
    result = LocalGeonamesGeocoder(database)._geocode(label, "US")
    assert result == TravelCoordinate(latitude=39.9026, longitude=-76.6081)
    assert database.read_bytes() == before
    assert not database.with_name("places.sqlite3-journal").exists()


def test_unqualified_same_state_or_cross_state_place_names_stay_ambiguous(database: Path) -> None:
    with pytest.raises(GeonamesFailure, match=r"^geonames_location_ambiguous$"):
        LocalGeonamesGeocoder(database)._geocode("Red Lion", "US")


@pytest.mark.parametrize("postal_mode", ("missing", "multiple"))
def test_state_qualified_name_stays_ambiguous_without_one_exact_postal_coordinate(
    database: Path, postal_mode: str
) -> None:
    with sqlite3.connect(database) as connection:
        if postal_mode == "missing":
            connection.execute("DELETE FROM postal WHERE state_code='PA' AND name='red lion'")
        else:
            connection.execute("INSERT INTO postal VALUES('17357','red lion','PA',40.2,-76.7)")
    with pytest.raises(GeonamesFailure, match=r"^geonames_location_ambiguous$"):
        LocalGeonamesGeocoder(database)._geocode("Red Lion, PA", "US")


def test_duplicate_postal_rows_with_one_coordinate_do_not_create_false_ambiguity(
    database: Path,
) -> None:
    with sqlite3.connect(database) as connection:
        connection.execute("INSERT INTO postal VALUES('17357','red lion','PA',39.9026,-76.6081)")
    assert LocalGeonamesGeocoder(database)._geocode("Red Lion, PA", None) == TravelCoordinate(
        latitude=39.9026, longitude=-76.6081
    )


def test_unique_populated_place_retains_priority_over_different_postal_coordinate(
    database: Path,
) -> None:
    assert LocalGeonamesGeocoder(database)._geocode("Unique Town, PA", "US") == TravelCoordinate(
        latitude=40.1, longitude=-76.2
    )


def test_alias_only_place_ambiguity_can_use_exact_state_postal_locality(database: Path) -> None:
    with sqlite3.connect(database) as connection:
        connection.execute("UPDATE names SET is_canonical=0 WHERE name='red lion'")
    assert LocalGeonamesGeocoder(database)._geocode("Red Lion, PA", "US") == TravelCoordinate(
        latitude=39.9026, longitude=-76.6081
    )


def test_postal_fallback_does_not_fuzzy_match_unknown_places(database: Path) -> None:
    with pytest.raises(GeonamesFailure, match=r"^geonames_location_not_found$"):
        LocalGeonamesGeocoder(database)._geocode("Red Lions, PA", "US")
