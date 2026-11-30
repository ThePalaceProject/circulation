import pytest
from pytest_alembic import MigrationContext

from tests.migration.conftest import AlembicDatabaseFixture

REVISION = "6f084f28e64b"


@pytest.mark.parametrize(
    "stored,expected",
    [
        pytest.param("urn:issn:0317-8471", "0317-8471", id="canonical"),
        pytest.param("urn:issn:03178471", "0317-8471", id="no_hyphen"),
        pytest.param("urn:issn:2434-561x", "2434-561X", id="lowercase_x"),
        pytest.param("URN:ISSN:0317-8471", "0317-8471", id="uppercase_prefix"),
        pytest.param("urn:issn:0317%2D8471", "0317-8471", id="percent_encoded"),
    ],
)
def test_issn_urns_become_issn_identifiers(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    stored: str,
    expected: str,
) -> None:
    """A URI identifier holding an ISSN URN becomes a normalized ISSN identifier."""
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="URI", identifier=stored
    )

    alembic_runner.migrate_up_one()

    row = alembic_database.fetch_identifier(identifier_id)
    # The same row, not a new one: everything attached to it survives.
    assert row.id == identifier_id
    assert row.type == "ISSN"
    assert row.identifier == expected


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param("urn:issn:nonsense", id="not_an_issn"),
        pytest.param("urn:issn:0317-8470", id="bad_check_character"),
        pytest.param("urn:issn:0317-847", id="too_short"),
    ],
)
def test_an_unreadable_issn_urn_is_left_alone(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    stored: str,
) -> None:
    """A URN we cannot read as an ISSN stays exactly as it was."""
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="URI", identifier=stored
    )

    alembic_runner.migrate_up_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert row.type == "URI"
    assert row.identifier == stored


def test_other_uri_identifiers_are_untouched(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """Only ISSN URNs are converted. Every other URI is left as it is."""
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    url_id = alembic_database.identifier(
        identifier_type="URI", identifier="https://example.org/a-book"
    )
    isbn_urn_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:isbn:9780306406157"
    )
    isbn_id = alembic_database.identifier(identifier_type="ISBN")

    alembic_runner.migrate_up_one()

    assert alembic_database.fetch_identifier(url_id).type == "URI"
    assert alembic_database.fetch_identifier(isbn_urn_id).type == "URI"
    assert alembic_database.fetch_identifier(isbn_id).type == "ISBN"


def test_a_collision_leaves_the_second_row_alone(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """Two URNs for one ISSN cannot both be converted.

    `identifiers` is unique on (type, identifier), and merging two identifiers
    means moving everything attached to them, so the migration converts the
    first and leaves the second for a person to deal with.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    first_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )
    second_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:03178471"
    )

    alembic_runner.migrate_up_one()

    first = alembic_database.fetch_identifier(first_id)
    second = alembic_database.fetch_identifier(second_id)
    assert (first.type, first.identifier) == ("ISSN", "0317-8471")
    # Left as it was, so nothing attached to it is lost.
    assert (second.type, second.identifier) == ("URI", "urn:issn:03178471")


def test_a_collision_with_an_existing_issn_leaves_the_urn_alone(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """An ISSN identifier that already exists wins over a URN for the same ISSN."""
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    issn_id = alembic_database.identifier(
        identifier_type="ISSN", identifier="0317-8471"
    )
    urn_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )

    alembic_runner.migrate_up_one()

    assert alembic_database.fetch_identifier(issn_id).identifier == "0317-8471"
    urn = alembic_database.fetch_identifier(urn_id)
    assert (urn.type, urn.identifier) == ("URI", "urn:issn:0317-8471")


def test_downgrade_turns_issns_back_into_urns(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """Going back puts ISSNs in the form the older code reads."""
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )

    alembic_runner.migrate_up_one()
    assert alembic_database.fetch_identifier(identifier_id).type == "ISSN"

    alembic_runner.migrate_down_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert row.id == identifier_id
    assert (row.type, row.identifier) == ("URI", "urn:issn:0317-8471")
