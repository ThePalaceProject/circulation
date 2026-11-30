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


@pytest.mark.parametrize(
    "identifier_type,identifier",
    [
        pytest.param("URI", "https://example.org/a-book", id="a_url"),
        pytest.param("URI", "urn:isbn:9780306406157", id="another_kind_of_urn"),
        pytest.param("ISBN", "9780306406157", id="not_a_urn_at_all"),
    ],
)
def test_other_identifiers_are_untouched(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    identifier_type: str,
    identifier: str,
) -> None:
    """Only ISSN URNs are converted. Everything else is left exactly as it was."""
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type=identifier_type, identifier=identifier
    )

    alembic_runner.migrate_up_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert (row.type, row.identifier) == (identifier_type, identifier)


@pytest.mark.parametrize(
    "existing_type,existing_identifier",
    [
        pytest.param("URI", "urn:issn:0317-8471", id="an_earlier_urn"),
        pytest.param("ISSN", "0317-8471", id="an_issn_already_stored"),
    ],
)
def test_a_collision_leaves_the_later_row_alone(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    existing_type: str,
    existing_identifier: str,
) -> None:
    """Only one row can hold a given ISSN, so the later one is left for a person.

    `identifiers` is unique on (type, identifier), and merging two identifiers
    means moving everything attached to both, so the migration converts what it
    can and leaves the rest alone rather than guessing. It makes no difference
    whether the ISSN is already held by an ISSN identifier or by an earlier URN
    that this same migration converts: either way the later row is untouched.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    existing_id = alembic_database.identifier(
        identifier_type=existing_type, identifier=existing_identifier
    )
    # Normalizes to 0317-8471 as well, so it cannot have it too.
    later_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:03178471"
    )

    alembic_runner.migrate_up_one()

    existing = alembic_database.fetch_identifier(existing_id)
    later = alembic_database.fetch_identifier(later_id)
    assert (existing.type, existing.identifier) == ("ISSN", "0317-8471")
    # Left as it was, so nothing attached to it is lost.
    assert (later.type, later.identifier) == ("URI", "urn:issn:03178471")


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param("urn:issn:0317-8471", id="canonical"),
        pytest.param("urn:issn:03178471", id="no_hyphen"),
        pytest.param("urn:issn:0317%2D8471", id="percent_encoded"),
        pytest.param("URN:ISSN:0317-8471", id="uppercase_prefix"),
    ],
)
def test_downgrade_restores_the_urn_as_it_arrived(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    stored: str,
) -> None:
    """Rolling back puts back the spelling the feed used, not a rebuilt one.

    Normalizing loses which of several spellings a URN arrived in, and the
    older release looks one up exactly as the feed wrote it. Handing it a
    canonical URN it has never seen would strand the row all over again, so
    the migration records what it found and the downgrade restores that.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="URI", identifier=stored
    )

    alembic_runner.migrate_up_one()
    assert alembic_database.fetch_identifier(identifier_id).type == "ISSN"

    alembic_runner.migrate_down_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert row.id == identifier_id
    assert (row.type, row.identifier) == ("URI", stored)


def test_downgrade_leaves_an_issn_that_was_never_a_urn_alone(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """Only what the upgrade converted is put back.

    An ISSN the application stored directly never had a URN, so there is
    nothing to restore it to, and inventing one would make up a value no feed
    ever sent.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    urn_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:03178471"
    )
    issn_id = alembic_database.identifier(
        identifier_type="ISSN", identifier="2434-561X"
    )

    alembic_runner.migrate_up_one()
    alembic_runner.migrate_down_one()

    converted = alembic_database.fetch_identifier(urn_id)
    assert (converted.type, converted.identifier) == ("URI", "urn:issn:03178471")
    untouched = alembic_database.fetch_identifier(issn_id)
    assert (untouched.type, untouched.identifier) == ("ISSN", "2434-561X")
