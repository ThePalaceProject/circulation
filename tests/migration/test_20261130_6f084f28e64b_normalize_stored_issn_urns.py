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
    "identifier_type,stored",
    [
        pytest.param("URI", "urn:issn:nonsense", id="urn_not_an_issn"),
        pytest.param("URI", "urn:issn:0317-8470", id="urn_bad_check_character"),
        pytest.param("URI", "urn:issn:0317-847", id="urn_too_short"),
        pytest.param("ISSN", "nonsense", id="issn_row_not_an_issn"),
        pytest.param("ISSN", "0317-8470", id="issn_row_bad_check_character"),
    ],
)
def test_an_unreadable_issn_is_left_alone(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    identifier_type: str,
    stored: str,
) -> None:
    """A value we cannot read as an ISSN stays exactly as it was.

    This covers both routes in: a URI row holding a URN, and a row already
    stored as an ISSN whose value never was one. Neither can be converted to
    anything, so both are left for a person, with the log saying what to do.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type=identifier_type, identifier=stored
    )

    alembic_runner.migrate_up_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert (row.type, row.identifier) == (identifier_type, stored)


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


def test_downgrade_turns_issns_back_into_canonical_urns(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """Rolling back writes the canonical URN, which is lossy.

    The conversion does not keep the spelling a URN arrived in, so a row that
    came in unhyphenated goes back hyphenated. The previous release looks a
    URN up as the feed wrote it, so it may no longer find this row. That is
    accepted: see the note at the top of the migration.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:03178471"
    )

    alembic_runner.migrate_up_one()
    assert alembic_database.fetch_identifier(identifier_id).type == "ISSN"

    alembic_runner.migrate_down_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert row.id == identifier_id
    assert (row.type, row.identifier) == ("URI", "urn:issn:0317-8471")


def test_downgrade_leaves_a_row_alone_when_its_urn_is_taken(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """The downgrade will not take a URN another row already holds.

    The previous release keeps serving traffic while a migration runs, and it
    still reads an ISSN URN as a URI, so it can recreate the very row this
    migration converted. `identifiers` is unique on (type, identifier), so the
    converted row cannot have that URN back. It stays an ISSN and is logged,
    rather than being merged with the new row unattended.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    converted_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )

    alembic_runner.migrate_up_one()
    assert alembic_database.fetch_identifier(converted_id).type == "ISSN"

    # The older code, still running, reads the same feed and makes the row again.
    recreated_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )

    alembic_runner.migrate_down_one()

    converted = alembic_database.fetch_identifier(converted_id)
    assert (converted.type, converted.identifier) == ("ISSN", "0317-8471")
    recreated = alembic_database.fetch_identifier(recreated_id)
    assert (recreated.type, recreated.identifier) == ("URI", "urn:issn:0317-8471")


@pytest.mark.parametrize(
    "stored,expected",
    [
        pytest.param("03178471", "0317-8471", id="no_hyphen"),
        pytest.param("2434-561x", "2434-561X", id="lowercase_x"),
        pytest.param(" 0317-8471 ", "0317-8471", id="surrounding_space"),
    ],
)
def test_non_canonical_issn_identifiers_are_normalized(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
    stored: str,
    expected: str,
) -> None:
    """An ISSN stored some other way is rewritten in place.

    `urn:librarysimplified.org/terms/id/ISSN/03178471` was split by the URN
    parser and stored verbatim, so these rows are already type ISSN but hold a
    value this release would never look up.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="ISSN", identifier=stored
    )

    alembic_runner.migrate_up_one()

    row = alembic_database.fetch_identifier(identifier_id)
    # The same row, so everything attached to it survives.
    assert row.id == identifier_id
    assert (row.type, row.identifier) == ("ISSN", expected)


def test_an_existing_issn_row_wins_a_collision_with_a_urn(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """When both spellings are present, the row that was already an ISSN keeps it.

    ISSN rows are normalized before the URNs are converted, deliberately. The
    older row is the one with history attached, and it is also the one the
    previous release can still read after a rollback.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    issn_id = alembic_database.identifier(identifier_type="ISSN", identifier="03178471")
    urn_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )

    alembic_runner.migrate_up_one()

    issn_row = alembic_database.fetch_identifier(issn_id)
    assert (issn_row.type, issn_row.identifier) == ("ISSN", "0317-8471")
    # Left as it was, so nothing attached to it is lost.
    urn_row = alembic_database.fetch_identifier(urn_id)
    assert (urn_row.type, urn_row.identifier) == ("URI", "urn:issn:0317-8471")


def test_downgrade_only_puts_back_the_rows_it_converted(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """A row that was an ISSN before the upgrade stays one after the rollback.

    The previous release reads such a row perfectly well, through the URN
    parser, so turning it into a URI would strand it. Only the rows this
    migration converted from a URI go back, which is what the record of
    converted ids is for.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    converted_id = alembic_database.identifier(
        identifier_type="URI", identifier="urn:issn:0317-8471"
    )
    always_issn_id = alembic_database.identifier(
        identifier_type="ISSN", identifier="2434561X"
    )

    alembic_runner.migrate_up_one()
    alembic_runner.migrate_down_one()

    converted = alembic_database.fetch_identifier(converted_id)
    assert (converted.type, converted.identifier) == ("URI", "urn:issn:0317-8471")
    always_issn = alembic_database.fetch_identifier(always_issn_id)
    assert (always_issn.type, always_issn.identifier) == ("ISSN", "2434-561X")


def test_downgrade_does_nothing_when_no_urn_was_converted(
    alembic_runner: MigrationContext,
    alembic_database: AlembicDatabaseFixture,
) -> None:
    """With nothing to put back, the rollback is a no-op rather than an error.

    Nothing is recorded when nothing is converted, so the downgrade has no
    table to read and must cope with that.
    """
    alembic_runner.migrate_down_to(REVISION)
    alembic_runner.migrate_down_one()

    identifier_id = alembic_database.identifier(
        identifier_type="ISBN", identifier="9780306406157"
    )

    alembic_runner.migrate_up_one()
    alembic_runner.migrate_down_one()

    row = alembic_database.fetch_identifier(identifier_id)
    assert (row.type, row.identifier) == ("ISBN", "9780306406157")
