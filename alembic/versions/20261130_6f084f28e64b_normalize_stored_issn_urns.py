"""Normalize stored ISSN URNs

Before ISSN was an identifier type, an ISSN could reach the database by two
routes, and neither one stored it the way this release does.

- "urn:issn:0317-8471" fell through to the generic URN parser and was stored
  as a URI identifier whose value was the whole URN.
- "urn:librarysimplified.org/terms/id/ISSN/03178471" was split by the URN
  parser into a type and a value and stored verbatim, as an ISSN identifier
  holding "03178471".

This release stores both as an ISSN identifier holding "0317-8471". Since
`identifiers` is unique on (type, identifier), each of the old spellings is a
different row from the one the application now looks for, so nothing finds
them any more. The next import of the same serial makes a fresh row beside the
old one, and whatever hangs off the old row -- editions, license pools, the
work -- is left stranded.

This migration converts both kinds of row in place, so their id, their foreign
keys, and everything attached through them all survive. The ISSN rows are
normalized first, so that a row that was already an ISSN keeps its id when a
URN would have converted to the same value.

A row is left alone, and logged, when:

- it does not hold a readable ISSN, so there is nothing to convert it to. The
  log explains what an operator can do about each one; or
- converting it would collide with an identifier that already exists. Merging
  two identifiers means moving editions, license pools and equivalencies
  between them, which is not something to do unattended in a migration. The
  log names both rows so an operator can decide.

Converting is lossy. "urn:issn:03178471" and "urn:issn:0317-8471" both become
"0317-8471", so the spelling a value arrived in is gone. The downgrade writes
back the canonical "urn:issn:0317-8471", which is not always the string a feed
sent, so a rollback can leave a row the previous release no longer finds. That
only reaches a database that held an ISSN spelled some way other than the
canonical one. Recording every original spelling is not worth the machinery
for that.

What the downgrade does record is which rows it converted, in a table of its
own, created only when there is something to record and dropped on the way
back down. Without it a rollback cannot tell a row this migration turned into
an ISSN from one that was an ISSN all along: the first has to go back to being
a URI, and the second has to be left alone, because the previous release reads
it perfectly well. Only the ids are kept, not the spellings.

One caveat worth knowing when this runs. Migrations here run online, while the
previous release is still serving traffic, and that release looks an ISSN up
exactly as the feed spells it. So between this migration and the end of the
deploy, a feed can miss a row this migration has just rewritten and make a
second one beside it.

Revision ID: 6f084f28e64b
Revises: 5ca948100902
Create Date: 2026-11-30 15:15:05.073210+00:00

"""

import re
from urllib.parse import unquote

import sqlalchemy as sa
from alembic import op

from palace.manager.util.migration.helpers import migration_logger

# revision identifiers, used by Alembic.
revision = "6f084f28e64b"
down_revision = "5ca948100902"
branch_labels = None
depends_on = None

log = migration_logger(revision)

ISSN_URN_PREFIX = "urn:issn:"

# Named after the revision so that a table still sitting there long after the
# deploy is obviously this migration's and not part of the schema.
CONVERSIONS_TABLE = "issn_urn_conversions_6f084f28e64b"

# Deliberately a copy of what palace.manager.util.issn does, rather than an
# import of it. A migration has to keep behaving the way it did on the day it
# was written, whatever the application does afterwards.
_ISSN_RE = re.compile(r"^([0-9]{4})-?([0-9]{3})([0-9Xx])$")
_CHECK_CHARACTER_WEIGHTS = (8, 7, 6, 5, 4, 3, 2)


def _normalize_issn(value: str) -> str | None:
    """Return the canonical "NNNN-NNNC" form, or None if this is not an ISSN."""
    match = _ISSN_RE.match(value.strip())
    if match is None:
        return None

    first, second, check_character = match.groups()
    total = sum(
        int(digit) * weight
        for digit, weight in zip(first + second, _CHECK_CHARACTER_WEIGHTS, strict=True)
    )
    remainder = total % 11
    if remainder == 0:
        expected = "0"
    else:
        check = 11 - remainder
        expected = "X" if check == 10 else str(check)

    if check_character.upper() != expected:
        return None
    return f"{first}-{second}{expected}"


def _issn_row_id(conn: sa.engine.Connection, issn: str) -> int | None:
    """Return the id of the ISSN identifier holding this value, if there is one."""
    return conn.execute(
        sa.text(
            "SELECT id FROM identifiers WHERE type = 'ISSN' AND identifier = :issn"
        ),
        {"issn": issn},
    ).scalar()


def _collision_message(row: sa.engine.Row, issn: str, other_id: int) -> str:
    """Describe a row that cannot be converted because its ISSN is taken."""
    return (
        f"Left identifier {row.id} alone: {row.identifier!r} normalizes to "
        f"{issn!r}, which identifier {other_id} already has. Merge the two by "
        f"hand if they are the same serial."
    )


def _log_unreadable(unreadable: list[tuple[int, str, str]]) -> None:
    """Warn about rows holding no readable ISSN, and say what can be done."""
    if not unreadable:
        return

    for identifier_id, identifier_type, value in unreadable:
        log.warning(
            f"Left identifier {identifier_id} alone: {value!r} "
            f"(type {identifier_type}) does not hold a readable ISSN."
        )

    first_id = unreadable[0][0]
    guidance = f"""
{len(unreadable)} identifier(s) above were left as they were, and need a person
to look at them. Nothing has been lost: the rows, and the editions, license
pools and works hanging off them, are exactly as they were. What changed is
that this release no longer reads their value, so until each one is dealt with:

  - a feed that identifies the publication this way is skipped, so its
    metadata and availability stop being updated;
  - adding it to a custom list, or annotating it, fails outright instead of
    quietly doing nothing.

There are three ways to deal with a row.

1. Correct it, if it was meant to be a real ISSN. Find the ISSN the
   publisher's feed sends now, then:
     UPDATE identifiers SET type = 'ISSN', identifier = '0317-8471'
      WHERE id = {first_id};
   Everything attached follows the row, which is the whole reason to do it
   this way instead of letting a new row be created. If an ISSN row already
   holds that value, you have two rows for one serial and merging them is a
   separate job: move editions.primary_identifier_id and
   licensepools.identifier_id across before removing the other.

2. Leave it alone, if the value was never an ISSN but the work still matters.
   It keeps working everywhere except by this identifier.

3. Delete it, if nothing hangs off it. Check first:
     SELECT (SELECT count(*) FROM editions
              WHERE primary_identifier_id = {first_id}) AS editions,
            (SELECT count(*) FROM licensepools
              WHERE identifier_id = {first_id}) AS pools;
   Two zeros and the row is safe to remove. Otherwise deleting takes real
   content with it -- use 1 or 2.
"""
    for line in guidance.strip().splitlines():
        log.warning(line)


def upgrade() -> None:
    conn = op.get_bind()

    unreadable: list[tuple[int, str, str]] = []
    collisions: list[str] = []

    # ISSN rows come first. A row that is already an ISSN keeps the canonical
    # value when a URN below would have converted to the same thing, which is
    # the right way round: the older row is the one with history attached.
    issn_rows = conn.execute(
        sa.text(
            "SELECT id, identifier FROM identifiers WHERE type = 'ISSN' ORDER BY id"
        )
    ).fetchall()

    normalized = 0
    for row in issn_rows:
        issn = _normalize_issn(row.identifier)
        if issn is None:
            unreadable.append((row.id, "ISSN", row.identifier))
            continue
        if issn == row.identifier:
            continue

        other_id = _issn_row_id(conn, issn)
        if other_id is not None:
            collisions.append(_collision_message(row, issn, other_id))
            continue

        conn.execute(
            sa.text("UPDATE identifiers SET identifier = :issn WHERE id = :id"),
            {"issn": issn, "id": row.id},
        )
        normalized += 1

    # Then the URI rows holding a whole ISSN URN.
    uri_rows = conn.execute(
        sa.text(
            """
            SELECT id, identifier
            FROM identifiers
            WHERE type = 'URI' AND identifier ILIKE :prefix
            ORDER BY id
            """
        ),
        {"prefix": ISSN_URN_PREFIX + "%"},
    ).fetchall()

    converted_ids: list[int] = []
    for row in uri_rows:
        # Slicing by length rather than stripping a literal, because ILIKE
        # also matches a prefix written in another case.
        issn = _normalize_issn(unquote(row.identifier[len(ISSN_URN_PREFIX) :]))
        if issn is None:
            unreadable.append((row.id, "URI", row.identifier))
            continue

        other_id = _issn_row_id(conn, issn)
        if other_id is not None:
            collisions.append(_collision_message(row, issn, other_id))
            continue

        conn.execute(
            sa.text(
                "UPDATE identifiers SET type = 'ISSN', identifier = :issn WHERE id = :id"
            ),
            {"issn": issn, "id": row.id},
        )
        converted_ids.append(row.id)

    if converted_ids:
        # Only the ids, so the downgrade can tell these rows from the ones that
        # were ISSNs all along. There is no foreign key to identifiers: if a
        # row is deleted before a rollback, the downgrade should simply not
        # find it rather than stand in the way of the delete.
        op.create_table(
            CONVERSIONS_TABLE,
            sa.Column("identifier_id", sa.Integer, primary_key=True),
        )
        conn.execute(
            sa.text(f"INSERT INTO {CONVERSIONS_TABLE} (identifier_id) VALUES (:id)"),
            [{"id": identifier_id} for identifier_id in converted_ids],
        )

    log.info(
        f"Converted {len(converted_ids)} ISSN URN(s) from URI to ISSN "
        f"identifiers, and normalized {normalized} ISSN identifier(s)."
    )
    for message in collisions:
        log.warning(message)
    _log_unreadable(unreadable)


def downgrade() -> None:
    conn = op.get_bind()

    # Only the rows the upgrade turned into ISSNs go back to being URNs. An
    # ISSN that was already stored as one is left alone: the previous release
    # reads it through the URN parser without any help from us.
    if (
        conn.execute(
            sa.text("SELECT to_regclass(:name)"), {"name": CONVERSIONS_TABLE}
        ).scalar()
        is None
    ):
        log.info("No ISSN URN was converted, so there is nothing to put back.")
        return

    rows = conn.execute(
        sa.text(
            f"""
            SELECT i.id, i.identifier
            FROM {CONVERSIONS_TABLE} c
            JOIN identifiers i ON i.id = c.identifier_id
            WHERE i.type = 'ISSN'
            ORDER BY i.id
            """
        )
    ).fetchall()

    reverted = 0
    collided: list[tuple[int, str, int]] = []

    for row in rows:
        urn = ISSN_URN_PREFIX + row.identifier
        existing = conn.execute(
            sa.text(
                "SELECT id FROM identifiers WHERE type = 'URI' AND identifier = :value"
            ),
            {"value": urn},
        ).scalar()
        if existing is not None:
            collided.append((row.id, urn, existing))
            continue

        conn.execute(
            sa.text(
                "UPDATE identifiers SET type = 'URI', identifier = :value "
                "WHERE id = :id AND type = 'ISSN'"
            ),
            {"value": urn, "id": row.id},
        )
        reverted += 1

    op.drop_table(CONVERSIONS_TABLE)

    log.info(f"Turned {reverted} ISSN identifier(s) back into URNs.")
    for identifier_id, value, other_id in collided:
        log.warning(
            f"Left identifier {identifier_id} as an ISSN: {value!r} is already "
            f"identifier {other_id}."
        )
