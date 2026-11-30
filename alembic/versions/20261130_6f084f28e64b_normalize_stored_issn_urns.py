"""Normalize stored ISSN URNs

Before ISSN was an identifier type, an ISSN URN such as "urn:issn:0317-8471"
fell through to the generic URN parser and was stored as a URI identifier
whose value was the whole URN. The same URN is now stored as an ISSN
identifier whose value is "0317-8471", and `identifiers` is unique on
(type, identifier), so that is a different row.

Nothing finds the old rows any more. The next import of the same serial makes
a fresh ISSN row beside the old URI one, and whatever hangs off the old row --
editions, license pools, the work -- is left stranded. This migration converts
those rows in place, so their id, their foreign keys, and everything attached
through them, all survive.

A row is left alone, and logged, when:

- the URN does not hold a readable ISSN, so there is nothing to convert it to;
  or
- converting it would collide with an identifier that already exists. Merging
  two identifiers means moving editions, license pools and equivalencies
  between them, which is not something to do unattended in a migration. The
  log names both rows so an operator can decide.

Normalizing loses the spelling the URN arrived in: "urn:issn:03178471" and
"urn:issn:0317-8471" both become "0317-8471". The previous release looks a URN
up exactly as the feed wrote it, so a downgrade that rebuilt the URN from the
ISSN would hand it a key that finds nothing -- this migration's own problem,
in reverse. So each converted row's original value is recorded, and the
downgrade puts back what was actually there. The record is kept in a table of
its own, created only when there is something to record and dropped on the way
back down.

One caveat worth knowing when this runs. Migrations here run online, while the
previous release is still serving traffic, and that release still reads an
ISSN URN as a URI. So a feed imported during the deploy window can recreate a
row this migration has just converted.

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

# Where each converted row's original value is kept, so the downgrade can put
# back the exact string rather than a rebuilt one. Named for this revision so
# it cannot be mistaken for part of the schema.
BACKUP_TABLE = "issn_urn_backup_6f084f28e64b"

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


def upgrade() -> None:
    conn = op.get_bind()

    candidates = conn.execute(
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

    if not candidates:
        log.info("No URI identifier holds an ISSN URN. Nothing to convert.")
        return

    op.create_table(
        BACKUP_TABLE,
        sa.Column("identifier_id", sa.Integer, primary_key=True),
        sa.Column("original_identifier", sa.Unicode, nullable=False),
    )

    converted = 0
    unreadable: list[tuple[int, str]] = []
    collided: list[tuple[int, str, str, int]] = []
    # What this run has already taken, so that two URNs that normalize to the
    # same ISSN collide with each other rather than with the unique index.
    claimed: dict[str, int] = {}

    for row in candidates:
        # Slicing by length rather than stripping a literal, because ILIKE
        # also matches a prefix written in another case.
        issn = _normalize_issn(unquote(row.identifier[len(ISSN_URN_PREFIX) :]))
        if issn is None:
            unreadable.append((row.id, row.identifier))
            continue

        existing = conn.execute(
            sa.text(
                "SELECT id FROM identifiers WHERE type = 'ISSN' AND identifier = :issn"
            ),
            {"issn": issn},
        ).scalar()
        if existing is None and issn in claimed:
            existing = claimed[issn]
        if existing is not None:
            collided.append((row.id, row.identifier, issn, existing))
            continue

        conn.execute(
            sa.text(
                f"INSERT INTO {BACKUP_TABLE} (identifier_id, original_identifier) "
                "VALUES (:id, :original)"
            ),
            {"id": row.id, "original": row.identifier},
        )
        conn.execute(
            sa.text(
                "UPDATE identifiers SET type = 'ISSN', identifier = :issn WHERE id = :id"
            ),
            {"issn": issn, "id": row.id},
        )
        claimed[issn] = row.id
        converted += 1

    log.info(f"Converted {converted} ISSN URN(s) from URI to ISSN identifiers.")
    for identifier_id, value in unreadable:
        log.warning(
            f"Left identifier {identifier_id} alone: {value!r} does not hold a "
            f"readable ISSN."
        )
    for identifier_id, value, issn, other_id in collided:
        log.warning(
            f"Left identifier {identifier_id} alone: {value!r} normalizes to "
            f"{issn!r}, which identifier {other_id} already has. Merge the two by "
            f"hand if they are the same serial."
        )


def downgrade() -> None:
    conn = op.get_bind()

    if not sa.inspect(conn).has_table(BACKUP_TABLE):
        # The upgrade found nothing to convert, so there is nothing to undo.
        # An ISSN identifier that was never a URN is left alone: it was not
        # this migration's doing, and inventing a URN for it would be making
        # up a value no feed ever sent.
        log.info("No converted ISSN URNs were recorded. Nothing to put back.")
        return

    recorded = conn.execute(
        sa.text(
            f"SELECT identifier_id, original_identifier FROM {BACKUP_TABLE} "
            "ORDER BY identifier_id"
        )
    ).fetchall()

    reverted = 0
    collided: list[tuple[int, str, int]] = []

    for row in recorded:
        existing = conn.execute(
            sa.text(
                "SELECT id FROM identifiers WHERE type = 'URI' AND identifier = :value"
            ),
            {"value": row.original_identifier},
        ).scalar()
        if existing is not None:
            collided.append((row.identifier_id, row.original_identifier, existing))
            continue

        conn.execute(
            sa.text(
                "UPDATE identifiers SET type = 'URI', identifier = :value "
                "WHERE id = :id AND type = 'ISSN'"
            ),
            {"value": row.original_identifier, "id": row.identifier_id},
        )
        reverted += 1

    op.drop_table(BACKUP_TABLE)

    log.info(f"Put {reverted} identifier(s) back the way the URN arrived.")
    for identifier_id, value, other_id in collided:
        log.warning(
            f"Left identifier {identifier_id} as an ISSN: {value!r} is already "
            f"identifier {other_id}."
        )
