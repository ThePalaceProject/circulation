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

Converting is lossy. "urn:issn:03178471" and "urn:issn:0317-8471" both become
"0317-8471", so the spelling a URN arrived in is gone. The downgrade writes
the canonical "urn:issn:0317-8471" back, which is not always the string a feed
sent, so a rollback can leave a row the previous release no longer finds. That
only reaches a database that holds ISSN URNs, spelled some way other than the
canonical one, and then rolls this migration back. Recording every original
spelling is not worth the machinery for that.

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

    converted = 0
    unreadable: list[tuple[int, str]] = []
    collided: list[tuple[int, str, str, int]] = []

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
        if existing is not None:
            collided.append((row.id, row.identifier, issn, existing))
            continue

        conn.execute(
            sa.text(
                "UPDATE identifiers SET type = 'ISSN', identifier = :issn WHERE id = :id"
            ),
            {"issn": issn, "id": row.id},
        )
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

    # Every ISSN identifier goes back to being a URN. An ISSN identifier can
    # only come from parsing an ISSN URN, so leaving one behind would strand
    # it once the older code is reading feeds again.
    rows = conn.execute(
        sa.text(
            "SELECT id, identifier FROM identifiers WHERE type = 'ISSN' ORDER BY id"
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

    log.info(f"Turned {reverted} ISSN identifier(s) back into URNs.")
    for identifier_id, value, other_id in collided:
        log.warning(
            f"Left identifier {identifier_id} as an ISSN: {value!r} is already "
            f"identifier {other_id}."
        )
