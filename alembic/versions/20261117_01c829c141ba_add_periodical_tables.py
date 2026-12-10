"""Add periodical tables

Revision ID: 01c829c141ba
Revises: 5ca948100902
Create Date: 2026-11-17 17:09:11.137683+00:00

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "01c829c141ba"
down_revision = "5ca948100902"
branch_labels = None
depends_on = None


# The kinds of serial we know about. This type is created with the
# periodicals table and dropped with it.
SERIAL_TYPE_ENUM = sa.Enum(
    "magazine", "journal", "newspaper", "periodical", name="serialtype"
)


def upgrade() -> None:
    # Everything here is additive: two new tables, and three new columns on
    # editions that are all nullable with no default. The previous release
    # does not know about any of it and keeps working, and nothing needs
    # backfilling.
    op.create_table(
        "periodicals",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("identifier_id", sa.Integer(), nullable=True),
        sa.Column("serial_type", SERIAL_TYPE_ENUM, nullable=True),
        sa.Column("title", sa.Unicode(), nullable=True),
        sa.Column("sort_title", sa.Unicode(), nullable=True),
        sa.Column("publisher", sa.Unicode(), nullable=True),
        sa.Column("language", sa.Unicode(), nullable=True),
        sa.Column("description", sa.Unicode(), nullable=True),
        sa.Column("cover_id", sa.Integer(), nullable=True),
        sa.Column("data_source_id", sa.Integer(), nullable=True),
        sa.Column("created", sa.DateTime(timezone=True), nullable=True),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["identifier_id"], ["identifiers.id"]),
        sa.ForeignKeyConstraint(["data_source_id"], ["datasources.id"]),
        sa.ForeignKeyConstraint(
            ["cover_id"], ["resources.id"], name="fk_periodicals_cover_id"
        ),
        sa.PrimaryKeyConstraint("id"),
        # The identifier is the periodical's identity, so there can only be one
        # row per identifier. Nulls do not collide in Postgres, so any number of
        # periodicals may have no identifier at all.
        sa.UniqueConstraint("identifier_id"),
    )
    op.create_index(
        op.f("ix_periodicals_data_source_id"), "periodicals", ["data_source_id"]
    )
    op.create_index(op.f("ix_periodicals_cover_id"), "periodicals", ["cover_id"])
    # A periodical with no identifier is identified by its data source and its
    # sort title instead, so that pair is unique among those rows. Rows that do
    # have an identifier are left out: the unique constraint above already
    # covers them, and their data source is not part of their identity.
    op.create_index(
        "ix_periodicals_data_source_id_sort_title",
        "periodicals",
        ["data_source_id", "sort_title"],
        unique=True,
        postgresql_where=sa.text("identifier_id IS NULL"),
    )

    op.create_table(
        "periodical_volumes",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("periodical_id", sa.Integer(), nullable=False),
        sa.Column("label", sa.Unicode(), nullable=True),
        sa.Column("position", sa.Integer(), nullable=True),
        sa.Column("created", sa.DateTime(timezone=True), nullable=True),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["periodical_id"], ["periodicals.id"]),
        sa.PrimaryKeyConstraint("id"),
        # A volume is named once within its periodical, so two workers
        # importing issues of the same volume at the same moment cannot each
        # create a row for it. Volumes with no label are exempt: nulls are
        # distinct here, and we have nothing to tell two unlabelled volumes
        # apart by.
        #
        # The index behind this constraint leads with `periodical_id`, so it
        # also serves lookups by periodical and there is no separate index on
        # that column.
        sa.UniqueConstraint("periodical_id", "label"),
    )

    # Everything below touches `editions`, which is large and busy, and this
    # migration runs while the previous release is still serving requests. So
    # it is worth being plain about what it costs that release.
    #
    # `alembic/env.py` runs every pending revision inside one transaction. It
    # never commits between the statements below, and nothing here can make it
    # do so. That single fact decides the rest: the strongest lock any one
    # statement takes is held until the whole migration ends, so the cost to
    # the running release is not each statement's own lock but the total time
    # this function takes.
    #
    # Adding a nullable column with no default is metadata only: Postgres
    # writes the new column into the catalog and leaves the rows alone. But it
    # takes ACCESS EXCLUSIVE to do it, and that lock -- which blocks reads as
    # well as writes -- is then held for the whole migration, including the
    # three index builds at the end, which are the only slow part. For that
    # whole stretch `editions` is closed to the previous release.
    op.add_column("editions", sa.Column("periodical_id", sa.Integer(), nullable=True))
    op.add_column(
        "editions", sa.Column("periodical_volume_id", sa.Integer(), nullable=True)
    )
    op.add_column("editions", sa.Column("issue_position", sa.Float(), nullable=True))

    # The foreign keys and the check are added NOT VALID, so they add no table
    # scan to the stretch `editions` is held for. Adding a constraint normally
    # makes Postgres read every existing row to prove it passes, and with the
    # lock above still held, that read would fall squarely inside the time the
    # previous release is shut out. NOT VALID skips it; the constraint is
    # still enforced on every row inserted or updated from here on, which is
    # all we need it for.
    #
    # They stay NOT VALID. The three columns were created a moment ago and are
    # NULL on every existing row, so the rows the scan would check cannot
    # fail: there is no bad data for it to find. VALIDATE CONSTRAINT later
    # would read the whole table to confirm that and mark them valid, which
    # buys only the planner's right to assume they hold -- nothing here asks
    # it to. If a future change wants them validated, that is its own
    # migration, and it can take the scan under a lock that does not block
    # readers or writers.
    op.create_foreign_key(
        "editions_periodical_id_fkey",
        "editions",
        "periodicals",
        ["periodical_id"],
        ["id"],
        postgresql_not_valid=True,
    )
    op.create_foreign_key(
        "editions_periodical_volume_id_fkey",
        "editions",
        "periodical_volumes",
        ["periodical_volume_id"],
        ["id"],
        postgresql_not_valid=True,
    )
    # A volume only means anything together with its periodical.
    op.create_check_constraint(
        "ck_editions_periodical_volume_requires_periodical",
        "editions",
        "periodical_volume_id IS NULL OR periodical_id IS NOT NULL",
        postgresql_not_valid=True,
    )

    # The three indexes are the only part of this migration that reads all of
    # `editions`. A plain CREATE INDEX takes only SHARE, but that does not
    # help here: the ACCESS EXCLUSIVE lock from the column adds above is still
    # held, so readers are shut out for as long as these builds run. This is
    # the migration's whole cost, and it is worth knowing the size of it.
    #
    # Measured on PostgreSQL 16 against 2,000,000 rows (a 1563 MB table), with
    # a reader querying `editions` 20 times a second throughout: the three
    # builds took 873ms, 211ms and 206ms, and the reader's longest single wait
    # was 1.27s -- the builds and the stall are the same thing. That is about
    # 0.65s per million rows, and it is a floor rather than a typical figure,
    # since the table was cached on a local SSD.
    #
    # It stays that cheap because all three indexes are partial and no row
    # matches their predicate yet: Postgres walks the heap to check, but sorts
    # and writes nothing. The cost is three sequential reads of the table and
    # nothing more, which at the size of this table is a blip rather than an
    # outage.
    #
    # If `editions` ever grows enough for a few seconds of closed table to
    # matter, the fix is not to change this migration but to split it: let the
    # columns ship in one release and build the indexes in the next. Separate
    # deploys are separate alembic runs, so the build would hold only SHARE
    # and readers would pass. Measured the same way, that took the reader's
    # longest wait from 1.27s to 0.01s. An autocommit block would get the same
    # result in one release, but it would commit any earlier revisions in the
    # same `upgrade head` run, so a later failure would leave the database
    # half migrated instead of rolling back.
    #
    # Building them CONCURRENTLY is not an option either, and not only
    # because of the transaction above: CREATE INDEX CONCURRENTLY cannot run
    # in this migration at all. It has to run outside a transaction, and it
    # waits for every transaction already open anywhere in the database
    # before it finishes. Migrations here run from
    # `InstanceInitializationScript`, under the `LOCK_ID_DB_INIT` advisory
    # lock, and every other instance starting at the same moment is sitting
    # in `SELECT pg_advisory_lock(...)` waiting for that lock -- an open
    # transaction that cannot end until this migration ends. The index build
    # waits for them, they wait for it, and nothing in Postgres breaks the
    # tie: it is not a lock cycle, so the deadlock detector does not see it.
    # `tests/migration/test_instance_init_script.py::test_locking` starts
    # three instances at once and hangs on exactly this.
    #
    # Measured on PostgreSQL 16 against a 50,000-row `editions`: with no other
    # session connected the concurrent build finishes in 0.07s; with one
    # backend blocked in `pg_advisory_lock`, or merely idle inside a
    # transaction, it never finishes, and cancelling it leaves an invalid
    # index behind. Making this concurrent needs the migration to run
    # somewhere other than under the startup lock, which is a deployment
    # change and not this migration's to make.
    #
    # All three indexes are partial on the column being set. That is the right
    # shape for them regardless of the build: lookups through them are always
    # for a particular magazine or volume, so rows where it is NULL can never
    # be returned, and on this table that is nearly every row -- almost no
    # edition is an issue of anything. Each index therefore stays small as the
    # table grows, as well as being cheap to create now.
    op.create_index(
        op.f("ix_editions_periodical_id"),
        "editions",
        ["periodical_id"],
        postgresql_where=sa.text("periodical_id IS NOT NULL"),
    )
    op.create_index(
        op.f("ix_editions_periodical_volume_id"),
        "editions",
        ["periodical_volume_id"],
        postgresql_where=sa.text("periodical_volume_id IS NOT NULL"),
    )
    # A magazine takes its cover from its most recent issue that has one, a
    # lookup that runs once per issue imported.
    #
    # Measured on 2,000 covered issues of one magazine: the lookup reads 2
    # rows instead of 2,000, and stops growing with the back catalogue. It
    # earns that through an incremental sort on `published`, so it does
    # nothing for a magazine where no issue has a publication date at all --
    # every row lands in one group, the full sort comes back, and the index
    # pages are read on top of it, which measured about 1.5x slower than no
    # index. That needs every issue to lack a date, and such a feed has worse
    # problems already, so it is not worth a second index.
    op.create_index(
        "ix_editions_periodical_cover",
        "editions",
        [
            "periodical_id",
            sa.text("published DESC NULLS LAST"),
            sa.text("issue_position DESC NULLS LAST"),
            sa.text("id DESC"),
        ],
        postgresql_where=sa.text("periodical_id IS NOT NULL AND cover_id IS NOT NULL"),
    )


def downgrade() -> None:
    # Dropped plainly rather than concurrently, for the reason given against
    # the index builds in `upgrade`: DROP INDEX CONCURRENTLY has the same two
    # requirements, no transaction and no other transaction open, and this
    # runs under the startup advisory lock where neither holds.
    op.drop_index("ix_editions_periodical_cover", table_name="editions")
    op.drop_index(op.f("ix_editions_periodical_volume_id"), table_name="editions")
    op.drop_index(op.f("ix_editions_periodical_id"), table_name="editions")

    op.drop_constraint(
        "ck_editions_periodical_volume_requires_periodical", "editions", type_="check"
    )
    op.drop_constraint(
        "editions_periodical_volume_id_fkey", "editions", type_="foreignkey"
    )
    op.drop_constraint("editions_periodical_id_fkey", "editions", type_="foreignkey")
    op.drop_column("editions", "issue_position")
    op.drop_column("editions", "periodical_volume_id")
    op.drop_column("editions", "periodical_id")

    op.drop_table("periodical_volumes")

    op.drop_index("ix_periodicals_data_source_id_sort_title", table_name="periodicals")
    op.drop_index(op.f("ix_periodicals_cover_id"), table_name="periodicals")
    op.drop_index(op.f("ix_periodicals_data_source_id"), table_name="periodicals")
    op.drop_table("periodicals")

    # Dropping the tables leaves the enum type behind, so remove it by hand.
    SERIAL_TYPE_ENUM.drop(op.get_bind(), checkfirst=False)
