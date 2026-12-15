# Periodical, PeriodicalVolume
from __future__ import annotations

from enum import StrEnum, auto
from typing import TYPE_CHECKING

from sqlalchemy import (
    Column,
    DateTime,
    Enum as AlchemyEnum,
    ForeignKey,
    Index,
    Integer,
    Unicode,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, Session, relationship

from palace.util.datetime_helpers import utc_now
from palace.util.exceptions import PalaceValueError

from palace.manager.sqlalchemy.model.base import Base
from palace.manager.sqlalchemy.util import get_one_or_create

if TYPE_CHECKING:
    from palace.manager.sqlalchemy.model.datasource import DataSource
    from palace.manager.sqlalchemy.model.edition import Edition
    from palace.manager.sqlalchemy.model.identifier import Identifier
    from palace.manager.sqlalchemy.model.resource import Resource


class SerialType(StrEnum):
    """What kind of serial publication a Periodical is."""

    MAGAZINE = auto()
    JOURNAL = auto()
    NEWSPAPER = auto()

    PERIODICAL = auto()
    # We know it comes out in issues, but not what kind of thing it is.


class Periodical(Base):
    """A serial publication: the magazine itself, not one of its issues.

    A Periodical is deliberately not a Work. There is nothing to lend here --
    no LicensePool, no delivery mechanism, no loan. Those belong to the
    individual issues, which are Editions. A Periodical holds only what stays
    the same from one issue to the next.

    A Periodical is identified by its Identifier, normally an ISSN. When it
    has no Identifier, fall back to its data source and its normalized
    sort title. The data source is only ever a fallback: when an Identifier is
    present it plays no part in deciding whether two rows are the same
    magazine, so the same ISSN from two sources is one Periodical.
    """

    __tablename__ = "periodicals"

    id: Mapped[int] = Column(Integer, primary_key=True)

    # The identifier this periodical is known by, normally an ISSN. Nullable,
    # because plenty of feeds hand us a magazine with no ISSN at all. Unique,
    # because the identifier is the periodical's identity: a second row for the
    # same ISSN would split one magazine's issues between two records.
    identifier_id = Column(
        Integer, ForeignKey("identifiers.id"), unique=True, nullable=True
    )
    identifier: Mapped[Identifier | None] = relationship(
        "Identifier", back_populates="periodical"
    )

    serial_type = Column(
        AlchemyEnum(SerialType, values_callable=lambda obj: [e.value for e in obj]),
        nullable=True,
    )

    title = Column(Unicode)
    sort_title = Column(Unicode)

    publisher = Column(Unicode)
    language = Column(Unicode)
    description = Column(Unicode)

    cover_id = Column(
        Integer,
        ForeignKey("resources.id", use_alter=True, name="fk_periodicals_cover_id"),
        index=True,
    )
    cover: Mapped[Resource | None] = relationship(
        "Resource", back_populates="cover_periodicals", foreign_keys=[cover_id]
    )

    # Where this periodical's metadata came from. This records provenance and
    # nothing more: see the class docstring on how identity works.
    data_source_id = Column(
        Integer, ForeignKey("datasources.id"), index=True, nullable=True
    )
    data_source: Mapped[DataSource | None] = relationship(
        "DataSource", back_populates="periodicals"
    )

    created = Column(DateTime(timezone=True), default=utc_now)
    updated = Column(DateTime(timezone=True), onupdate=utc_now)

    volumes: Mapped[list[PeriodicalVolume]] = relationship(
        "PeriodicalVolume", back_populates="periodical", uselist=True
    )

    # The issues of this periodical.
    editions: Mapped[list[Edition]] = relationship(
        "Edition", back_populates="periodical", uselist=True
    )

    # A periodical with no identifier is identified by its data source and its
    # sort title, so that pair has to be unique as well. The index also serves
    # the lookup. Rows that do have an identifier are left out: `identifier_id`
    # is unique on its own, and the data source is not part of identity there,
    # so the same ISSN from two sources stays one magazine.
    __table_args__ = (
        Index(
            "ix_periodicals_data_source_id_sort_title",
            "data_source_id",
            "sort_title",
            unique=True,
            postgresql_where=text("identifier_id IS NULL"),
        ),
    )

    @classmethod
    def lookup(
        cls,
        db: Session,
        identifier: Identifier | None,
        data_source: DataSource,
        sort_title: str | None,
    ) -> tuple[Periodical, bool]:
        """Find the periodical these details describe, creating it if it is new.

        This is where the identity rule in the class docstring is applied, kept
        next to the index that enforces it.

        :param db: Database session.
        :param identifier: The serial's own identifier, normally its ISSN.
        :param data_source: Where the metadata came from. Only used to tell
            periodicals apart when there is no identifier.
        :param sort_title: The serial's title as it sorts, already normalized.
        :return: The periodical, and whether it was just created.
        :raises PalaceValueError: If there is neither an identifier nor a sort
            title, which would leave nothing to recognize the row by.
        """
        if identifier is not None:
            # The data source is deliberately left out, so the same ISSN
            # arriving from two distributors is one periodical.
            return get_one_or_create(db, cls, identifier=identifier)

        if not sort_title:
            raise PalaceValueError(
                "Can't look up a periodical with neither an identifier nor a "
                "title: there would be nothing to recognize it by, and every "
                "import would create another row."
            )

        # `identifier_id` has to be part of the lookup, not just of the row we
        # would create. The unique index covering this pair only applies to
        # rows without an identifier, so a lookup that left it out could match
        # a row the index does not cover, and `get_one_or_create` would then
        # recover from a conflict by querying for something the database never
        # promised was unique.
        return get_one_or_create(
            db,
            cls,
            data_source=data_source,
            sort_title=sort_title,
            identifier_id=None,
        )

    def __repr__(self) -> str:
        return (
            f"<Periodical id={self.id} title={self.title!r} "
            f"identifier_id={self.identifier_id}>"
        )


class PeriodicalVolume(Base):
    """A group of issues within a Periodical: a volume, a year, a season."""

    __tablename__ = "periodical_volumes"

    id: Mapped[int] = Column(Integer, primary_key=True)

    # Not indexed on its own: the unique constraint below leads with this
    # column, so its index already serves lookups by periodical.
    periodical_id: Mapped[int] = Column(
        Integer, ForeignKey("periodicals.id"), nullable=False
    )
    periodical: Mapped[Periodical] = relationship(
        "Periodical", back_populates="volumes"
    )

    # What to call this volume on screen, for example "Volume 12" or "2024".
    label = Column(Unicode)

    # Where this volume sorts within its periodical. Lower comes first.
    position = Column(Integer)

    created = Column(DateTime(timezone=True), default=utc_now)
    updated = Column(DateTime(timezone=True), onupdate=utc_now)

    # The issues that make up this volume.
    editions: Mapped[list[Edition]] = relationship(
        "Edition", back_populates="periodical_volume", uselist=True
    )

    # A volume is named once within its periodical. Without this, two issues of
    # the same volume imported at the same moment by different workers each
    # create a row, because `get_one_or_create` only recovers from a concurrent
    # insert when the second one raises.
    #
    # A volume with no label is exempt, because Postgres treats nulls as
    # distinct here: we have nothing to tell two unlabelled volumes apart by,
    # so there is nothing to enforce.
    __table_args__ = (UniqueConstraint("periodical_id", "label"),)

    @property
    def name_for_permanent_work_id(self) -> str | None:
        """A stable name for this volume, for a permanent work ID.

        We prefer the position, which is a plain number, over the label, which
        is text a source wrote and two sources may word differently.

        This lives here because an issue's permanent work ID is worked out in
        two places — from an :class:`Edition` and from a ``BibliographicData``
        — and the two have to agree. One copy of the rule cannot drift from
        the other.
        """
        if self.position is not None:
            return str(self.position)
        label: str | None = self.label
        return label

    def __repr__(self) -> str:
        return (
            f"<PeriodicalVolume id={self.id} periodical_id={self.periodical_id} "
            f"label={self.label!r}>"
        )
