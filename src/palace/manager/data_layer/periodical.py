from __future__ import annotations

from pydantic import field_validator

from palace.manager.data_layer.base.frozen import BaseFrozenData
from palace.manager.data_layer.identifier import IdentifierData
from palace.manager.sqlalchemy.model.periodical import SerialType
from palace.manager.util.languages import LanguageCodes


class PeriodicalData(BaseFrozenData):
    """The serial a publication is an issue of, as a source described it.

    This is what a feed said about an issue's magazine, journal or newspaper,
    before anything has been looked up or created in the database. An importer
    turns it into a :class:`~palace.manager.sqlalchemy.model.periodical.Periodical`,
    a :class:`~palace.manager.sqlalchemy.model.periodical.PeriodicalVolume` and
    a place for the issue within that volume.

    Every field is optional. Sources leave most of them out: a feed that says
    only that an issue belongs to a magazine called "Harper's" gives us a
    title and nothing else.

    The OPDS 2.0 extractor fills this in from ``belongsTo``, and
    ``BibliographicData.apply`` turns it into ``periodicals`` and
    ``periodical_volumes`` rows that the issue is linked to.
    """

    serial_type: SerialType | None = None
    """What kind of serial this is, where the source said.

    ``SerialType.PERIODICAL`` means the source said it comes out in issues but
    not what kind of thing it is. ``None`` means it did not say at all.
    """

    serial_type_guessed: bool = False
    """True when the kind above is a guess rather than something the source said.

    A feed naming the serial with ``schema:Periodical`` is read as a magazine,
    because schema.org has one name for magazines, journals and newspapers
    alike. Only the extractor can see this, so whatever creates a
    ``Periodical`` reports it and the vendor can be asked which it meant.
    """

    identifier: IdentifierData | None = None
    """What the serial is identified by, normally its ISSN.

    This is the identifier of the magazine, not of the issue. It is what
    merges the same magazine arriving from two different distributors, so a
    source that gives one is giving us the most useful thing it has.
    """

    title: str | None = None
    """The name of the serial, for example "Harper's Magazine"."""

    sort_title: str | None = None
    """The name of the serial as it should sort, for example "Harper's Magazine"."""

    publisher: str | None = None
    """Who publishes the serial."""

    language: str | None = None
    """The language the serial is published in, as a three-letter code."""

    volume_label: str | None = None
    """What to call this issue's volume on screen, for example "Volume 12" or "2024".

    Most consumer magazines have no volume at all, and we never make one up.
    """

    volume_position: int | None = None
    """Where this issue's volume sorts within the serial. Lower comes first."""

    issue_position: int | float | None = None
    """Where this issue sorts within its volume. Lower comes first.

    This allows a decimal, because an issue sitting between two numbered
    issues (#0, a half issue, #14.1) needs one to sort in the right place.
    The value is only ever a sort key, so we keep whichever we were given.
    """

    issue_position_from_date: bool = False
    """True when the position above was worked out from the issue's date.

    A numbered issue gives 1, 2, 3; a dated one gives 20261101. The two are
    not comparable, so a volume holding some of each sorts wrongly. This says
    which issues would need rewriting to put them on one scale.
    """

    @field_validator("language")
    @classmethod
    def _convert_language_alpha3(cls, value: str | None) -> str | None:
        """Store the language the same way an issue's language is stored.

        ``BibliographicData`` converts a language to its three-letter code as
        it comes in, and sources hand us the two-letter one. Without the same
        conversion here, a magazine would be stored as "en" while its own
        issues were stored as "eng".
        """
        if value is not None:
            value = LanguageCodes.string_to_alpha_3(value)
        return value
