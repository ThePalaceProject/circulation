from __future__ import annotations

import datetime
from collections import defaultdict
from typing import Any, Final, Literal, Self, overload

from pydantic import Field, field_validator, model_validator
from sqlalchemy import and_, desc, nullslast
from sqlalchemy.orm import Query, Session

from palace.util.exceptions import PalaceValueError

from palace.manager.core.classifier import NO_NUMBER, NO_VALUE
from palace.manager.data_layer.base.mutable import BaseMutableData
from palace.manager.data_layer.circulation import CirculationData
from palace.manager.data_layer.contributor import ContributorData
from palace.manager.data_layer.identifier import IdentifierData
from palace.manager.data_layer.link import LinkData
from palace.manager.data_layer.measurement import MeasurementData
from palace.manager.data_layer.periodical import PeriodicalData
from palace.manager.data_layer.policy.presentation import PresentationCalculationPolicy
from palace.manager.data_layer.policy.replacement import ReplacementPolicy
from palace.manager.data_layer.subject import SubjectData
from palace.manager.sqlalchemy.constants import DataSourceConstants, LinkRelations
from palace.manager.sqlalchemy.model.classification import Classification
from palace.manager.sqlalchemy.model.collection import Collection
from palace.manager.sqlalchemy.model.contributor import Contributor
from palace.manager.sqlalchemy.model.datasource import DataSource
from palace.manager.sqlalchemy.model.edition import Edition
from palace.manager.sqlalchemy.model.identifier import Identifier
from palace.manager.sqlalchemy.model.licensing import LicensePool, RightsStatus
from palace.manager.sqlalchemy.model.periodical import (
    Periodical,
    PeriodicalVolume,
    SerialType,
)
from palace.manager.sqlalchemy.model.resource import Hyperlink, Resource
from palace.manager.sqlalchemy.util import get_one, get_one_or_create
from palace.manager.util import TitleProcessor
from palace.manager.util.languages import LanguageCodes
from palace.manager.util.median import median
from palace.manager.util.permanent_work_id import BOOK_GROUPING_CATEGORY

_BASIC_EDITION_FIELDS: list[str] = [
    "title",
    "sort_title",
    "subtitle",
    "language",
    "medium",
    "duration",
    "series",
    "series_position",
    "publisher",
    "imprint",
    "issued",
    "published",
    # An issue of a magazine keeps its periodical, its volume and its place in
    # that volume when editions are merged into a combined presentation
    # edition. Without these, a work built from more than one source edition
    # would lose the link and `Work.periodical` would come back None.
    "periodical_id",
    "periodical_volume_id",
    "issue_position",
]

# The three above describe one membership: this issue, of that volume, of that
# magazine. They are read off an edition together and written together, never
# one at a time -- see `_merge_periodical_fields`.
_PERIODICAL_LINK_FIELDS: Final[tuple[str, ...]] = (
    "periodical_id",
    "periodical_volume_id",
    "issue_position",
)

_PERIODICAL_FIELDS: Final[frozenset[str]] = frozenset(_PERIODICAL_LINK_FIELDS) | {
    "periodical"
}
"""Every field that only means anything for an issue of a periodical.

The resolved link above, plus the unresolved `periodical` an importer reads it
from. The fingerprint leaves out whichever of them are unset, so a field added
to the link is covered here rather than having to be listed twice.
"""

_REL_REQUIRES_NEW_PRESENTATION_EDITION: list[str] = [
    LinkRelations.IMAGE,
    LinkRelations.THUMBNAIL_IMAGE,
]
_REL_REQUIRES_FULL_RECALCULATION: list[str] = [LinkRelations.DESCRIPTION]


class BibliographicData(BaseMutableData):
    """A (potentially partial) set of bibliographic data for a published work."""

    title: str | None = None
    subtitle: str | None = None
    sort_title: str | None = None
    language: str | None = None
    medium: str | None = None
    series: str | None = None
    series_position: int | None = None
    periodical: PeriodicalData | None = None
    """The serial this is an issue of, as the source described it.

    This is the unresolved side of the periodical fields: what a feed said,
    before anything has been looked up or created. An importer reads it and
    fills in the three fields below. The fields below are the resolved side,
    database ids that are copied from edition to edition when source editions
    are merged into a presentation edition, and nothing fills them in from a
    feed.
    """

    periodical_id: int | None = None
    periodical_volume_id: int | None = None
    issue_position: int | float | None = None
    """Where this issue sorts within its volume, once resolved.

    This allows a decimal for the same reason
    :attr:`~palace.manager.data_layer.periodical.PeriodicalData.issue_position`
    does, and because this is the field an importer assigns to: the basic
    edition fields are copied onto the edition from here, and assignment is
    validated, so a narrower type here would reject a decimal position rather
    than store it.
    """
    publisher: str | None = None
    imprint: str | None = None
    issued: datetime.date | None = None
    published: datetime.date | None = None
    identifiers: list[IdentifierData] = Field(default_factory=list)
    subjects: list[SubjectData] = Field(default_factory=list)
    contributors: list[ContributorData] = Field(default_factory=list)
    measurements: list[MeasurementData] = Field(default_factory=list)
    links: list[LinkData] = Field(default_factory=list)
    duration: float | None = None
    permanent_work_id: str | None = None
    # Note: brought back to keep callers of bibliographic extraction process_one() methods simple.
    circulation: CirculationData | None = None

    @field_validator("language")
    @classmethod
    def _convert_langage_alpha3(cls, value: str | None) -> str | None:
        if value is not None:
            value = LanguageCodes.string_to_alpha_3(value)
        return value

    @field_validator("links")
    @classmethod
    def _filter_links(cls, links: list[LinkData]) -> list[LinkData]:
        return [link for link in links if link.rel in Hyperlink.BIBLIOGRAPHIC_ALLOWED]

    @model_validator(mode="after")
    def _primary_identifier_in_identifiers(self) -> Self:
        if (
            self.primary_identifier_data
            and self.primary_identifier_data not in self.identifiers
        ):
            self.identifiers.append(self.primary_identifier_data)

        return self

    def fields_excluded_from_hash(self) -> set[str]:
        """Exclude the nested circulation data from the bibliographic fingerprint.

        ``CirculationData`` is considered separate from bibliographic data and keeps
        its own fingerprint, which already covers the delivery formats -- see
        :meth:`~palace.manager.data_layer.circulation.CirculationData.fields_excluded_from_hash`.
        An importer that carries one ``CirculationData`` per title therefore detects a
        format change through that object, and nothing needs folding in here.

        The exclusion also has to stay for a mechanical reason: ``CirculationData``
        inherits ``created_at``, which defaults to the current time, and the set
        returned here is applied by ``model_dump(exclude=...)`` to top-level names
        only. Including ``circulation`` would pull a nested, always-changing timestamp
        into the fingerprint and re-import every book on every run.

        The periodical fields are left out as well, but only while they are
        unset, which is why this is worked out per object rather than being a
        fixed set. A book that is not an issue of anything hashes exactly as it
        did before those fields existed, so adding them does not change the
        fingerprint of every title already stored and does not send every title
        through a needless re-apply the next time an import touches it. An
        issue of a magazine does carry them, so a change to one is still a
        change worth re-importing.

        This is a trade: a little work on every hash, against having to
        invalidate every stored fingerprint whenever these fields change.
        """
        excluded = super().fields_excluded_from_hash().union({"circulation"})
        return excluded | {
            field for field in _PERIODICAL_FIELDS if getattr(self, field) is None
        }

    @classmethod
    def from_edition(cls, edition: Edition) -> BibliographicData:
        """Create a basic BibliographicData object for the given Edition.

        This doesn't contain everything but it contains enough
        information to run guess_license_pools.
        """
        kwargs: dict[str, Any] = dict()
        for field in _BASIC_EDITION_FIELDS:
            kwargs[field] = getattr(edition, field)

        contributors: list[ContributorData] = []
        for contribution in edition.contributions:
            contributor = ContributorData.from_contribution(contribution)
            contributors.append(contributor)

        if not edition.contributions:
            # This should only happen for low-quality data sources such as
            # the NYT best-seller API.
            if edition.sort_author and edition.sort_author != Edition.UNKNOWN_AUTHOR:
                contributors.append(
                    ContributorData(
                        sort_name=edition.sort_author,
                        display_name=edition.author,
                        roles=[Contributor.Role.PRIMARY_AUTHOR],
                    )
                )

        i = edition.primary_identifier
        primary_identifier = IdentifierData.from_identifier(i)

        links: list[LinkData] = []
        for link in i.links:
            link_data = LinkData(rel=link.rel, href=link.resource.url)
            links.append(link_data)

        return BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=primary_identifier,
            contributors=contributors,
            links=links,
            updated_at=edition.updated_at,
            **kwargs,
        )

    def _merge_periodical_fields(self, bibliographic: BibliographicData) -> None:
        """Take the other object's periodical link, all of it or none of it.

        The three fields describe one membership, so choosing between them one
        at a time can pair one magazine with another magazine's volume: a
        source naming only the magazine would overwrite `periodical_id` and
        leave the volume from a source that named a different one. Nothing
        downstream catches that -- the edition's check constraint only refuses
        a volume with no periodical at all, not a volume of the wrong
        periodical.

        A source that does not name a periodical contributes none of the
        three, even if it set one of the other two on its own. An issue
        position without a magazine to read it against says nothing.

        :param bibliographic: The object whose link is being merged in.
        """
        if bibliographic.periodical_id is None:
            return
        self.periodical_id = bibliographic.periodical_id
        self.periodical_volume_id = bibliographic.periodical_volume_id
        self.issue_position = bibliographic.issue_position

    @property
    def primary_author(self) -> ContributorData | None:
        primary_author = None
        for tier in Contributor.author_contributor_tiers():
            for c in self.contributors:
                for role in tier:
                    if role in c.roles:
                        primary_author = c
                        break
                if primary_author:
                    break
            if primary_author:
                break
        return primary_author

    def update(self, bibliographic: BibliographicData) -> None:
        """Update this BibliographicData object with values from the
        given BibliographicData object.

        TODO: We might want to take a policy object as an argument.
        """

        fields = _BASIC_EDITION_FIELDS
        for field in fields:
            if field in _PERIODICAL_LINK_FIELDS:
                continue
            new_value = getattr(bibliographic, field)
            if new_value is not None and new_value != "":
                setattr(self, field, new_value)

        self._merge_periodical_fields(bibliographic)

        new_value = getattr(bibliographic, "contributors")
        if new_value and isinstance(new_value, list):
            old_value = getattr(self, "contributors")
            # if we already have a better value, don't override it with a "missing info" placeholder value
            if not (old_value and new_value[0].sort_name == Edition.UNKNOWN_AUTHOR):
                setattr(self, "contributors", new_value)

    def calculate_permanent_work_id(self, _db: Session) -> str | None:
        """Try to calculate a permanent work ID from this BibliographicData.

        This has to match what :meth:`Edition.calculate_permanent_work_id`
        works out for the same item, so it asks the same question about the
        medium and hands over the same fields. An issue of a periodical gets a
        grouping category of its own, so that issues of one periodical don't
        all share a permanent work ID.
        """
        primary_author = self.primary_author

        if not primary_author:
            return None

        if not self.title:
            return None

        # An issue with no publication date is told apart by its position
        # within its volume, so both have to go across, the same ones the
        # Edition hands over. When the medium is missing we treat the item as
        # a book, which is what we did before we looked at the medium at all.
        volume = (
            _db.get(PeriodicalVolume, self.periodical_volume_id)
            if self.periodical_volume_id is not None
            else None
        )
        grouping_category = (
            Edition.grouping_category_for_permanent_work_id(
                self.medium,
                published=self.published,
                issue_position=self.issue_position,
                volume=volume.name_for_permanent_work_id if volume else None,
            )
            or BOOK_GROUPING_CATEGORY
        )

        sort_author = primary_author.sort_name
        pwid = Edition.calculate_permanent_work_id_for_title_and_author(
            self.title, sort_author, grouping_category
        )
        self.permanent_work_id = pwid
        return pwid

    def associate_with_identifiers_based_on_permanent_work_id(
        self, _db: Session
    ) -> None:
        """Try to associate this object's primary identifier with
        the primary identifiers of Editions in the database which share
        a permanent work ID.
        """
        if not self.primary_identifier_data or not self.permanent_work_id:
            # We don't have the information necessary to carry out this
            # task.
            return

        if not self.medium:
            # We don't know the medium of this item, and we only want
            # to associate it with other items of the same type.
            return

        primary_identifier = self.load_primary_identifier(_db)

        # Try to find the primary identifiers of other Editions with
        # the same permanent work ID and the same medium, representing
        # books already in our collection.
        qu = (
            _db.query(Identifier)
            .join(Identifier.primarily_identifies)
            .filter(Edition.permanent_work_id == self.permanent_work_id)
            .filter(Identifier.type.in_(Identifier.LICENSE_PROVIDING_IDENTIFIER_TYPES))
            .filter(Edition.medium == self.medium)
        )
        identifiers_same_work_id = qu.all()
        for same_work_id in identifiers_same_work_id:
            if (
                same_work_id.type != self.primary_identifier_data.type
                or same_work_id.identifier != self.primary_identifier_data.identifier
            ):
                self.log.info(
                    "Discovered that %r is equivalent to %r because of matching permanent work ID %s",
                    same_work_id,
                    primary_identifier,
                    self.permanent_work_id,
                )
                primary_identifier.equivalent_to(
                    self.load_data_source(_db), same_work_id, 0.85
                )

    @overload
    def edition(
        self, _db: Session, autocreate: Literal[True] = ...
    ) -> tuple[Edition, bool]: ...

    @overload
    def edition(
        self, _db: Session, autocreate: bool
    ) -> tuple[Edition | None, bool]: ...

    def edition(
        self, _db: Session, autocreate: bool = True
    ) -> tuple[Edition | None, bool]:
        """Find or create the edition described by this BibliographicData object."""
        if not self.primary_identifier_data:
            raise PalaceValueError(
                "Cannot find edition: BibliographicData has no primary identifier."
            )

        data_source = self.load_data_source(_db, autocreate=autocreate)

        return Edition.for_foreign_id(
            _db,
            data_source,
            self.primary_identifier_data.type,
            self.primary_identifier_data.identifier,
            autocreate=autocreate,
        )

    def consolidate_identifiers(self) -> None:
        by_weight: defaultdict[tuple[str, str], list[float]] = defaultdict(list)
        for i in self.identifiers:
            by_weight[(i.type, i.identifier)].append(i.weight)
        new_identifiers: list[IdentifierData] = []
        for (type, identifier), weights in list(by_weight.items()):
            new_identifiers.append(
                IdentifierData(type=type, identifier=identifier, weight=median(weights))
            )
        self.identifiers = new_identifiers

    def guess_license_pools(self, _db: Session) -> dict[LicensePool, float]:
        """Try to find existing license pools for this BibliographicData."""
        potentials: dict[LicensePool, float] = {}
        for contributor in self.contributors:
            if not any(
                x in contributor.roles
                for x in (Contributor.Role.AUTHOR, Contributor.Role.PRIMARY_AUTHOR)
            ):
                continue
            contributor_sort_name = contributor.find_sort_name(_db)

            base = (
                _db.query(Edition)
                .filter(Edition.title.ilike(self.title))
                .filter(Edition.medium == Edition.BOOK_MEDIUM)
            )

            # A match based on work ID is the most reliable.
            pwid = self.calculate_permanent_work_id(_db)
            clause = and_(
                Edition.data_source_id == LicensePool.data_source_id,
                Edition.primary_identifier_id == LicensePool.identifier_id,
            )
            qu = base.filter(Edition.permanent_work_id == pwid).join(
                LicensePool, clause
            )
            success = self._run_query(qu, potentials, 0.95)
            if not success and contributor_sort_name:
                qu = base.filter(Edition.sort_author == contributor_sort_name)
                success = self._run_query(qu, potentials, 0.9)
            if not success and contributor.display_name:
                qu = base.filter(Edition.author == contributor.display_name)
                success = self._run_query(qu, potentials, 0.8)
            if not success:
                # Look for the book by an unknown author (our mistake)
                qu = base.filter(Edition.author == Edition.UNKNOWN_AUTHOR)
                success = self._run_query(qu, potentials, 0.45)
            if not success:
                # See if there is any book with this title at all.
                success = self._run_query(base, potentials, 0.3)
        return potentials

    def _run_query(
        self,
        qu: Query[Edition],
        potentials: dict[LicensePool, float],
        confidence: float,
    ) -> bool:
        success = False
        for i in qu:
            pools = i.license_pools
            for lp in pools:
                if lp and lp.deliverable and potentials.get(lp, 0) < confidence:
                    potentials[lp] = confidence
                    success = True
        return success

    def _validate_primary_identifier(self, edition: Edition) -> None:
        """Validate that primary identifier matches between data and edition.

        :param edition: Edition to validate against.
        :raises: PalaceValueError if identifiers don't match.
        """
        if self.primary_identifier_data:
            if (
                Identifier.get_active_type(self.primary_identifier_data.type)
                != Identifier.get_active_type(edition.primary_identifier.type)
                or self.primary_identifier_data.identifier.lower()
                != edition.primary_identifier.identifier.lower()
            ):
                raise PalaceValueError(
                    f"BibliographicData's primary identifier "
                    f"({self.primary_identifier_data.type}/{self.primary_identifier_data.identifier}) does not "
                    f"match edition's primary identifier ({edition.primary_identifier!r})"
                )

    def _update_basic_fields(self, db: Session, edition: Edition) -> bool:
        """Update basic edition fields from bibliographic data.

        :param db: Database session, passed on to the periodical write.
        :param edition: Edition to update.
        :return: True if any fields were changed.
        """
        fields_changed = False
        fields = _BASIC_EDITION_FIELDS + ["permanent_work_id"]
        for field in fields:
            if field in _PERIODICAL_LINK_FIELDS:
                continue
            old_edition_value = getattr(edition, field)
            new_bibliographic_value = getattr(self, field)
            if (
                new_bibliographic_value is not None
                and new_bibliographic_value != ""
                and (new_bibliographic_value != old_edition_value)
            ):
                if new_bibliographic_value in [NO_VALUE, NO_NUMBER]:
                    new_bibliographic_value = None
                setattr(edition, field, new_bibliographic_value)
                fields_changed = True

        if self._write_periodical_fields(db, edition):
            fields_changed = True
        return fields_changed

    @property
    def _is_combined_presentation_edition(self) -> bool:
        """Is this the merged view of every edition behind one identifier?

        `LicensePool.set_presentation_edition` is the only place that builds a
        `BibliographicData` under this data source, and it does so by merging
        in every source edition. That makes this object complete rather than
        partial: a field it does not set is a field no source supplies, not a
        field some other import will fill in later.
        """
        return self.data_source_name == DataSourceConstants.PRESENTATION_EDITION

    def _write_periodical_fields(self, db: Session, edition: Edition) -> bool:
        """Put the periodical link onto the edition as a unit.

        Same rule as `_merge_periodical_fields`, on the way out to an Edition:
        all three fields or none, so the edition cannot be left holding one
        magazine and another magazine's volume.

        Naming no periodical means two different things depending on who is
        asking. An ordinary import describes part of a title, so it leaves the
        existing link alone -- a feed that says nothing about magazines is not
        saying the issue left its magazine. The combined presentation edition
        has already merged every source, so there it does mean exactly that,
        and the link is cleared. Without that, an issue that loses its
        magazine upstream would keep reporting the old one through
        `Work.periodical` for as long as the combined edition is reused.

        :param db: Database session, used to look the link's rows up.
        :param edition: Edition to update.
        :return: True if the edition's link changed.
        """
        new: tuple[int | None, int | None, int | float | None]
        if self.periodical_id is None:
            if not self._is_combined_presentation_edition:
                return False
            # No source edition supplies a periodical, so the whole link goes.
            # Spelled out rather than copied from self, so that a volume or an
            # issue position left behind on this object cannot be written
            # without the periodical that gives it meaning.
            new = (None, None, None)
        else:
            new = (self.periodical_id, self.periodical_volume_id, self.issue_position)
        old = (
            edition.periodical_id,
            edition.periodical_volume_id,
            edition.issue_position,
        )
        if new == old:
            return False

        # Written through `set_periodical` rather than onto the three foreign
        # key columns, so that `edition.periodical` is right straight away.
        # Assigning the columns alone leaves a relationship that has already
        # been loaded pointing at the old magazine until the session is
        # expired, and `Work.periodical` reads it through that relationship --
        # which is the stale answer this method exists to prevent.
        #
        # `set_periodical` also refuses a volume belonging to a different
        # periodical. That pair cannot be built here, since the three values
        # are merged as a unit from a single source, so the check is there to
        # catch an extractor that has gone wrong rather than to be relied on.
        periodical_id, volume_id, issue_position = new
        edition.set_periodical(
            db.get(Periodical, periodical_id) if periodical_id is not None else None,
            (db.get(PeriodicalVolume, volume_id) if volume_id is not None else None),
            issue_position,
        )
        return True

    def _handle_identifier_equivalencies(
        self,
        db: Session,
        identifier: Identifier,
        data_source: DataSource,
    ) -> None:
        """Create equivalencies between given identifiers and primary identifier.

        :param db: Database session.
        :param identifier: Primary identifier.
        :param data_source: Data source for equivalencies.
        """

        # TODO: remove equivalencies when replace.identifiers is True.
        if self.identifiers is not None:
            for identifier_data in self.identifiers:
                if not identifier_data.identifier:
                    continue
                if (
                    identifier_data.identifier == identifier.identifier
                    and identifier_data.type == identifier.type
                ):
                    # These are the same identifier.
                    continue
                new_identifier, _ = Identifier.for_foreign_id(
                    db, identifier_data.type, identifier_data.identifier
                )
                identifier.equivalent_to(
                    data_source, new_identifier, identifier_data.weight
                )

    def _update_subjects(
        self,
        db: Session,
        identifier: Identifier,
        data_source: DataSource,
        replace_subjects: bool,
    ) -> bool:
        """Update subjects and classifications for the identifier.

        :param db: Database session.
        :param identifier: Identifier to update.
        :param data_source: Data source for classifications.
        :param replace_subjects: Whether to replace existing subjects.
        :return: True if changes require full recalculation.
        """
        requires_full_recalculation = False
        new_subjects = set(self.subjects if self.subjects else [])

        if replace_subjects:
            # Remove any old Subjects from this data source, unless they
            # are also in the list of new subjects.
            surviving_classifications = []

            def _key(classification: Classification) -> SubjectData:
                s = classification.subject
                return SubjectData(
                    type=s.type,
                    identifier=s.identifier,
                    name=s.name,
                    weight=classification.weight,
                )

            for classification in identifier.classifications:
                if classification.data_source == data_source:
                    key = _key(classification)
                    if key not in new_subjects:
                        # The data source has stopped claiming that
                        # this classification should exist.
                        db.delete(classification)
                        requires_full_recalculation = True
                    else:
                        # The data source maintains that this
                        # classification is a good idea. We don't have
                        # to do anything.
                        new_subjects.remove(key)
                        surviving_classifications.append(classification)
                else:
                    # This classification comes from some other data
                    # source.  Don't mess with it.
                    surviving_classifications.append(classification)
            identifier.classifications = surviving_classifications

        # Apply all new subjects to the identifier.
        for subject in new_subjects:
            try:
                identifier.classify(
                    data_source,
                    subject.type,
                    subject.identifier,
                    subject.name,
                    weight=subject.weight,
                )
                requires_full_recalculation = True
            except ValueError as e:
                self.log.error(
                    f"Error classifying subject: {subject} for identifier {identifier}: {e}"
                )

        return requires_full_recalculation

    def _update_links(
        self,
        db: Session,
        identifier: Identifier,
        data_source: DataSource,
        replace_links: bool,
    ) -> tuple[dict[LinkData, Hyperlink], bool, bool]:
        """Update links for the identifier.

        :param db: Database session.
        :param identifier: Identifier to update.
        :param data_source: Data source for links.
        :param replace_links: Whether to replace existing links.
        :return: Tuple of (link_objects dict, requires_new_presentation, requires_full_recalc).
        """
        requires_new_presentation = False
        requires_full_recalculation = False
        old_links = set()
        new_links = set()

        # Associate all links with the primary identifier.
        if replace_links and self.links is not None:
            for hyperlink in identifier.links:
                if hyperlink.data_source == data_source:
                    old_links.add(hyperlink)

        link_objects = {}

        for link in self.links:
            if link.rel in Hyperlink.BIBLIOGRAPHIC_ALLOWED:
                original_resource = None
                if link.original:
                    rights_status = RightsStatus.lookup(db, link.original.rights_uri)
                    original_resource, _ = get_one_or_create(
                        db,
                        Resource,
                        url=link.original.href,
                    )
                    if not original_resource.data_source:
                        original_resource.data_source = data_source
                    original_resource.rights_status = rights_status
                    original_resource.rights_explanation = (
                        link.original.rights_explanation
                    )
                    if link.original.content:
                        original_resource.set_fetched_content(
                            link.original.guessed_media_type,
                            link.original.content,
                            None,
                        )

                link_obj, _ = identifier.add_link(
                    rel=link.rel,
                    href=link.href,
                    data_source=data_source,
                    media_type=link.guessed_media_type,
                    content=link.content,
                    rights_status_uri=link.rights_uri,
                    rights_explanation=link.rights_explanation,
                    original_resource=original_resource,
                    transformation_settings=link.transformation_settings,
                    db=db,
                )

                new_links.add(link_obj)

                if link.rel in _REL_REQUIRES_NEW_PRESENTATION_EDITION:
                    requires_new_presentation = True
                elif link.rel in _REL_REQUIRES_FULL_RECALCULATION:
                    requires_full_recalculation = True

                link_objects[link] = link_obj
                if link.thumbnail:
                    thumbnail = link.thumbnail
                    thumbnail_obj, _ = identifier.add_link(
                        rel=thumbnail.rel,
                        href=thumbnail.href,
                        data_source=data_source,
                        media_type=thumbnail.guessed_media_type,
                        content=thumbnail.content,
                    )
                    new_links.add(thumbnail_obj)
                    requires_new_presentation = True
                    if thumbnail_obj.resource and thumbnail_obj.resource.representation:
                        # Representation exists, set thumbnail_of if needed
                        if (
                            thumbnail_obj.resource.representation.thumbnail_of
                            != link_obj.resource.representation
                        ):
                            thumbnail_obj.resource.representation.thumbnail_of = (
                                link_obj.resource.representation
                            )
                    else:
                        self.log.error(
                            "Thumbnail link %r cannot be marked as a thumbnail of %r because it has no Representation, probably due to a missing media type."
                            % (link.thumbnail, link)
                        )

        if old_links != new_links:
            links_to_delete = old_links - new_links
            for link_to_delete in links_to_delete:
                db.delete(link_to_delete)
                identifier.links.remove(link_to_delete)

        return link_objects, requires_new_presentation, requires_full_recalculation

    def _update_measurements(
        self,
        identifier: Identifier,
        data_source: DataSource,
    ) -> bool:
        """Update measurements for the identifier.

        :param identifier: Identifier to update.
        :param data_source: Data source for measurements.
        :return: True if measurements were added (requires full recalculation).
        """
        if not self.measurements:
            return False

        for measurement in self.measurements:
            identifier.add_measurement(
                data_source,
                measurement.quantity_measured,
                measurement.value,
                measurement.weight,
                (
                    measurement.taken_at
                    if measurement.taken_at is not None
                    else self.as_of_timestamp
                ),
            )
        return True

    def _set_missing_sort_author(self, edition: Edition) -> bool:
        """Set edition sort_author if missing and we have primary author data.

        :param edition: Edition to update.
        :return: True if sort_author was set.
        """
        if not edition.sort_author:
            # This may be a situation like the NYT best-seller list where
            # we know the display name of the author but weren't able
            # to normalize that name.
            primary_author = self.primary_author
            if primary_author:
                self.log.info(
                    "In the absence of Contributor objects, setting Edition author name to %s/%s",
                    primary_author.sort_name,
                    primary_author.display_name,
                )
                edition.sort_author = primary_author.sort_name
                return True
        return False

    def _process_thumbnails(
        self,
        db: Session,
        data_source: DataSource,
        link_objects: dict[LinkData, Hyperlink],
    ) -> None:
        """Process thumbnails for images.

        :param db: Database session.
        :param data_source: Data source for thumbnails.
        :param link_objects: Mapping of LinkData to Hyperlink objects.
        """
        has_image = any(link.rel == Hyperlink.IMAGE for link in self.links)
        for link in self.links:
            link_obj = link_objects.get(link)
            if not link_obj:
                continue

            if link_obj.rel == Hyperlink.THUMBNAIL_IMAGE and has_image:
                # This is a thumbnail but we also have a full-sized image link
                continue

            elif link.thumbnail:
                # We need to make sure that its thumbnail exists locally and
                # is associated with the original image.
                self.make_thumbnail(db, data_source, link, link_obj)

    def _update_edition_timestamp(self, edition: Edition) -> None:
        """Update edition timestamp and content hash based on the current data.

        Both fields are updated together to preserve the invariant that
        ``updated_at_data_hash`` reflects the content as of ``updated_at``.
        When the incoming data is strictly older than what is stored
        (``as_of_timestamp < edition.updated_at``), neither field is touched —
        the edition's last-known state is already newer.

        The comparison is ``<=`` (not ``<``) so that equal-timestamp imports
        with changed content still store the new hash. Using ``<`` would leave
        ``updated_at_data_hash`` out of sync when the timestamp does not advance,
        causing every subsequent re-import to see a hash mismatch and re-apply.

        :param edition: Edition to update.
        """
        updated_at = self.as_of_timestamp

        # Both fields are updated together so updated_at_data_hash always reflects
        # the content as of updated_at. The <= comparison ensures equal-timestamp
        # imports with changed content still record the new hash.
        if edition.updated_at is None or edition.updated_at <= updated_at:
            edition.updated_at = updated_at
            edition.updated_at_data_hash = self.calculate_hash()

    def _report_guessed_serial_type(
        self,
        data: PeriodicalData,
        identifier: Identifier | None,
        data_source: DataSource,
        collection: Collection | None,
    ) -> None:
        """Report a serial whose kind we had to guess.

        A feed that names its serials with the schema.org ``schema:Periodical``
        key has already lost the difference between a magazine, a journal and a
        newspaper. We read it as a magazine, so a journal sent that way is
        stored as a magazine and nothing in the feed gets the difference back.
        The only way to put that right is to ask the vendor which of the three
        they mean, so this says enough to find them.

        This is reported once for each periodical we create, rather than once
        for each issue. A weekly title would otherwise write the same line
        fifty-two times a year.

        :param data: What the feed said about the serial.
        :param identifier: The serial's identifier, if it had one.
        :param data_source: Where the metadata came from.
        :param collection: The collection being imported into, if there is one.
        """
        self.log.warning(
            "Read %r as a magazine, but the feed only said it is a periodical "
            "(the schema:Periodical key), so this may really be a journal or a "
            "newspaper. Identifier: %s. Collection: %s. Data source: %s. "
            "Ask the vendor to say which of the three they mean.",
            data.title,
            identifier.urn if identifier is not None else "none",
            (
                f"{collection.name} (id={collection.id})"
                if collection is not None
                else "none"
            ),
            data_source.name,
        )

    def _update_periodical(
        self,
        db: Session,
        edition: Edition,
        data_source: DataSource,
        collection: Collection | None,
    ) -> tuple[Periodical | None, bool]:
        """Link this edition to the serial it is an issue of.

        The periodical and its volume are created the first time they are seen
        and reused afterwards, so importing a second issue of a magazine adds
        an issue rather than another magazine.

        :param db: Database session.
        :param edition: The issue being imported.
        :param data_source: Where this metadata came from.
        :param collection: The collection being imported into, used only when
            reporting a serial whose kind we had to guess.
        :return: The periodical this edition is an issue of, or None if the
            source did not say it is one, and whether the edition's link
            changed. The caller needs the second half: the three columns are
            set here rather than copied by ``_update_basic_fields``, so without
            it an issue that gains a magazine would leave the work's combined
            presentation edition pointing at nothing.
        """
        data = self.periodical
        if data is None:
            # Most publications are books, so this is the usual answer.
            return None, False

        identifier = data.identifier.load(db)[0] if data.identifier else None
        sort_title = TitleProcessor.sort_title_for(data.sort_title or data.title)

        if identifier is None and not sort_title:
            self.log.warning(
                "Ignoring the serial an issue from %s belongs to: the feed gave "
                "it neither an identifier nor a title, so there would be "
                "nothing to recognize it by and every import would create "
                "another row.",
                data_source.name,
            )
            return None, False

        periodical, is_new = Periodical.lookup(db, identifier, data_source, sort_title)

        if is_new:
            periodical.title = data.title
            periodical.sort_title = sort_title
            periodical.serial_type = data.serial_type
            periodical.publisher = data.publisher
            periodical.language = data.language
            periodical.data_source = data_source
            if data.serial_type_guessed:
                self._report_guessed_serial_type(
                    data, identifier, data_source, collection
                )
        else:
            if (
                data.serial_type is not None
                and not data.serial_type_guessed
                and (
                    data.serial_type != SerialType.PERIODICAL
                    or periodical.serial_type is None
                )
            ):
                # A kind the feed actually named beats one we inferred from
                # the schema:Periodical key, whichever arrived first.
                #
                # PERIODICAL is the exception. A feed that sends it has named
                # a kind, but the kind it named is "some sort of serial",
                # which is what we store when we know the least. Letting it
                # win would lose a magazine or a journal we already knew
                # about -- and because the row is shared, one ISSN coming
                # from a distributor that says `magazine` and another that
                # says `periodical` would flip the stored kind back and forth
                # with every issue either of them sends. So it fills an empty
                # kind and never replaces one.
                periodical.serial_type = data.serial_type

            # A magazine is first created from whichever issue arrives first,
            # and that issue may not have carried everything. A later issue
            # fills in what is still missing, but never overwrites what is
            # already there: the row is shared, and the first source to say
            # something keeps the say. Writing only what is empty also leaves
            # the row untouched on the ordinary re-import, which is what keeps
            # a run's workers from queueing up on it.
            for field, value in (
                ("title", data.title),
                ("sort_title", sort_title),
                ("publisher", data.publisher),
                ("language", data.language),
            ):
                if value and not getattr(periodical, field):
                    setattr(periodical, field, value)

        volume = None
        if data.volume_label:
            # A volume is named once within its periodical: the unique
            # constraint on (periodical_id, label) refuses the second insert,
            # so two issues of one volume arriving at the same moment do not
            # each create a row. The second one picks up the row the first
            # made.
            #
            # `interchangeable` is insurance against that constraint not
            # holding. It costs nothing while it does: there can be no
            # duplicate, so there is never a second row to choose between.
            # If one ever did get in, the default would be to raise, and
            # raising here is worse than it sounds -- the import that fails
            # would not be the one that made the duplicate, but every later
            # issue of that volume, for good, because each looks the volume
            # up by the same pair and finds two rows. Taking either row
            # leaves the volume split across two records, which is wrong on
            # screen but comes right once they are merged.
            volume, _ = get_one_or_create(
                db,
                PeriodicalVolume,
                periodical=periodical,
                label=data.volume_label,
                on_multiple="interchangeable",
                create_method_kwargs={"position": data.volume_position},
            )

        # The position is stored as the extractor worked it out, which means a
        # volume mixing issues a feed numbered with issues we placed by their
        # date sorts wrongly: the first are small numbers and the second are
        # dates like 20261101. `PeriodicalData.issue_position_from_date` says
        # which are which, but bringing them onto one scale means seeing a
        # whole volume at once, and each issue is applied in its own task.
        # That belongs in a job that runs over a finished volume.
        link_changed = (
            edition.periodical != periodical
            or edition.periodical_volume != volume
            or edition.issue_position != data.issue_position
        )
        edition.set_periodical(periodical, volume, data.issue_position)

        return periodical, link_changed

    def _refresh_periodical_cover(
        self, db: Session, periodical: Periodical, edition: Edition
    ) -> None:
        """Show the periodical the cover of its most recent issue.

        Issues are ordered by the date they came out, then by where they sit in
        their volume, then by id so that the answer never flaps between two
        issues we cannot tell apart. An issue with no date sorts behind one
        that has a date.

        The periodical's row is shared by every issue in an import, so it is
        only written when the cover actually moves. Re-importing an old issue
        emits no update at all, which keeps workers from queueing up behind
        each other on the one row.

        :param db: Database session.
        :param periodical: The periodical to update.
        :param edition: The issue that has just been imported.
        """
        if edition.cover_id is None:
            # An issue with no cover cannot become the periodical's, so there
            # is nothing to look up.
            return

        cover_id = self._newest_issue_cover(db, periodical)
        if cover_id is None or periodical.cover_id == cover_id:
            return

        # The cover is about to move, so from here the answer has to be right.
        #
        # Each issue is imported by its own task, in its own transaction, and
        # the lock those tasks take is keyed on the issue, not the magazine.
        # So two of them can be part-way through at once, and neither can see
        # the other's issue yet. Both would work out a winner from what they
        # can see, and whichever writes second would win -- which is the
        # November issue overwriting December's cover about half the time.
        # Nothing puts it right afterwards: an unchanged issue is skipped on
        # re-import, so for a magazine that has stopped publishing the wrong
        # cover is permanent.
        #
        # Taking the magazine's row now makes any other issue of it wait, and
        # makes us wait for one already in flight. `populate_existing` is what
        # makes the wait worth anything: it refreshes the row we are holding,
        # so the second look sees what the other task committed rather than
        # the copy we loaded before it did.
        #
        # This runs only on the rare import that actually moves the cover, so
        # the usual import still takes no lock at all.
        #
        # `key_share=True` asks for FOR NO KEY UPDATE rather than FOR UPDATE,
        # and the difference is the one between working and deadlocking. The
        # issue's `periodical_id` has already been written by this point, and
        # a foreign key makes Postgres hold FOR KEY SHARE on the magazine
        # until the transaction ends. Two issues can hold that at once, since
        # it does not conflict with itself -- but it does conflict with FOR
        # UPDATE, so each task would end up waiting for the other's foreign
        # key lock and Postgres would kill one of them. The task does not
        # retry a deadlock, so that issue would simply be lost.
        #
        # FOR NO KEY UPDATE is compatible with FOR KEY SHARE and still
        # conflicts with itself, so two issues moving the cover are kept apart
        # while two issues merely being written are not. It is also the lock
        # the UPDATE below would take on its own; asking for it early changes
        # when we take it, not what we take.
        db.query(Periodical).filter(Periodical.id == periodical.id).with_for_update(
            key_share=True
        ).populate_existing().one()

        cover_id = self._newest_issue_cover(db, periodical)
        if cover_id is not None and periodical.cover_id != cover_id:
            periodical.cover_id = cover_id

    @staticmethod
    def _newest_issue_cover(db: Session, periodical: Periodical) -> int | None:
        """Find the cover of the periodical's most recent issue that has one.

        Only real issues are considered. When an issue has more than one
        source, a combined edition is built from them and carries the same
        magazine, volume and position as the issue it stands for, so it ties
        with its own sources on every part of the ordering and wins on id for
        being newer. That would be harmless if it were only a duplicate, but
        it is also written later than this runs: the combined edition is
        rebuilt after the magazine is refreshed, so when a feed replaces an
        issue's cover this query would read the old one off the combined row
        and leave it on the magazine, with nothing coming back to correct it.

        :param db: Database session.
        :param periodical: The periodical whose issues are searched.
        :return: The resource id of the winning cover, or None if no issue of
            this periodical has one.
        """
        cover_id: int | None = (
            db.query(Edition.cover_id)
            .join(DataSource, Edition.data_source_id == DataSource.id)
            .outerjoin(
                PeriodicalVolume,
                Edition.periodical_volume_id == PeriodicalVolume.id,
            )
            .filter(
                Edition.periodical_id == periodical.id,
                Edition.cover_id.isnot(None),
                DataSource.name != DataSourceConstants.PRESENTATION_EDITION,
            )
            .order_by(
                nullslast(desc(Edition.published)),
                nullslast(desc(PeriodicalVolume.position)),
                nullslast(desc(Edition.issue_position)),
                desc(Edition.id),
            )
            .limit(1)
            .scalar()
        )
        return cover_id

    def _update_edition_fields(
        self,
        db: Session,
        edition: Edition,
        replace: ReplacementPolicy,
    ) -> bool:
        """Update edition-level fields (not identifier-level data).

        This is the shared logic between apply() and apply_edition_only() that handles
        updating the edition's basic fields, contributions, circulation data, and
        presentation calculation.

        :param db: Database session for queries and persistence.
        :param edition: The Edition object to update with bibliographic data.
        :param replace: Policy controlling which fields to replace.
        :return: Boolean indicating whether any edition fields were modified.
        """
        changed = False

        # Update basic edition fields
        if self._update_basic_fields(db, edition):
            changed = True

        # Update contributions
        contributors_changed = self.update_contributions(
            db, edition, replace.contributions
        )
        if contributors_changed:
            changed = True

        # Set sort_author if missing
        if self._set_missing_sort_author(edition):
            changed = True

        # Calculate presentation
        made_changes = edition.calculate_presentation(
            policy=replace.presentation_calculation_policy
        )
        if made_changes:
            changed = True

        # Update edition timestamp
        self._update_edition_timestamp(edition)

        return changed

    def apply_edition_only(
        self,
        db: Session,
        edition: Edition,
        replace: ReplacementPolicy,
    ) -> tuple[Edition, bool]:
        """Apply bibliographic metadata to edition fields only (not identifier).

        Used when merging editions during presentation calculation. Does NOT update
        identifier-level data (subjects, links, measurements) or trigger work recalculation.

        This method is designed for use in LicensePool.set_presentation_edition() where
        multiple editions sharing the same identifier are being merged. Since the identifier
        already has the subjects, links, and measurements from previous imports, we only
        need to update edition-specific fields.

        :param db: Database session for queries and persistence.
        :param edition: The Edition object to update with bibliographic data.
        :param replace: Policy controlling which fields to replace.
        :return: Tuple of (updated_edition, changed) where the boolean indicates whether
            any edition fields were modified.
        :raises: PalaceValueError if primary identifiers don't match between data and edition.
        """
        # Validate primary identifier matches
        self._validate_primary_identifier(edition)

        # Check whether we should do any work at all
        if not replace.even_if_not_apparently_updated and not self.should_apply_to(
            edition
        ):
            return edition, False

        # Delegate to helper method for edition field updates
        changed = self._update_edition_fields(db, edition, replace)

        return edition, changed

    def apply(
        self,
        db: Session,
        edition: Edition,
        collection: Collection | None,
        replace: ReplacementPolicy | None = None,
    ) -> tuple[Edition, bool]:
        """Apply full bibliographic metadata (identifier + edition) and calculate work presentation.

        Updates both identifier-level data (subjects, links, measurements) and edition-level
        data (title, author, etc), then triggers work presentation calculation directly if needed.

        This method performs the complete bibliographic import process, including updating the
        identifier's associated metadata and calculating work presentation. For merging editions
        during presentation calculation (where the identifier is already up-to-date), use
        apply_edition_only() instead.

        :param db: Database session for queries and persistence.
        :param edition: The Edition object to update with bibliographic data.
        :param collection: Optional Collection for applying circulation data.
        :param replace: Policy controlling which fields to replace. Defaults to ReplacementPolicy().
        :return: Tuple of (updated_edition, requires_presentation_update) where the boolean indicates
            whether the edition or its work requires presentation recalculation due to changes in
            core fields (title, contributors, images, descriptions, etc.).
        :raises: PalaceValueError if primary identifiers don't match between data and edition.
        """
        # Initialize replacement policy
        if replace is None:
            replace = ReplacementPolicy()

        # Validate primary identifier matches
        self._validate_primary_identifier(edition)

        # Check whether we should do any work at all
        if not replace.even_if_not_apparently_updated and not self.should_apply_to(
            edition
        ):
            # No need to update the bibliographic data, but we might have fresh
            # circulation data that we should apply.
            if self.circulation:
                self.circulation.apply(db, collection, replace)
            return edition, False

        # Load data source and identifier
        data_source = self.load_data_source(db)
        identifier = edition.primary_identifier

        # Track whether work requires recalculation
        work_requires_full_recalculation = False
        work_requires_new_presentation_edition = False

        # Apply identifier-level updates
        self.log.info("APPLYING BIBLIOGRAPHIC DATA TO EDITION: %s", self.title)

        # Handle identifier equivalencies
        self._handle_identifier_equivalencies(db, identifier, data_source)

        # Update subjects and classifications
        if self._update_subjects(db, identifier, data_source, replace.subjects):
            work_requires_full_recalculation = True

        # Update links
        link_objects, links_need_presentation, links_need_full_recalc = (
            self._update_links(db, identifier, data_source, replace.links)
        )
        if links_need_full_recalc:
            work_requires_full_recalculation = True
        if links_need_presentation:
            work_requires_new_presentation_edition = True

        # Update measurements
        if self._update_measurements(identifier, data_source):
            work_requires_full_recalculation = True

        # Process thumbnails
        self._process_thumbnails(db, data_source, link_objects)

        # Link this edition to the serial it is an issue of. This happens
        # before the edition's presentation is calculated, because the link is
        # part of how an issue is grouped with the other issues of its
        # magazine.
        periodical, periodical_changed = self._update_periodical(
            db, edition, data_source, collection
        )
        if periodical_changed:
            # The work's presentation edition is a separate row that copies
            # these three columns from its source editions. Without this, an
            # issue that gains a magazine would never trigger that copy, and
            # `Work.periodical` would keep coming back None.
            work_requires_new_presentation_edition = True

        # Apply edition-level updates by delegating to helper method
        edition_changed = self._update_edition_fields(db, edition, replace)
        if edition_changed:
            work_requires_new_presentation_edition = True

        # The edition's own cover is chosen inside the call above, so the
        # periodical's cover can only be brought up to date afterwards.
        if periodical is not None:
            self._refresh_periodical_cover(db, periodical, edition)

        # Apply circulation data
        if self.circulation:
            self.circulation.apply(db, collection, replace)

        # Calculate work presentation directly if needed
        if work_requires_full_recalculation or work_requires_new_presentation_edition:
            pool = get_one(
                db,
                LicensePool,
                identifier=identifier,
                on_multiple="interchangeable",
            )
            if pool and pool.work:
                policy = (
                    PresentationCalculationPolicy.recalculate_everything()
                    if work_requires_full_recalculation
                    else PresentationCalculationPolicy.recalculate_presentation_edition()
                )
                pool.work.calculate_presentation(policy=policy)

        return (
            edition,
            work_requires_full_recalculation or work_requires_new_presentation_edition,
        )

    def make_thumbnail(
        self, _db: Session, data_source: DataSource, link: LinkData, link_obj: Hyperlink
    ) -> Hyperlink | None:
        """Make sure a Hyperlink representing an image is connected
        to its thumbnail.
        """
        thumbnail = link.thumbnail
        if not thumbnail:
            return None

        if thumbnail.href == link.href:
            # The image serves as its own thumbnail. This is a
            # hacky way to represent this in the database.
            if link_obj.resource.representation:
                link_obj.resource.representation.image_height = (
                    Edition.MAX_THUMBNAIL_HEIGHT
                )
            return link_obj

        # The thumbnail and image are different. Make sure there's a
        # separate link to the thumbnail.
        thumbnail_obj, _ = link_obj.identifier.add_link(
            rel=thumbnail.rel,
            href=thumbnail.href,
            data_source=data_source,
            media_type=thumbnail.media_type,
            content=thumbnail.content,
            db=_db,
        )
        # And make sure the thumbnail knows it's a thumbnail of the main
        # image.
        if thumbnail_obj.resource.representation:
            thumbnail_obj.resource.representation.thumbnail_of = (
                link_obj.resource.representation
            )
        return thumbnail_obj

    def update_contributions(
        self, _db: Session, edition: Edition, replace: bool = True
    ) -> bool:
        contributors_changed = False
        old_contributors = []
        new_contributors = []

        if self.contributors:
            for contribution in edition.contributions:
                old_contributors.append(contribution.contributor.id)

        for contributor_data in self.contributors:
            try:
                contributor_sort_name = contributor_data.find_sort_name(_db)
            except ValueError as e:
                self.log.warning(
                    f"ValueError for {contributor_data}: message='{e}': skipping..."
                )
                continue

            if contributor_sort_name or contributor_data.lc or contributor_data.viaf:
                contributor = edition.add_contributor(
                    name=contributor_sort_name,
                    roles=contributor_data.roles,
                    lc=contributor_data.lc,
                    viaf=contributor_data.viaf,
                )
                new_contributors.append(contributor.id)
                if (
                    contributor_data.display_name
                    and contributor_data.display_name != contributor.display_name
                ):
                    contributor.display_name = contributor_data.display_name
                if (
                    contributor_data.biography
                    and contributor_data.biography != contributor.biography
                ):
                    contributor.biography = contributor_data.biography
                if (
                    contributor_data.aliases
                    and list(contributor_data.aliases) != contributor.aliases
                ):
                    contributor.aliases = contributor_data.aliases
                if contributor_data.lc and contributor_data.lc != contributor.lc:
                    contributor.lc = contributor_data.lc
                if contributor_data.viaf and contributor_data.viaf != contributor.viaf:
                    contributor.viaf = contributor_data.viaf
                if (
                    contributor_data.wikipedia_name
                    and contributor_data.wikipedia_name != contributor.wikipedia_name
                ):
                    contributor.wikipedia_name = contributor_data.wikipedia_name
            else:
                self.log.info(
                    "Not registering %s because no sort name, LC, or VIAF",
                    contributor_data.display_name,
                )

        old_contributors_set = set(old_contributors)
        new_contributors_set = set(new_contributors)
        contributors_changed = old_contributors_set != new_contributors_set
        if contributors_changed and replace:
            deleted_contributors = list(old_contributors_set - new_contributors_set)
            contributions_to_be_deleted = [
                c
                for c in edition.contributions
                if c.contributor.id in deleted_contributors
            ]
            for c in contributions_to_be_deleted:
                _db.delete(c)
                edition.contributions.remove(c)

        return contributors_changed

    def needs_apply(self, session: Session) -> bool:
        """Return ``True`` if this data should be applied to the corresponding Edition.

        Looks up the existing :class:`~palace.manager.sqlalchemy.model.edition.Edition`
        for this object's primary identifier and delegates to
        :meth:`~palace.manager.data_layer.base.mutable.BaseMutableData.should_apply_to`.

        :param session: Active database session used to look up the edition.
        :return: ``True`` if the data needs to be applied, ``False`` if it can be skipped.
        """
        edition, _ = self.edition(session, autocreate=False)
        return self.should_apply_to(edition)
