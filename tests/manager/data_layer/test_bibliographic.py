import datetime
import logging
from copy import deepcopy
from functools import partial
from unittest.mock import MagicMock, patch

import pytest
from freezegun import freeze_time
from sqlalchemy import text

from palace.opds import opds2
from palace.opds.opds2 import PublicationFeedNoValidation
from palace.util.datetime_helpers import utc_now
from palace.util.exceptions import PalaceValueError

from palace.manager.core.classifier import NO_NUMBER, NO_VALUE
from palace.manager.data_layer.bibliographic import (
    _BASIC_EDITION_FIELDS,
    _PERIODICAL_FIELDS,
    BibliographicData,
)
from palace.manager.data_layer.circulation import CirculationData
from palace.manager.data_layer.contributor import ContributorData
from palace.manager.data_layer.format import FormatData
from palace.manager.data_layer.identifier import IdentifierData
from palace.manager.data_layer.link import LinkData
from palace.manager.data_layer.measurement import MeasurementData
from palace.manager.data_layer.periodical import PeriodicalData
from palace.manager.data_layer.policy.replacement import ReplacementPolicy
from palace.manager.data_layer.subject import SubjectData
from palace.manager.integration.license.opds.odl.extractor import (
    OPDS2WithODLExtractor,
)
from palace.manager.sqlalchemy.constants import DataSourceConstants, MediaTypes
from palace.manager.sqlalchemy.model.classification import Subject
from palace.manager.sqlalchemy.model.contributor import Contributor
from palace.manager.sqlalchemy.model.datasource import DataSource
from palace.manager.sqlalchemy.model.edition import Edition
from palace.manager.sqlalchemy.model.identifier import Identifier
from palace.manager.sqlalchemy.model.licensing import (
    DeliveryMechanism,
    RightsStatus,
)
from palace.manager.sqlalchemy.model.measurement import Measurement
from palace.manager.sqlalchemy.model.periodical import (
    Periodical,
    PeriodicalVolume,
    SerialType,
)
from palace.manager.sqlalchemy.model.resource import (
    Hyperlink,
    Representation,
    Resource,
)
from palace.manager.sqlalchemy.model.work import Work
from palace.manager.util.json import json_hash
from tests.fixtures.database import DatabaseTransactionFixture
from tests.fixtures.files import PeriodicalFilesFixture
from tests.mocks.mock import LogCaptureHandler

# A feed brings its own data source along, and it is not one of the named
# sources: those pin the kind of identifier their licence pools are keyed to,
# and a feed identifies its publications however it likes.
_FEED_SOURCE = "Example Feed"
_OTHER_FEED_SOURCE = "Another Example Feed"


def _issue_from_feed(
    files: PeriodicalFilesFixture,
    filename: str,
    data_source_name: str = _FEED_SOURCE,
) -> BibliographicData:
    """Read the first publication of a periodical feed file.

    Goes through the real extractor, so these tests see the same
    ``PeriodicalData`` an import would produce rather than one built by hand.

    :param files: The periodical feed files.
    :param filename: Which feed file to read.
    :param data_source_name: Which source to pretend the feed came from.
    :return: The first publication in the feed.
    """
    feed = PublicationFeedNoValidation.model_validate_json(files.sample_data(filename))
    publication = opds2.Publication.model_validate(feed.publications[0])
    extractor: OPDS2WithODLExtractor = OPDS2WithODLExtractor(
        parse_publication=MagicMock(),
        base_url="http://example.org",
        data_source=data_source_name,
    )
    return extractor.publication_bibliographic(
        identifier=IdentifierData.parse_urn(publication.metadata.identifier),
        publication=publication,
    )


class TestBibliographicData:
    def test_classifications_from_another_source_not_updated(
        self, db: DatabaseTransactionFixture
    ):
        # Set up an edition whose primary identifier has two
        # classifications.
        source1 = DataSource.lookup(db.session, DataSource.BOUNDLESS)
        source2 = DataSource.lookup(db.session, DataSource.METADATA_WRANGLER)
        edition = db.edition()
        identifier = edition.primary_identifier
        c1 = identifier.classify(source1, Subject.TAG, "i will persist")
        c2 = identifier.classify(source2, Subject.TAG, "i will perish")

        # Now we get some new bibliographic data from source #2.
        subjects = [SubjectData(type=Subject.TAG, identifier="i will conquer")]
        bibliographic = BibliographicData(
            subjects=subjects, data_source_name=source2.name
        )
        replace = ReplacementPolicy(subjects=True)
        bibliographic.apply(db.session, edition, None, replace=replace)

        # The old classification from source #2 has been destroyed.
        # The old classification from source #1 is still there.
        assert ["i will conquer", "i will persist"] == sorted(
            x.subject.identifier for x in identifier.classifications
        )

    def test_classifications_with_missing_subject_name_and_ident(
        self, db: DatabaseTransactionFixture
    ):
        # A subject with no name or identifier should result in an
        # error message and no new classification.
        subjects = [SubjectData(type=Subject.TAG, name=None, identifier=None)]

        source1 = DataSource.lookup(db.session, DataSource.BOUNDLESS)
        edition = db.edition()
        identifier = edition.primary_identifier
        bibliographic = BibliographicData(
            subjects=subjects, data_source_name=source1.name
        )
        replace = ReplacementPolicy(subjects=True)
        with LogCaptureHandler(logging.root) as logs:
            bibliographic.apply(db.session, edition, None, replace=replace)
            assert len(logs.error) == 1
            assert str(logs.error[0]).startswith("Error classifying subject:")
            assert str(logs.error[0]).endswith(
                "Cannot look up Subject when neither identifier nor name is provided."
            )
        assert len(identifier.classifications) == 0

    def test_links(self, db: DatabaseTransactionFixture):
        edition = db.edition()
        l1 = LinkData(rel=Hyperlink.IMAGE, href="http://example.com/")
        l2 = LinkData(rel=Hyperlink.DESCRIPTION, content="foo")
        bibliographic = BibliographicData(
            links=[l1, l2], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)
        [image, description] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )
        assert Hyperlink.IMAGE == image.rel
        assert "http://example.com/" == image.resource.url

        assert Hyperlink.DESCRIPTION == description.rel
        assert b"foo" == description.resource.representation.content

    def test_image_with_original_and_rights(self, db: DatabaseTransactionFixture):
        edition = db.edition()
        data_source = DataSource.lookup(db.session, DataSource.LIBRARY_STAFF)
        original = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/",
            media_type=Representation.PNG_MEDIA_TYPE,
            rights_uri=RightsStatus.PUBLIC_DOMAIN_USA,
            rights_explanation="This image is from 1922",
        )
        image_data = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x01\x03\x00\x00\x00%\xdbV\xca\x00\x00\x00\x06PLTE\xffM\x00\x01\x01\x01\x8e\x1e\xe5\x1b\x00\x00\x00\x01tRNS\xcc\xd24V\xfd\x00\x00\x00\nIDATx\x9cc`\x00\x00\x00\x02\x00\x01H\xaf\xa4q\x00\x00\x00\x00IEND\xaeB`\x82"
        derivative = LinkData(
            rel=Hyperlink.IMAGE,
            href="generic uri",
            content=image_data,
            media_type=Representation.PNG_MEDIA_TYPE,
            rights_uri=RightsStatus.PUBLIC_DOMAIN_USA,
            rights_explanation="This image is from 1922",
            original=original,
            transformation_settings=dict(position="top"),
        )

        bibliographic = BibliographicData(
            links=[derivative], data_source_name=data_source.name
        )
        bibliographic.apply(db.session, edition, None)
        [image] = edition.primary_identifier.links
        assert Hyperlink.IMAGE == image.rel
        assert "generic uri" == image.resource.url
        assert image_data == image.resource.representation.content
        assert RightsStatus.PUBLIC_DOMAIN_USA == image.resource.rights_status.uri
        assert "This image is from 1922" == image.resource.rights_explanation

        assert [] == image.resource.transformations
        transformation = image.resource.derived_through
        assert image.resource == transformation.derivative

        assert "http://example.com/" == transformation.original.url
        assert (
            RightsStatus.PUBLIC_DOMAIN_USA == transformation.original.rights_status.uri
        )
        assert "This image is from 1922" == transformation.original.rights_explanation
        assert "top" == transformation.settings.get("position")

    def test_image_and_thumbnail(self, db: DatabaseTransactionFixture):
        edition = db.edition()
        l2 = LinkData(
            rel=Hyperlink.THUMBNAIL_IMAGE,
            href="http://thumbnail.com/",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )
        l1 = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/",
            thumbnail=l2,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        # Even though we're only passing in the primary image link...
        bibliographic = BibliographicData(
            links=[l1], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)

        # ...a Hyperlink is also created for the thumbnail.
        [image, thumbnail] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )
        assert Hyperlink.IMAGE == image.rel
        assert [
            thumbnail.resource.representation
        ] == image.resource.representation.thumbnails

    def test_thumbnail_isnt_a_thumbnail(self, db: DatabaseTransactionFixture):
        edition = db.edition()
        not_a_thumbnail = LinkData(
            rel=Hyperlink.DESCRIPTION,
            content="A great book",
            media_type=Representation.TEXT_PLAIN,
        )
        image = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/",
            thumbnail=not_a_thumbnail,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        bibliographic = BibliographicData(
            links=[image], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)

        # Only one Hyperlink was created for the image, because
        # the alleged 'thumbnail' wasn't actually a thumbnail.
        [image_obj] = edition.primary_identifier.links
        assert Hyperlink.IMAGE == image_obj.rel
        assert [] == image_obj.resource.representation.thumbnails

        # If we pass in the 'thumbnail' separately, a Hyperlink is
        # created for it, but it's still not a thumbnail of anything.
        bibliographic = BibliographicData(
            links=[image, not_a_thumbnail], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)
        [hyperlink_image, description] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )
        assert Hyperlink.DESCRIPTION == description.rel
        assert b"A great book" == description.resource.representation.content
        assert [] == hyperlink_image.resource.representation.thumbnails
        assert None == description.resource.representation.thumbnail_of

    def test_image_and_thumbnail_are_the_same(self, db: DatabaseTransactionFixture):
        edition = db.edition()
        url = "http://tinyimage.com/image.jpg"
        l2 = LinkData(
            rel=Hyperlink.THUMBNAIL_IMAGE,
            href=url,
        )
        l1 = LinkData(
            rel=Hyperlink.IMAGE,
            href=url,
            thumbnail=l2,
        )
        bibliographic = BibliographicData(
            links=[l1, l2], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)
        [image, thumbnail] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )

        # The image and its thumbnail point to the same resource.
        assert image.resource == thumbnail.resource

        assert Hyperlink.IMAGE == image.rel
        assert Hyperlink.THUMBNAIL_IMAGE == thumbnail.rel

        # The thumbnail is marked as a thumbnail of the main image.
        assert [
            thumbnail.resource.representation
        ] == image.resource.representation.thumbnails
        assert url == edition.cover_full_url
        assert url == edition.cover_thumbnail_url

    def test_image_becomes_representation_but_thumbnail_does_not(
        self, db: DatabaseTransactionFixture
    ):
        edition = db.edition()

        # The thumbnail link has no media type, and none can be
        # derived from the URL.
        l2 = LinkData(
            rel=Hyperlink.THUMBNAIL_IMAGE,
            href="http://tinyimage.com/",
        )

        # The full-sized image link does not have this problem.
        l1 = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://largeimage.com/",
            thumbnail=l2,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )
        bibliographic = BibliographicData(
            links=[l1], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)

        # Both LinkData objects have been imported as Hyperlinks.
        [image, thumbnail] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )

        # However, since no Representation was created for the thumbnail,
        # the relationship between the main image and the thumbnail could
        # not be imported.
        assert None == thumbnail.resource.representation
        assert [] == image.resource.representation.thumbnails

        # The edition ends up with a full-sized image. Since no thumbnail
        # representation exists, the fallback behavior uses the full-size
        # image as the thumbnail.
        assert "http://largeimage.com/" == edition.cover_full_url
        assert "http://largeimage.com/" == edition.cover_thumbnail_url

    def test_process_thumbnails_skips_missing_links(
        self, db: DatabaseTransactionFixture
    ):
        """Test that _process_thumbnails gracefully handles links not in link_objects.

        This tests the defensive code path where a link in self.links might not
        be present in the link_objects dictionary passed to _process_thumbnails.
        This could happen in edge cases or future code changes.
        """
        edition = db.edition()
        data_source = edition.data_source

        # Create some links
        image_link = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/image.jpg",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        description_link = LinkData(
            rel=Hyperlink.DESCRIPTION,
            content="A description",
            media_type=Representation.TEXT_PLAIN,
        )

        # Create BibliographicData with both links
        bibliographic = BibliographicData(
            links=[image_link, description_link], data_source_name=data_source.name
        )

        # Apply to create the Hyperlink objects
        bibliographic.apply(db.session, edition, None)

        # Get the created hyperlink for image
        image_hyperlink = next(
            (l for l in edition.primary_identifier.links if l.rel == Hyperlink.IMAGE),
            None,
        )
        assert image_hyperlink is not None

        # Create a partial link_objects dict that only includes the image link
        # This simulates a scenario where description_link is in self.links
        # but not in link_objects
        partial_link_objects = {image_link: image_hyperlink}

        # Directly call _process_thumbnails with the partial dict
        # This should not raise a KeyError when it encounters description_link
        # which is in self.links but not in partial_link_objects
        bibliographic._process_thumbnails(db.session, data_source, partial_link_objects)

        # The method should complete without error, having skipped description_link

    def test_links_are_are_inserted_and_deleted_when_in_replace_mode_when_change_occurs(
        self, db: DatabaseTransactionFixture
    ):
        edition = db.edition()
        l1 = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        link_to_be_deleted, ignore = edition.primary_identifier.add_link(
            rel=Hyperlink.IMAGE,
            href="http://example.com/to_be_deleted",
            data_source=edition.data_source,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        assert len(edition.primary_identifier.links) == 1

        bibliographic = BibliographicData(
            links=[l1],
            data_source_name=edition.data_source.name,
        )
        replace = ReplacementPolicy(links=True)
        bibliographic.apply(db.session, edition, None, replace=replace)

        # we expect a change because the image link has changed.
        assert len(edition.primary_identifier.links) == 1
        assert edition.primary_identifier.links != [link_to_be_deleted]

    def test_that_links_are_not_deleted_and_reinserted_when_no_change(
        self, db: DatabaseTransactionFixture
    ):
        edition = db.edition()
        l1 = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/existing_link",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        existing_link, ignore = edition.primary_identifier.add_link(
            rel=Hyperlink.IMAGE,
            href="http://example.com/existing_link",
            data_source=edition.data_source,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        assert len(edition.primary_identifier.links) == 1

        bibliographic = BibliographicData(
            links=[l1],
            data_source_name=edition.data_source.name,
        )
        replace = ReplacementPolicy(links=True)
        bibliographic.apply(db.session, edition, None, replace=replace)

        # we expect a change because we're in replace mode and the existing link disappeared and a new one was added.
        assert len(edition.primary_identifier.links) == 1
        assert existing_link.id == edition.primary_identifier.links[0].id

    def test_that_new_links_are_inserted_and_existing_links_not_deleted_and_reinserted_when_replacement_policy_is_false(
        self, db: DatabaseTransactionFixture
    ):
        edition = db.edition()
        l1 = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/new_link",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        existing_link, ignore = edition.primary_identifier.add_link(
            rel=Hyperlink.IMAGE,
            href="http://example.com/existing_link",
            data_source=edition.data_source,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        assert len(edition.primary_identifier.links) == 1

        bibliographic = BibliographicData(
            links=[l1],
            data_source_name=edition.data_source.name,
        )
        replace = ReplacementPolicy(links=False)
        bibliographic.apply(db.session, edition, None, replace=replace)

        # We expect the new link to be added and the existing link preserved.
        assert len(edition.primary_identifier.links) == 2
        assert existing_link in edition.primary_identifier.links

    def test_measurements(self, db: DatabaseTransactionFixture):
        edition = db.edition()
        measurement = MeasurementData(
            quantity_measured=Measurement.POPULARITY, value=100
        )
        bibliographic = BibliographicData(
            measurements=[measurement], data_source_name=edition.data_source.name
        )
        bibliographic.apply(db.session, edition, None)
        [m] = edition.primary_identifier.measurements
        assert Measurement.POPULARITY == m.quantity_measured
        assert 100 == m.value

    def test_defaults(self) -> None:
        # Verify that a BibliographicData object doesn't make any assumptions
        # about an item's medium.
        bibliographic = BibliographicData(data_source_name=DataSource.OCLC)
        assert None == bibliographic.medium

        # Nothing is assumed about a periodical either. The unresolved
        # periodical and the resolved fields alongside it all start empty, and
        # so do the series fields, which are unaffected by them.
        assert bibliographic.periodical is None
        assert bibliographic.periodical_id is None
        assert bibliographic.periodical_volume_id is None
        assert bibliographic.issue_position is None
        assert bibliographic.series is None
        assert bibliographic.series_position is None

    def test_periodical(self) -> None:
        # A PeriodicalData is carried through unchanged.
        periodical = PeriodicalData(
            serial_type=SerialType.MAGAZINE, title="Harper's Magazine"
        )
        bibliographic = BibliographicData(
            data_source_name=DataSource.OCLC, periodical=periodical
        )
        assert bibliographic.periodical == periodical

        # It is part of the bibliographic data, so a change to it is a change
        # worth re-importing.
        without = BibliographicData(data_source_name=DataSource.OCLC)
        assert without.calculate_hash() != bibliographic.calculate_hash()

    def test_unset_periodical_fields_are_left_out_of_the_hash(self) -> None:
        # A title that is not an issue of anything hashes as though the
        # periodical fields were not there at all, so adding them does not
        # invalidate every fingerprint already stored.
        bibliographic = BibliographicData(
            data_source_name=DataSource.OCLC, title="A book"
        )
        assert _PERIODICAL_FIELDS <= bibliographic.fields_excluded_from_hash()

        without_the_fields = json_hash(
            bibliographic.model_dump(
                mode="json",
                exclude={"created_at", "updated_at", "circulation"}
                | _PERIODICAL_FIELDS,
            )
        )
        assert bibliographic.calculate_hash() == without_the_fields

    def test_set_periodical_fields_are_kept_in_the_hash(self) -> None:
        # An issue does carry them, so a change to one is still a change worth
        # re-importing. Each field is judged on its own.
        bibliographic = BibliographicData(
            data_source_name=DataSource.OCLC,
            title="An issue",
            periodical=PeriodicalData(title="Harper's Magazine"),
            issue_position=3,
        )
        excluded = bibliographic.fields_excluded_from_hash()
        assert "periodical" not in excluded
        assert "issue_position" not in excluded
        # The two that are still unset stay out.
        assert "periodical_id" in excluded
        assert "periodical_volume_id" in excluded

        third_issue = bibliographic.calculate_hash()
        bibliographic.issue_position = 4
        fourth_issue = bibliographic.calculate_hash()

        # Clearing a field puts it back out of the hash, and losing the value
        # is itself a change, so that is still detected too.
        bibliographic.issue_position = None
        assert "issue_position" in bibliographic.fields_excluded_from_hash()
        no_issue = bibliographic.calculate_hash()

        assert len({third_issue, fourth_issue, no_issue}) == 3

    def test_issue_position_accepts_a_decimal(self) -> None:
        # An importer resolves a PeriodicalData by assigning to the fields the
        # edition is updated from, so a decimal issue position has to survive
        # that assignment rather than fail validation.
        bibliographic = BibliographicData(data_source_name=DataSource.OCLC)
        bibliographic.issue_position = 14.1
        assert bibliographic.issue_position == 14.1

        assert (
            BibliographicData(
                data_source_name=DataSource.OCLC, issue_position=14.1
            ).issue_position
            == 14.1
        )

    def test_from_edition(self, db: DatabaseTransactionFixture):
        session = db.session

        # Makes sure BibliographicData.from_edition copies all the fields over.

        edition, pool = db.edition(with_license_pool=True)
        edition.series = "Harry Otter and the Mollusk of Infamy"
        edition.series_position = 14
        edition.primary_identifier.add_link(
            Hyperlink.IMAGE, "image", edition.data_source
        )
        edition.duration = 100.1
        bibliographic = BibliographicData.from_edition(edition)

        # make sure the bibliographic and the originating edition match
        for field in _BASIC_EDITION_FIELDS:
            assert getattr(edition, field) == getattr(bibliographic, field)

        e_contribution = edition.contributions[0]
        m_contributor_data = bibliographic.contributors[0]
        assert e_contribution.contributor.sort_name == m_contributor_data.sort_name
        assert e_contribution.role == m_contributor_data.roles[0]

        assert edition.data_source == bibliographic.load_data_source(session)
        assert (
            edition.primary_identifier.identifier
            == bibliographic.primary_identifier_data.identifier
        )

        e_link = edition.primary_identifier.links[0]
        m_link = bibliographic.links[0]
        assert e_link.rel == m_link.rel
        assert e_link.resource.url == m_link.href
        assert edition.updated_at == bibliographic.updated_at

        # The series position can also be 0.
        edition.series_position = 0
        bibliographic = BibliographicData.from_edition(edition)
        assert edition.series_position == bibliographic.series_position

    def test_update_takes_the_periodical_link_whole(self) -> None:
        # The three periodical fields describe one membership, so a source
        # that names a magazine brings its own volume with it. Choosing them
        # one at a time would leave one magazine paired with another's volume.
        first = BibliographicData(
            data_source_name=DataSource.OCLC,
            periodical_id=1,
            periodical_volume_id=10,
            issue_position=3,
        )
        second = BibliographicData(
            data_source_name=DataSource.OCLC,
            periodical_id=2,
        )

        first.update(second)

        assert first.periodical_id == 2
        # Magazine 1's volume did not survive onto magazine 2.
        assert first.periodical_volume_id is None
        assert first.issue_position is None

    def test_update_ignores_a_periodical_link_with_no_periodical(self) -> None:
        # A source that does not name a magazine contributes none of the
        # three, even when it set one of the others on its own.
        first = BibliographicData(
            data_source_name=DataSource.OCLC,
            periodical_id=1,
            periodical_volume_id=10,
            issue_position=3,
        )
        second = BibliographicData(
            data_source_name=DataSource.OCLC,
            issue_position=99,
        )

        first.update(second)

        assert first.periodical_id == 1
        assert first.periodical_volume_id == 10
        assert first.issue_position == 3

    def test_apply_takes_the_periodical_link_whole(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # The same rule on the way out to an Edition.
        periodical = Periodical(title="The Palace Review")
        other = Periodical(title="The Palace Quarterly")
        volume = PeriodicalVolume(periodical=periodical, label="Volume 1")
        db.session.add_all([periodical, other, volume])
        db.session.flush()

        edition = db.edition()
        edition.set_periodical(periodical, volume, issue_position=3)
        db.session.flush()

        bibliographic = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            periodical_id=other.id,
        )
        bibliographic.apply(db.session, edition, collection=None)

        assert edition.periodical_id == other.id
        # The first magazine's volume did not come along.
        assert edition.periodical_volume_id is None
        assert edition.issue_position is None

    def test_apply_leaves_a_periodical_link_alone_when_no_periodical_is_named(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # An ordinary import describes part of a title. Saying nothing about
        # magazines is not the same as saying this is not an issue of one, so
        # the existing link stays.
        periodical = Periodical(title="The Palace Review")
        volume = PeriodicalVolume(periodical=periodical, label="Volume 1")
        db.session.add_all([periodical, volume])
        db.session.flush()

        edition = db.edition()
        edition.set_periodical(periodical, volume, issue_position=3)
        db.session.flush()

        bibliographic = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            title="A new title from a feed that knows nothing of magazines",
        )
        bibliographic.apply(db.session, edition, collection=None)

        assert edition.periodical_id == periodical.id
        assert edition.periodical_volume_id == volume.id
        assert edition.issue_position == 3

    def test_apply_clears_a_periodical_link_for_a_combined_presentation_edition(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # The combined presentation edition has already merged every source,
        # so naming no magazine there means no source names one. The link is
        # cleared rather than left standing.
        periodical = Periodical(title="The Palace Review")
        volume = PeriodicalVolume(periodical=periodical, label="Volume 1")
        db.session.add_all([periodical, volume])
        db.session.flush()

        edition = db.edition(
            data_source_name=DataSourceConstants.PRESENTATION_EDITION,
        )
        edition.set_periodical(periodical, volume, issue_position=3)
        db.session.flush()

        bibliographic = BibliographicData(
            data_source_name=DataSourceConstants.PRESENTATION_EDITION,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
        )
        bibliographic.apply(db.session, edition, collection=None)

        assert edition.periodical_id is None
        assert edition.periodical_volume_id is None
        assert edition.issue_position is None

    def test_update(self, db: DatabaseTransactionFixture):
        # Tests that BibliographicData.update correctly prefers new fields to old, unless
        # new fields aren't defined.

        edition_old, pool = db.edition(with_license_pool=True)
        edition_old.publisher = "test_old_publisher"
        edition_old.subtitle = "old_subtitile"
        edition_old.series = "old_series"
        edition_old.series_position = 5
        edition_old.duration = 10
        bibliographic_old = BibliographicData.from_edition(edition_old)

        edition_new, pool = db.edition(with_license_pool=True)
        # set more fields on the edition
        edition_new.publisher = None
        edition_new.subtitle = "new_updated_subtitile"
        edition_new.series = "new_series"
        edition_new.series_position = 0
        edition_new.duration = 11
        bibliographic_new = BibliographicData.from_edition(edition_new)

        bibliographic_old.update(bibliographic_new)

        assert bibliographic_old.publisher == "test_old_publisher"
        assert bibliographic_old.subtitle == bibliographic_new.subtitle
        assert bibliographic_old.series == edition_new.series
        assert bibliographic_old.series_position == edition_new.series_position
        assert bibliographic_old.duration == bibliographic_new.duration

    def test_apply(self, db: DatabaseTransactionFixture):
        edition_old, pool = db.edition(with_license_pool=True)

        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            title="The Harry Otter and the Seaweed of Ages",
            sort_title="Harry Otter and the Seaweed of Ages, The",
            subtitle="Kelp At It",
            series="The Harry Otter Sagas",
            series_position=4,
            language="eng",
            medium="Audio",
            publisher="Scholastic Inc",
            imprint="Follywood",
            published=datetime.date(1987, 5, 4),
            issued=datetime.date(1989, 4, 5),
            duration=10,
        )

        edition_new, changed = bibliographic.apply(
            db.session, edition_old, pool.collection
        )

        assert changed == True
        assert edition_new.title == "The Harry Otter and the Seaweed of Ages"
        assert edition_new.sort_title == "Harry Otter and the Seaweed of Ages, The"
        assert edition_new.subtitle == "Kelp At It"
        assert edition_new.series == "The Harry Otter Sagas"
        assert edition_new.series_position == 4
        assert edition_new.language == "eng"
        assert edition_new.medium == "Audio"
        assert edition_new.publisher == "Scholastic Inc"
        assert edition_new.imprint == "Follywood"
        assert edition_new.published == datetime.date(1987, 5, 4)
        assert edition_new.issued == datetime.date(1989, 4, 5)
        assert edition_new.duration == 10

        edition_new, changed = bibliographic.apply(
            db.session, edition_new, pool.collection
        )
        assert changed == False

        # The series position can also be 0.
        bibliographic.series_position = 0
        edition_new, changed = bibliographic.apply(
            db.session, edition_new, pool.collection
        )
        assert changed == True
        assert edition_new.series_position == 0

        # BibliographicData.apply() does not create a Work if no Work exists.
        assert 0 == db.session.query(Work).count()

    def test_apply_causes_presentation_recalculation(
        self,
        db: DatabaseTransactionFixture,
    ):
        """Test that apply() calculates work presentation directly with the correct policy."""
        # We have a work.
        work = db.work(title="The Wrong Title", with_license_pool=True)

        # We learn some more information about the work's identifier.
        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            primary_identifier_data=IdentifierData.from_identifier(
                work.presentation_edition.primary_identifier
            ),
            title="The Harry Otter and the Seaweed of Ages",
        )
        edition, ignore = bibliographic.edition(db.session)

        # After the refactoring, apply() calls work.calculate_presentation() directly
        with patch.object(Work, "calculate_presentation") as calculate:
            bibliographic.apply(db.session, edition, None)
            assert calculate.call_count == 1
            policy = calculate.call_args[1]["policy"]
            # Should use recalculate_presentation_edition policy for edition-only changes
            assert policy.classify is False
            assert policy.choose_summary is False

            # We then learn about a subject under which the work is classified.
            bibliographic.title = None
            bibliographic.subjects = [
                SubjectData(type=Subject.TAG, identifier="subject")
            ]

            bibliographic.apply(db.session, edition, None)
            # The work has now had its presentation recalculated directly.
            assert calculate.call_count == 2
            policy = calculate.call_args[1]["policy"]
            # Should use recalculate_everything policy for subject changes
            assert policy.classify is True
            assert policy.choose_summary is True

            # We then find a new description for the work.
            bibliographic.subjects = []
            bibliographic.links = [
                LinkData(rel=Hyperlink.DESCRIPTION, content="a description")
            ]

            bibliographic.apply(db.session, edition, None)
            # Full recalculation again for description changes.
            assert calculate.call_count == 3
            policy = calculate.call_args[1]["policy"]
            assert policy.classify is True
            assert policy.choose_summary is True

            # We then find a new cover image for the work.
            bibliographic.subjects = []
            bibliographic.links = [LinkData(rel=Hyperlink.IMAGE, href="http://image/")]

            bibliographic.apply(db.session, edition, None)
            # Presentation edition recalculation for image changes.
            assert calculate.call_count == 4
            policy = calculate.call_args[1]["policy"]
            assert policy.classify is False
            assert policy.choose_summary is False

    def test_apply_identifier_equivalency(self, db: DatabaseTransactionFixture):
        # Set up an Edition.
        edition, pool = db.edition(with_license_pool=True)

        # Create two IdentifierData objects -- one corresponding to the
        # Edition's existing Identifier, and one new one.
        primary = edition.primary_identifier
        primary_as_data = IdentifierData(
            type=primary.type, identifier=primary.identifier
        )
        other_data = IdentifierData(type="abc", identifier="def")

        # Create a BibliographicData object that mentions the primary
        # identifier in `primary_identifier`, but doesn't
        # mention it in `identifiers`.
        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            primary_identifier_data=primary_as_data,
            identifiers=[other_data],
        )

        # BibliographicData.identifiers has two elements -- the primary and the
        # other one.
        assert 2 == len(bibliographic.identifiers)
        assert primary_as_data in bibliographic.identifiers

        # Test case where the primary identifier is mentioned both as
        # primary_identifier and in identifiers
        bibliographic2 = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            primary_identifier_data=primary_as_data,
            identifiers=[primary_as_data, other_data],
        )
        assert 2 == len(bibliographic2.identifiers)
        assert primary_as_data in bibliographic2.identifiers
        assert other_data in bibliographic2.identifiers

        # Write this state of affairs to the database.
        bibliographic2.apply(db.session, edition, pool.collection)

        # The new identifier has been marked as equivalent to the
        # Editions' primary identifier, but the primary identifier
        # itself is untouched, even though it showed up twice in the
        # list of identifiers.
        assert 1 == len(primary.equivalencies)
        [equivalency] = primary.equivalencies
        assert equivalency.output.type == "abc"
        assert equivalency.output.identifier == "def"

    def test_apply_no_value(self, db: DatabaseTransactionFixture):
        edition_old, pool = db.edition(with_license_pool=True)

        bibliographic = BibliographicData(
            data_source_name=DataSource.PRESENTATION_EDITION,
            subtitle=NO_VALUE,
            series=NO_VALUE,
            series_position=NO_NUMBER,
        )

        edition_new, changed = bibliographic.apply(
            db.session, edition_old, pool.collection
        )

        assert changed == True
        assert edition_new.title == edition_old.title
        assert edition_new.sort_title == edition_old.sort_title
        assert edition_new.subtitle == None
        assert edition_new.series == None
        assert edition_new.series_position == None
        assert edition_new.language == edition_old.language
        assert edition_new.medium == edition_old.medium
        assert edition_new.publisher == edition_old.publisher
        assert edition_new.imprint == edition_old.imprint
        assert edition_new.published == edition_old.published
        assert edition_new.issued == edition_old.issued

    def test_apply_no_changes_needed(self, db: DatabaseTransactionFixture):
        edition, pool = db.edition(with_license_pool=True)
        edition.title = "Old title"

        # Create a stale bibliographic data object: updated_at is 1 day ago.
        stale_bibliographic = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            title="New title",
            updated_at=utc_now() - datetime.timedelta(days=1),
        )

        # The first time we apply the data, it always applies (no hash stored yet).
        edition, changed = stale_bibliographic.apply(
            db.session, edition, pool.collection
        )
        assert changed is True
        assert edition.title == "New title"
        assert edition.updated_at_data_hash == stale_bibliographic.calculate_hash()

        # Applying the same stale data again results in no changes: the content hash
        # matches what is already stored.
        edition.title = "Old title"
        edition, changed = stale_bibliographic.apply(
            db.session, edition, pool.collection
        )
        assert changed is False
        assert edition.title == "Old title"

        # If the content changes (different title), the new data IS applied even
        # though the timestamp is still stale, because the content hash differs.
        changed_bibliographic = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            title="Changed title",
            updated_at=utc_now() - datetime.timedelta(days=1),
        )
        edition, changed = changed_bibliographic.apply(
            db.session, edition, pool.collection
        )
        assert changed is True
        assert edition.title == "Changed title"

        # We will apply the changes even when we don't think it's necessary if the
        # replacement policy has even_if_not_apparently_updated set to True.
        edition.title = "Old title"
        edition.updated_at = utc_now()
        pre_force_hash = edition.updated_at_data_hash
        edition, changed = stale_bibliographic.apply(
            db.session,
            edition,
            pool.collection,
            replace=ReplacementPolicy(even_if_not_apparently_updated=True),
        )
        assert changed is True
        assert edition.title == "New title"
        # Even though the content was force-applied, updated_at_data_hash must NOT
        # be overwritten with the stale hash — the timestamp did not advance, so
        # the hash invariant (hash reflects content as of updated_at) requires both
        # fields to stay unchanged together.
        assert edition.updated_at_data_hash == pre_force_hash
        assert edition.updated_at_data_hash != stale_bibliographic.calculate_hash()

        # Even if we don't need to update the BibliographicData, we still check to see if the CirculationData
        # needs to be updated.
        stale_bibliographic.circulation = CirculationData(
            data_source_name=stale_bibliographic.data_source_name,
            primary_identifier_data=stale_bibliographic.primary_identifier_data,
            licenses_owned=10,
        )
        assert pool.licenses_owned != 10
        edition.title = "Old title"
        edition.updated_at = utc_now()
        edition, changed = stale_bibliographic.apply(
            db.session, edition, pool.collection
        )
        assert changed is False
        assert edition.title == "Old title"
        assert pool.licenses_owned == 10

    def test_update_contributions(self, db: DatabaseTransactionFixture):
        edition = db.edition()

        # A test edition is created with a test contributor. This
        # particular contributor is about to be destroyed and replaced by
        # new db.
        [old_contributor] = edition.contributors

        contributor = ContributorData(
            display_name="Robert Jordan",
            sort_name="Jordan, Robert",
            wikipedia_name="Robert_Jordan",
            viaf="79096089",
            lc="123",
            roles=[Contributor.Role.PRIMARY_AUTHOR],
        )

        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE, contributors=[contributor]
        )
        bibliographic.update_contributions(db.session, edition, replace=True)

        # The old contributor has been removed and replaced with the new
        # one.
        [contributor] = edition.contributors
        assert contributor != old_contributor

        # And the new one has all the information provided by
        # the BibliographicData object.
        assert "Jordan, Robert" == contributor.sort_name
        assert "Robert Jordan" == contributor.display_name
        assert "79096089" == contributor.viaf
        assert "123" == contributor.lc
        assert "Robert_Jordan" == contributor.wikipedia_name

    def test_update_contributions_in_relace_mode_with_no_changes(
        self, db: DatabaseTransactionFixture
    ):
        edition = db.edition()
        original_contributions = list(edition.contributions)
        original_contributors = edition.contributors
        assert len(edition.contributions) == 1
        contribution = edition.contributions[0]
        contributor = contribution.contributor

        # update the contributions with the identical contribution.
        contributor_data = ContributorData(
            display_name=contributor.display_name,
            sort_name=contributor.sort_name,
            wikipedia_name=contributor.wikipedia_name,
            viaf=contributor.viaf,
            lc=contributor.lc,
            roles=[contribution.role],
        )

        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE, contributors=[contributor_data]
        )

        # we expect that no change occurred despite the replace flag.
        assert not bibliographic.update_contributions(db.session, edition, replace=True)

        # validate that the contributions did not change since no change occurred.
        assert edition.contributions == original_contributions
        assert edition.contributors == original_contributors

    def test_update_contributions_with_blank_display_name(
        self, db: DatabaseTransactionFixture
    ):
        edition = db.edition()
        contributor = ContributorData(
            display_name="",
            roles=[Contributor.Role.PRIMARY_AUTHOR],
        )
        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE, contributors=[contributor]
        )

        # the contributions should change because the contributor with a blank name will be removed from
        # the bibliographic data's contributors list.
        assert bibliographic.update_contributions(_db=db.session, edition=edition)

        # now specify a contributor with a display_name
        contributor = ContributorData(
            display_name="test",
            roles=[Contributor.Role.PRIMARY_AUTHOR],
        )

        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE, contributors=[contributor]
        )

        # the contributions should change because the contributor will not be removed.
        assert bibliographic.update_contributions(_db=db.session, edition=edition)

        # now specify a contributor with a sort name but no display_name
        contributor = ContributorData(
            display_name="",
            sort_name="test",
            roles=[Contributor.Role.PRIMARY_AUTHOR],
        )

        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE, contributors=[contributor]
        )

        edition2 = db.edition()
        # the contributions should change because the contributor will not be removed. Why not?
        # Because a display name is not required if a sort name is provided.
        assert bibliographic.update_contributions(_db=db.session, edition=edition2)

    def test_bibliographic_data_can_be_deepcopied(self):
        # Check that we didn't put something in the BibliographicData that
        # will prevent it from being copied. (e.g., self.log)

        subject = SubjectData(type=Subject.TAG, identifier="subject")
        contributor = ContributorData()
        identifier = IdentifierData(type=Identifier.GUTENBERG_ID, identifier="1")
        link = LinkData(rel=Hyperlink.OPEN_ACCESS_DOWNLOAD, href="example.epub")
        measurement = MeasurementData(quantity_measured=Measurement.RATING, value=5)
        circulation = CirculationData(
            data_source_name=DataSource.GUTENBERG,
            primary_identifier_data=identifier,
            licenses_owned=0,
            licenses_available=0,
            licenses_reserved=0,
            patrons_in_hold_queue=0,
        )
        primary_as_data = IdentifierData(
            type=identifier.type, identifier=identifier.identifier
        )
        other_data = IdentifierData(type="abc", identifier="def")

        bibliographic = BibliographicData(
            data_source_name=DataSource.GUTENBERG,
            subjects=[subject],
            contributors=[contributor],
            primary_identifier_data=identifier,
            links=[link],
            measurements=[measurement],
            circulation=circulation,
            title="Hello Title",
            subtitle="Subtle Hello",
            sort_title="Sorting Howdy",
            language="US English",
            medium=Edition.BOOK_MEDIUM,
            series="1",
            series_position=1,
            publisher="Hello World Publishing House",
            imprint="Follywood",
            issued=utc_now().date(),
            published=utc_now().date(),
            identifiers=[primary_as_data, other_data],
            updated_at=utc_now(),
        )

        bibliographic_copy = deepcopy(bibliographic)

        # If deepcopy didn't throw an exception we're ok.
        assert bibliographic_copy is not None

    def test_links_filtered(self):
        # test that filter links to only bibliographic-relevant ones
        link1 = LinkData(rel=Hyperlink.OPEN_ACCESS_DOWNLOAD, href="example.epub")
        link2 = LinkData(rel=Hyperlink.IMAGE, href="http://example.com/")
        link3 = LinkData(rel=Hyperlink.DESCRIPTION, content="foo")
        link4 = LinkData(
            rel=Hyperlink.THUMBNAIL_IMAGE,
            href="http://thumbnail.com/",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )
        link5 = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/",
            thumbnail=link4,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )
        links = [link1, link2, link3, link4, link5]

        identifier = IdentifierData(type=Identifier.GUTENBERG_ID, identifier="1")
        bibliographic = BibliographicData(
            data_source_name=DataSource.GUTENBERG,
            primary_identifier_data=identifier,
            links=links,
        )

        filtered_links = sorted(bibliographic.links, key=lambda x: x.rel)

        assert [link2, link5, link4, link3] == filtered_links

    def _bibliographic_for_pwid(
        self,
        db: DatabaseTransactionFixture,
        medium: str | None = None,
        published: datetime.date | None = None,
        title: str = "The Palace Review",
        issue_position: int | float | None = None,
        periodical_volume_id: int | None = None,
    ) -> BibliographicData:
        return BibliographicData(
            data_source_name=DataSource.GUTENBERG,
            primary_identifier_data=IdentifierData.from_identifier(db.identifier()),
            title=title,
            medium=medium,
            published=published,
            issue_position=issue_position,
            periodical_volume_id=periodical_volume_id,
            contributors=[
                ContributorData(
                    sort_name="Palace, Editors",
                    roles=[Contributor.Role.PRIMARY_AUTHOR],
                )
            ],
        )

    def test_calculate_permanent_work_id_matches_the_edition(
        self, db: DatabaseTransactionFixture
    ):
        # BibliographicData and Edition have to work out the same permanent
        # work ID for the same item, whatever the medium.
        for medium in (
            Edition.BOOK_MEDIUM,
            Edition.AUDIO_MEDIUM,
            Edition.MUSIC_MEDIUM,
            Edition.VIDEO_MEDIUM,
            Edition.IMAGE_MEDIUM,
            Edition.COURSEWARE_MEDIUM,
        ):
            bibliographic = self._bibliographic_for_pwid(db, medium=medium)
            edition = db.edition(title="The Palace Review", authors="Palace, Editors")
            edition.medium = medium
            edition.calculate_permanent_work_id()

            assert (
                bibliographic.calculate_permanent_work_id(db.session)
                == edition.permanent_work_id
            )

        # A periodical is the one medium where BibliographicData reads more
        # than the medium, so it is the one most likely to drift away from
        # what Edition works out.
        published = datetime.date(2024, 3, 1)
        issue = self._bibliographic_for_pwid(
            db, medium=Edition.PERIODICAL_MEDIUM, published=published
        )
        edition = db.edition(title="The Palace Review", authors="Palace, Editors")
        edition.medium = Edition.PERIODICAL_MEDIUM
        edition.published = published
        edition.calculate_permanent_work_id()

        assert (
            issue.calculate_permanent_work_id(db.session) == edition.permanent_work_id
        )

        # The harder case: an issue with no date at all, told apart by where it
        # sits in its volume. Both sides have to look the volume up and name it
        # the same way.
        periodical = Periodical(title="The Palace Review")
        volume = PeriodicalVolume(periodical=periodical, label="Volume 1", position=1)
        db.session.add_all([periodical, volume])
        db.session.flush()

        undated = self._bibliographic_for_pwid(
            db,
            medium=Edition.PERIODICAL_MEDIUM,
            issue_position=3,
            periodical_volume_id=volume.id,
        )
        edition = db.edition(title="The Palace Review", authors="Palace, Editors")
        edition.medium = Edition.PERIODICAL_MEDIUM
        edition.set_periodical(periodical, volume, issue_position=3)
        edition.calculate_permanent_work_id()

        assert (
            undated.calculate_permanent_work_id(db.session) == edition.permanent_work_id
        )

        # And the position really did reach the ID: an issue of the same
        # periodical with no position and no date falls back to the bare
        # category, so the two cannot come out the same. Without this, the
        # assertion above would hold even if both sides ignored the volume.
        bare = self._bibliographic_for_pwid(db, medium=Edition.PERIODICAL_MEDIUM)
        assert undated.permanent_work_id != bare.calculate_permanent_work_id(db.session)

    def test_calculate_permanent_work_id_without_a_medium(
        self, db: DatabaseTransactionFixture
    ):
        # With no medium we fall back to treating the item as a book, which is
        # what this did before it looked at the medium at all.
        no_medium = self._bibliographic_for_pwid(db, medium=None)
        book = self._bibliographic_for_pwid(db, medium=Edition.BOOK_MEDIUM)

        assert no_medium.calculate_permanent_work_id(
            db.session
        ) == book.calculate_permanent_work_id(db.session)

    def test_calculate_permanent_work_id_for_issues_of_a_periodical(
        self, db: DatabaseTransactionFixture
    ):
        # Twelve issues of one periodical, told apart by their publication date.
        permanent_work_ids = set()
        for month in range(1, 13):
            issue = self._bibliographic_for_pwid(
                db,
                medium=Edition.PERIODICAL_MEDIUM,
                published=datetime.date(2024, month, 1),
            )
            permanent_work_ids.add(issue.calculate_permanent_work_id(db.session))

        assert len(permanent_work_ids) == 12

        # A periodical is not grouped with a book of the same name.
        book = self._bibliographic_for_pwid(db, medium=Edition.BOOK_MEDIUM)
        assert book.calculate_permanent_work_id(db.session) not in permanent_work_ids

    def test_associate_with_identifiers_based_on_permanent_work_id(
        self, db: DatabaseTransactionFixture
    ):
        pwid = "pwid1"

        # Here's a print book.
        book = db.edition()
        book.medium = Edition.BOOK_MEDIUM
        book.permanent_work_id = pwid

        # Here's an audio book with the same PWID.
        audio = db.edition()
        audio.medium = Edition.AUDIO_MEDIUM
        audio.permanent_work_id = pwid

        # Here's an BibliographicData object for a second print book with the
        # same PWID.
        identifier = db.identifier()
        identifierdata = IdentifierData.from_identifier(identifier)
        bibliographic = BibliographicData(
            data_source_name=DataSource.GUTENBERG,
            primary_identifier_data=identifierdata,
            medium=Edition.BOOK_MEDIUM,
        )
        bibliographic.permanent_work_id = pwid

        # Call the method we're testing.
        bibliographic.associate_with_identifiers_based_on_permanent_work_id(db.session)

        # The identifier of the second print book has been associated
        # with the identifier of the first print book, but not
        # with the identifier of the audiobook
        equivalent_identifiers = [x.output for x in identifier.equivalencies]
        assert [book.primary_identifier] == equivalent_identifiers

    def test_edition_autocreate_false(self, db: DatabaseTransactionFixture) -> None:
        identifier = IdentifierData(
            type=db.fresh_str(),
            identifier=db.fresh_str(),
        )
        data = BibliographicData(
            data_source_name=db.fresh_str(),
        )

        get_edition = partial(data.edition, db.session, autocreate=False)

        # Need to have a primary identifier to get an edition.
        with pytest.raises(
            PalaceValueError, match="BibliographicData has no primary identifier"
        ):
            get_edition()

        data.primary_identifier_data = identifier

        # No datasource, no edition.
        assert get_edition() == (None, False)

        # Datasource exists, but no identifier.
        DataSource.lookup(db.session, data.data_source_name, autocreate=True)
        assert get_edition() == (None, False)

        # Identifier exists, but no edition.
        identifier.load(db.session)
        assert get_edition() == (None, False)

        # Edition exists!
        edition, _ = Edition.for_foreign_id(
            db.session, data.data_source_name, identifier.type, identifier.identifier
        )
        assert get_edition() == (edition, False)

    def test_roundtrip(self) -> None:
        bibliographic = BibliographicData(
            data_source_name=DataSource.OCLC,
            title="Test Title",
            subtitle="Test Subtitle",
            sort_title="Test Sort Title",
            language="eng",
            medium=Edition.BOOK_MEDIUM,
            publisher="Test Publisher",
            imprint="Test Imprint",
            published=datetime.date(2023, 1, 1),
            issued=datetime.date(2023, 1, 2),
        )
        deserialized = BibliographicData.model_validate_json(
            bibliographic.model_dump_json()
        )

        assert bibliographic == deserialized

    def test_updated_at_updates_timestamp(self, db: DatabaseTransactionFixture):
        # Test that updated_at updates the edition's timestamp when a BibliographicData
        # object is applied.
        last_updated = datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
        past = last_updated - datetime.timedelta(days=5)

        # Create an edition with a created and updated timestamp in the past.
        edition = db.edition()
        edition.created_at = past
        edition.updated_at = past
        db.session.flush()

        # When we apply the bibliographic data, the updated_at timestamp gets
        # set to the updated_at value from BibliographicData.
        bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            updated_at=last_updated,
        )
        bibliographic.apply(db.session, edition, None)
        assert edition.updated_at == last_updated
        assert edition.updated_at_data_hash == bibliographic.calculate_hash()

        # If we apply the bibliographic data again with a past timestamp,
        # the updated_at timestamp should not change (our data is stale).
        past_bibliographic = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            updated_at=past,
        )
        past_bibliographic.apply(db.session, edition, None)
        assert edition.updated_at == last_updated
        assert edition.updated_at != past
        # The hash must also be unchanged — updated_at_data_hash and updated_at
        # are always kept in sync, so stale data must not overwrite the hash.
        assert edition.updated_at_data_hash == bibliographic.calculate_hash()

        # If updated_at is None, as_of_timestamp falls back to created_at (utc_now()).
        # Even though that is newer than the edition's updated_at, the content hash is
        # compared first; if the content is identical the apply is still skipped.
        now = utc_now()
        with freeze_time(now):
            bibliographic_same_content = BibliographicData(
                data_source_name=DataSource.OVERDRIVE,
            )
            bibliographic_same_content.apply(db.session, edition, None)
        # Content is the same as before (only updated_at differs, which is excluded from
        # the hash), so the edition is not updated.
        assert edition.updated_at == last_updated

        # But if the content has actually changed, the apply proceeds even when
        # updated_at is None.
        with freeze_time(now):
            bibliographic_changed = BibliographicData(
                data_source_name=DataSource.OVERDRIVE,
                title="A brand new title",
            )
            bibliographic_changed.apply(db.session, edition, None)
        assert edition.updated_at == now
        assert edition.updated_at_data_hash == bibliographic_changed.calculate_hash()

        # When the incoming timestamp equals the stored timestamp but content has
        # changed, the hash must still be updated — otherwise every re-import sees
        # a hash mismatch and re-applies indefinitely without ever recording the
        # new hash.
        same_time_changed = BibliographicData(
            data_source_name=DataSource.OVERDRIVE,
            updated_at=now,
            title="A title changed at the same timestamp",
        )
        same_time_changed.apply(db.session, edition, None)
        assert edition.updated_at == now
        assert edition.updated_at_data_hash == same_time_changed.calculate_hash()

    def test_calculate_hash_excludes_circulation_including_formats(self) -> None:
        """The delivery formats do not influence the bibliographic fingerprint.

        They are tracked by ``CirculationData``'s own fingerprint instead. Every
        importer carries one ``CirculationData`` per title and dispatches a single
        apply, so a format change is detected there -- see
        ``OverdriveImporter._process_book`` and ``opds/importer.py``. Folding formats
        in here would instead change the fingerprint of every record in every license
        source, forcing a one-time re-save across all of them for no added coverage.
        """

        def bibliographic_with(formats: list[FormatData]) -> BibliographicData:
            return BibliographicData(
                data_source_name=DataSource.OVERDRIVE,
                title="Test Title",
                circulation=CirculationData(
                    data_source_name=DataSource.OVERDRIVE,
                    primary_identifier_data=IdentifierData(
                        type=Identifier.OVERDRIVE_ID, identifier="overdrive-id"
                    ),
                    formats=formats,
                ),
            )

        epub_adobe = FormatData(
            content_type=Representation.EPUB_MEDIA_TYPE,
            drm_scheme=DeliveryMechanism.ADOBE_DRM,
        )

        # Gaining a format leaves the bibliographic fingerprint untouched...
        assert (
            bibliographic_with([]).calculate_hash()
            == bibliographic_with([epub_adobe]).calculate_hash()
        )

        # ...because the circulation fingerprint is what notices.
        no_formats = bibliographic_with([]).circulation
        one_format = bibliographic_with([epub_adobe]).circulation
        assert no_formats is not None and one_format is not None
        assert no_formats.calculate_hash() != one_format.calculate_hash()

    @pytest.mark.parametrize(
        "urn",
        [
            pytest.param("urn:issn:03178471", id="issn_urn"),
            pytest.param(
                "urn:librarysimplified.org/terms/id/ISSN/03178471",
                id="palace_urn",
            ),
        ],
    )
    def test_apply_with_issn_urn_identifier(
        self, db: DatabaseTransactionFixture, urn: str
    ) -> None:
        # A publication identified by an ISSN imports whichever way its URN is
        # written. The row is stored in canonical form, so the identifier
        # parsed out of the URN has to be canonical too, or the two disagree
        # and the publication is rejected.
        bibliographic = BibliographicData(
            data_source_name=DataSource.GUTENBERG,
            primary_identifier_data=IdentifierData.parse_urn(urn),
            title="A Magazine",
        )
        edition, _ = bibliographic.edition(db.session)
        updated_edition, _ = bibliographic.apply(db.session, edition, None)

        assert "A Magazine" == updated_edition.title
        assert Identifier.ISSN == updated_edition.primary_identifier.type
        assert "0317-8471" == updated_edition.primary_identifier.identifier

    def test_validate_primary_identifier_case_insensitive(
        self, db: DatabaseTransactionFixture
    ):
        """Test that _validate_primary_identifier performs case-insensitive comparison."""
        # Create an edition with a mixed-case identifier
        edition = db.edition()
        edition.primary_identifier.identifier = "ABC123def"
        db.session.flush()

        identifier_lower = edition.primary_identifier.identifier.lower()
        identifier_upper = edition.primary_identifier.identifier.upper()
        identifier_mixed = edition.primary_identifier.identifier.swapcase()

        # Test with lowercase version - should NOT raise an error
        # because the identifiers match exactly -- no difference in case
        bibliographic_lower = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData(
                type=edition.primary_identifier.type,
                identifier=identifier_lower,
            ),
            title="Lowercase",
        )
        # This should not raise an error due to case-insensitive comparison
        updated_edition, changed = bibliographic_lower.apply(db.session, edition, None)
        assert updated_edition.title == "Lowercase"

        # Test with uppercase version - should NOT raise an error
        bibliographic_upper = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData(
                type=edition.primary_identifier.type,
                identifier=identifier_upper,
            ),
            title="Uppercase",
        )
        updated_edition, changed = bibliographic_upper.apply(db.session, edition, None)
        assert updated_edition.title == "Uppercase"

        # Test with swapped case version - should NOT raise an error
        bibliographic_mixed = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData(
                type=edition.primary_identifier.type,
                identifier=identifier_mixed,
            ),
            title="Mixed Case",
        )
        updated_edition, changed = bibliographic_mixed.apply(db.session, edition, None)

        # Test that an identifier with differences beyond case still raises an error.
        bibliographic_wrong = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData(
                type=edition.primary_identifier.type,
                identifier="completely_different_id",
            ),
            title="Completely Different",
        )
        with pytest.raises(PalaceValueError, match="primary identifier"):
            bibliographic_wrong.apply(db.session, edition, None)

    def test_thumbnail_already_linked_no_error(self, db: DatabaseTransactionFixture):
        """Test that no error is logged when thumbnail relationship is already correctly set.

        This tests the fix for the bug where the thumbnail linking logic incorrectly
        logged an error when the thumbnail's representation already had its thumbnail_of
        relationship correctly set to the parent image's representation.
        """
        edition = db.edition()

        # Create an image link with a thumbnail
        thumbnail_link = LinkData(
            rel=Hyperlink.THUMBNAIL_IMAGE,
            href="http://thumbnail.com/thumb.jpg",
            media_type=Representation.JPEG_MEDIA_TYPE,
        )
        image_link = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://example.com/image.jpg",
            thumbnail=thumbnail_link,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        bibliographic = BibliographicData(
            links=[image_link], data_source_name=edition.data_source.name
        )

        # First application - creates the thumbnail and sets up the relationship
        with LogCaptureHandler(logging.root) as logs:
            bibliographic.apply(db.session, edition, None)
            # No errors should be logged on first application
            assert len(logs.error) == 0

        # Verify the thumbnail was created and linked correctly
        [image, thumbnail] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )
        assert Hyperlink.IMAGE == image.rel
        assert Hyperlink.THUMBNAIL_IMAGE == thumbnail.rel
        assert (
            thumbnail.resource.representation
            in image.resource.representation.thumbnails
        )

        # Second application with the same data - the thumbnail relationship already exists
        bibliographic2 = BibliographicData(
            links=[image_link], data_source_name=edition.data_source.name
        )
        with LogCaptureHandler(logging.root) as logs:
            bibliographic2.apply(db.session, edition, None)
            # THIS IS THE KEY TEST: No error should be logged when the relationship
            # is already correctly set. Before the fix, this would log an error.
            assert len(logs.error) == 0

        # Verify the relationship is still correct
        assert (
            thumbnail.resource.representation
            in image.resource.representation.thumbnails
        )

    def test_thumbnail_without_representation_logs_error(
        self, db: DatabaseTransactionFixture
    ):
        """Test that an error IS logged when thumbnail genuinely lacks a Representation.

        This ensures that the fix for the false-positive error doesn't break
        the legitimate error case where a thumbnail truly cannot be linked
        because it has no Representation.
        """
        edition = db.edition()

        # Create a thumbnail link with no media type and URL that can't be guessed
        thumbnail_link = LinkData(
            rel=Hyperlink.THUMBNAIL_IMAGE,
            href="http://tinyimage.com/",  # No extension to guess media type
            # No media_type specified
        )

        # Create an image link with this problematic thumbnail
        image_link = LinkData(
            rel=Hyperlink.IMAGE,
            href="http://largeimage.com/",
            thumbnail=thumbnail_link,
            media_type=Representation.JPEG_MEDIA_TYPE,
        )

        bibliographic = BibliographicData(
            links=[image_link], data_source_name=edition.data_source.name
        )

        # Apply the data
        with LogCaptureHandler(logging.root) as logs:
            bibliographic.apply(db.session, edition, None)
            # An error SHOULD be logged because the thumbnail has no Representation
            assert len(logs.error) == 1
            assert "cannot be marked as a thumbnail" in str(logs.error[0])
            assert "has no Representation" in str(logs.error[0])

        # Verify the thumbnail was created but not linked
        [image, thumbnail] = sorted(
            edition.primary_identifier.links, key=lambda x: x.rel
        )
        assert thumbnail.resource.representation is None
        assert [] == image.resource.representation.thumbnails

    # Periodicals: turning what a feed said about a magazine into rows, and
    # linking the issue to them.

    @pytest.mark.parametrize(
        "filename,serial_type_guessed",
        [
            pytest.param("magazine_with_volume.json", False, id="magazine-key"),
            pytest.param(
                "schema_periodical_flattened_volume.json", True, id="schema-key"
            ),
        ],
    )
    def test_apply_creates_periodical_and_volume(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
        filename: str,
        serial_type_guessed: bool,
    ) -> None:
        # Both of the ways a vendor writes a magazine issue reach the same
        # rows. The two feed files describe the same issue of the same
        # magazine, one through the `magazine` key and one flattened onto
        # `schema:Periodical`.
        bibliographic = _issue_from_feed(periodical_files_fixture, filename)
        edition, _ = bibliographic.edition(db.session)

        bibliographic.apply(db.session, edition, None)
        db.session.flush()

        [periodical] = db.session.query(Periodical).all()
        assert periodical.title == "Example Science Monthly"
        assert periodical.sort_title == "Example Science Monthly"
        assert periodical.serial_type == SerialType.MAGAZINE
        assert periodical.publisher == "Example Publishing Co."
        assert periodical.language == "eng"
        assert periodical.identifier is not None
        assert periodical.identifier.type == Identifier.ISSN
        assert periodical.identifier.identifier == "1234-5679"
        assert periodical.data_source.name == _FEED_SOURCE

        [volume] = db.session.query(PeriodicalVolume).all()
        assert volume.periodical == periodical
        assert volume.label == "2026"
        assert volume.position == 2026

        # All three edition columns are filled in.
        assert edition.periodical == periodical
        assert edition.periodical_volume == volume
        assert edition.issue_position == 11

    def test_apply_without_a_volume(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
    ) -> None:
        # Most consumer magazines have no volume, and we never make one up.
        bibliographic = _issue_from_feed(
            periodical_files_fixture, "magazine_without_volume.json"
        )
        edition, _ = bibliographic.edition(db.session)

        bibliographic.apply(db.session, edition, None)
        db.session.flush()

        [periodical] = db.session.query(Periodical).all()
        assert periodical.title == "Example Weekly"
        assert db.session.query(PeriodicalVolume).count() == 0

        assert edition.periodical == periodical
        assert edition.periodical_volume is None
        # The issue still knows where it sorts.
        assert edition.issue_position == 12

    def test_apply_merges_one_issn_from_two_sources(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
    ) -> None:
        # The same magazine arriving from two distributors is one row. This is
        # what the identifier is for, and why the data source is not part of
        # identity when there is one.
        for filename, source_name in (
            ("magazine_with_volume.json", _FEED_SOURCE),
            ("schema_periodical_flattened_volume.json", _OTHER_FEED_SOURCE),
        ):
            bibliographic = _issue_from_feed(
                periodical_files_fixture, filename, source_name
            )
            edition, _ = bibliographic.edition(db.session)
            bibliographic.apply(db.session, edition, None)
        db.session.flush()

        assert db.session.query(Periodical).count() == 1
        assert db.session.query(PeriodicalVolume).count() == 1

        # The first source to arrive is the one recorded, because the data
        # source is only ever provenance.
        [periodical] = db.session.query(Periodical).all()
        assert periodical.data_source.name == _FEED_SOURCE

    def test_apply_keeps_unidentified_sources_apart(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # Two magazines with the same name and no identifier stay separate,
        # because there is nothing to say they are the same magazine.
        periodical = PeriodicalData(
            serial_type=SerialType.MAGAZINE, title="The Example Review"
        )

        for source_name in (DataSource.GUTENBERG, DataSource.OVERDRIVE):
            edition = db.edition(data_source_name=source_name)
            bibliographic = BibliographicData(
                data_source_name=source_name,
                primary_identifier_data=IdentifierData.from_identifier(
                    edition.primary_identifier
                ),
                periodical=periodical,
            )
            bibliographic.apply(db.session, edition, None)
        db.session.flush()

        first, second = db.session.query(Periodical).order_by(Periodical.id).all()
        assert first != second
        assert first.data_source.name == DataSource.GUTENBERG
        assert second.data_source.name == DataSource.OVERDRIVE
        assert first.sort_title == "Example Review, The"
        assert second.sort_title == "Example Review, The"

        # The leading article is moved to the end, the same way an edition's
        # sort title is built, so one source that sends both "The Example
        # Review" and "Example Review, The" gets one magazine, not two.
        edition = db.edition(data_source_name=DataSource.GUTENBERG)
        BibliographicData(
            data_source_name=DataSource.GUTENBERG,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            periodical=PeriodicalData(
                serial_type=SerialType.MAGAZINE, title="Example Review, The"
            ),
        ).apply(db.session, edition, None)
        db.session.flush()

        assert edition.periodical_id == first.id
        assert db.session.query(Periodical).count() == 2

    def test_apply_gives_an_issue_its_delivery_mechanisms(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
    ) -> None:
        """An imported issue reaches the database with a mechanism per format.

        The extractor decides which formats a feed offers an issue in. This
        is the other half of the trip: applying them to a collection makes
        the rows a patron is offered the issue through.
        """
        bibliographic = _issue_from_feed(
            periodical_files_fixture, "magazine_with_every_format.json"
        )
        edition, _ = bibliographic.edition(db.session)
        collection = db.collection()

        bibliographic.apply(db.session, edition, collection)
        db.session.flush()

        [pool] = edition.primary_identifier.licensed_through
        assert {
            (lpdm.delivery_mechanism.content_type, lpdm.delivery_mechanism.drm_scheme)
            for lpdm in pool.delivery_mechanisms
        } == {
            (MediaTypes.PDF_MEDIA_TYPE, DeliveryMechanism.NO_DRM),
            (
                DeliveryMechanism.STREAMING_TEXT_CONTENT_TYPE,
                DeliveryMechanism.STREAMING_DRM,
            ),
        }

    def test_apply_is_idempotent(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
    ) -> None:
        # Re-importing the same feed adds nothing.
        bibliographic = _issue_from_feed(
            periodical_files_fixture, "magazine_with_volume.json"
        )
        edition, _ = bibliographic.edition(db.session)

        policy = ReplacementPolicy(even_if_not_apparently_updated=True)
        bibliographic.apply(db.session, edition, None, replace=policy)
        bibliographic.apply(db.session, edition, None, replace=policy)
        db.session.flush()

        assert db.session.query(Periodical).count() == 1
        assert db.session.query(PeriodicalVolume).count() == 1

    def test_apply_ignores_a_serial_we_cannot_name(
        self, db: DatabaseTransactionFixture, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Without an identifier or a title there is nothing to recognize the
        # magazine by, so a row would be created again on every import.
        caplog.set_level(logging.WARNING)
        edition = db.edition()
        bibliographic = BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            periodical=PeriodicalData(serial_type=SerialType.MAGAZINE),
        )

        bibliographic.apply(db.session, edition, None)
        db.session.flush()

        assert db.session.query(Periodical).count() == 0
        assert edition.periodical is None
        assert "neither an identifier nor a title" in caplog.text

    def test_apply_prefers_a_serial_type_the_feed_named(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # A kind the feed actually named beats one we inferred from the
        # schema:Periodical key, whichever of the two arrived first.
        guessed = PeriodicalData(
            serial_type=SerialType.MAGAZINE,
            serial_type_guessed=True,
            identifier=IdentifierData(type=Identifier.ISSN, identifier="0317-8471"),
            title="Example Journal",
        )
        stated = guessed.model_copy(
            update={"serial_type": SerialType.JOURNAL, "serial_type_guessed": False}
        )

        for data in (guessed, stated):
            edition = db.edition()
            bibliographic = BibliographicData(
                data_source_name=edition.data_source.name,
                primary_identifier_data=IdentifierData.from_identifier(
                    edition.primary_identifier
                ),
                periodical=data,
            )
            bibliographic.apply(db.session, edition, None)
        db.session.flush()

        [periodical] = db.session.query(Periodical).all()
        assert periodical.serial_type == SerialType.JOURNAL

        # A later guess does not undo it.
        edition = db.edition()
        BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            periodical=guessed,
        ).apply(db.session, edition, None)
        db.session.flush()
        assert periodical.serial_type == SerialType.JOURNAL

    def test_apply_does_not_let_a_generic_kind_replace_a_named_one(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # A feed sending the plain `periodical` key has named a kind, but the
        # kind it named is "some sort of serial". It must not displace a
        # magazine or a journal we already know about: one ISSN reaching us
        # from a distributor that says `magazine` and another that says
        # `periodical` would otherwise flip the shared row back and forth.
        issn = IdentifierData(type=Identifier.ISSN, identifier="0317-8471")
        magazine = PeriodicalData(
            serial_type=SerialType.MAGAZINE,
            identifier=issn,
            title="Example Weekly",
        )
        generic = magazine.model_copy(update={"serial_type": SerialType.PERIODICAL})

        for data in (magazine, generic):
            edition = db.edition()
            BibliographicData(
                data_source_name=edition.data_source.name,
                primary_identifier_data=IdentifierData.from_identifier(
                    edition.primary_identifier
                ),
                periodical=data,
            ).apply(db.session, edition, None)
        db.session.flush()

        [periodical] = db.session.query(Periodical).all()
        assert periodical.serial_type == SerialType.MAGAZINE

        # It does fill a kind we never learned, though.
        other = PeriodicalData(
            serial_type=SerialType.PERIODICAL,
            identifier=IdentifierData(type=Identifier.ISSN, identifier="1234-5679"),
            title="Example Monthly",
        )
        edition = db.edition()
        BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            periodical=other,
        ).apply(db.session, edition, None)
        db.session.flush()

        assert (
            db.session.query(Periodical)
            .filter(Periodical.title == "Example Monthly")
            .one()
            .serial_type
            == SerialType.PERIODICAL
        )

    def test_apply_keeps_importing_when_a_volume_is_duplicated(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # The unique constraint on (periodical_id, label) means two issues of
        # one volume cannot each create a row. `interchangeable` is the
        # insurance behind it: if a duplicate ever did get in, looking the
        # volume up must not raise, or every later issue of that volume would
        # fail to import for good.
        data = PeriodicalData(
            serial_type=SerialType.MAGAZINE,
            identifier=IdentifierData(type=Identifier.ISSN, identifier="0317-8471"),
            title="Example Weekly",
            volume_label="2026",
            volume_position=2026,
            issue_position=1,
        )
        edition = db.edition()
        BibliographicData(
            data_source_name=edition.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                edition.primary_identifier
            ),
            periodical=data,
        ).apply(db.session, edition, None)
        db.session.flush()

        # Drop the constraint for the length of this test, so the duplicate
        # it refuses can be forged and the fallback behind it exercised. The
        # fixture rolls the transaction back, so the constraint comes back
        # with it.
        [constraint] = db.session.execute(
            text(
                "SELECT conname FROM pg_constraint "
                "WHERE conrelid = 'periodical_volumes'::regclass AND contype = 'u'"
            )
        ).one()
        db.session.execute(
            text(f"ALTER TABLE periodical_volumes DROP CONSTRAINT {constraint}")
        )

        [periodical] = db.session.query(Periodical).all()
        db.session.add(PeriodicalVolume(periodical=periodical, label="2026"))
        db.session.flush()
        assert db.session.query(PeriodicalVolume).count() == 2

        later = db.edition()
        BibliographicData(
            data_source_name=later.data_source.name,
            primary_identifier_data=IdentifierData.from_identifier(
                later.primary_identifier
            ),
            periodical=data.model_copy(update={"issue_position": 2}),
        ).apply(db.session, later, None)
        db.session.flush()

        # The issue imported, and landed on one of the two rows.
        assert later.periodical_volume is not None
        assert later.periodical_volume.label == "2026"

    def test_apply_reports_a_guessed_serial_type_once(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # A feed that names its magazine with the schema:Periodical key has
        # already lost the difference between a magazine, a journal and a
        # newspaper, so we say so loudly enough to go back to the vendor --
        # but only once for each magazine, not once for each issue.
        caplog.set_level(logging.WARNING)

        def import_issue() -> None:
            bibliographic = _issue_from_feed(
                periodical_files_fixture, "schema_periodical_flattened_volume.json"
            )
            edition, _ = bibliographic.edition(db.session)
            bibliographic.apply(
                db.session,
                edition,
                db.default_collection(),
                replace=ReplacementPolicy(even_if_not_apparently_updated=True),
            )
            db.session.flush()

        import_issue()
        [report] = [r for r in caplog.records if "schema:Periodical" in r.message]
        message = report.getMessage()
        assert "Example Science Monthly" in message
        assert "urn:issn:1234-5679" in message
        assert db.default_collection().name in message
        assert _FEED_SOURCE in message

        # A second issue of the same magazine says nothing. A weekly title
        # would otherwise write this line fifty-two times a year.
        caplog.clear()
        import_issue()
        assert [r for r in caplog.records if "schema:Periodical" in r.message] == []

    def test_apply_does_not_report_a_serial_type_the_feed_named(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.WARNING)
        bibliographic = _issue_from_feed(
            periodical_files_fixture, "magazine_with_volume.json"
        )
        edition, _ = bibliographic.edition(db.session)
        bibliographic.apply(db.session, edition, None)

        assert [r for r in caplog.records if "schema:Periodical" in r.message] == []

    def test_refresh_periodical_cover(self, db: DatabaseTransactionFixture) -> None:
        # The periodical shows the cover of its most recent issue.
        periodical = Periodical(title="Example Science Monthly")
        db.session.add(periodical)

        def issue(published: datetime.date | None, position: float | None) -> Edition:
            edition = db.edition()
            edition.published = published
            edition.cover = Resource(url=f"http://example.com/{published}-{position}")
            edition.set_periodical(periodical, issue_position=position)
            return edition

        november = issue(datetime.date(2026, 11, 1), 11)
        db.session.flush()
        BibliographicData(
            data_source_name=DataSource.GUTENBERG
        )._refresh_periodical_cover(db.session, periodical, november)
        assert periodical.cover_id == november.cover_id

        # An older issue does not take the cover away from it.
        october = issue(datetime.date(2026, 10, 1), 10)
        db.session.flush()
        BibliographicData(
            data_source_name=DataSource.GUTENBERG
        )._refresh_periodical_cover(db.session, periodical, october)
        assert periodical.cover_id == november.cover_id

        # A newer one does.
        december = issue(datetime.date(2026, 12, 1), 12)
        db.session.flush()
        BibliographicData(
            data_source_name=DataSource.GUTENBERG
        )._refresh_periodical_cover(db.session, periodical, december)
        assert periodical.cover_id == december.cover_id

    def test_refresh_periodical_cover_orders_undated_issues_by_position(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # An issue with no date sorts behind one that has a date, and undated
        # issues are placed by where they sit in their volume.
        periodical = Periodical(title="Example Science Monthly")
        db.session.add(periodical)
        bibliographic = BibliographicData(data_source_name=DataSource.GUTENBERG)

        first = db.edition()
        first.cover = Resource(url="http://example.com/first")
        first.set_periodical(periodical, issue_position=1)

        second = db.edition()
        second.cover = Resource(url="http://example.com/second")
        second.set_periodical(periodical, issue_position=2)
        db.session.flush()

        bibliographic._refresh_periodical_cover(db.session, periodical, first)
        assert periodical.cover_id == second.cover_id

        dated = db.edition()
        dated.published = datetime.date(2020, 1, 1)
        dated.cover = Resource(url="http://example.com/dated")
        dated.set_periodical(periodical, issue_position=0)
        db.session.flush()

        bibliographic._refresh_periodical_cover(db.session, periodical, dated)
        assert periodical.cover_id == dated.cover_id

    def test_refresh_periodical_cover_writes_nothing_when_unchanged(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # The periodical's row is shared by every issue in an import, so it is
        # only written when the cover actually moves. Without this, every
        # worker in a run would queue up behind the others on one row.
        periodical = Periodical(title="Example Science Monthly")
        db.session.add(periodical)
        bibliographic = BibliographicData(data_source_name=DataSource.GUTENBERG)

        edition = db.edition()
        edition.published = datetime.date(2026, 11, 1)
        edition.cover = Resource(url="http://example.com/cover")
        edition.set_periodical(periodical, issue_position=11)
        db.session.flush()

        bibliographic._refresh_periodical_cover(db.session, periodical, edition)
        db.session.flush()

        with db.record_statements() as statements:
            bibliographic._refresh_periodical_cover(db.session, periodical, edition)
            db.session.flush()
        assert [s for s in statements if s.touches("UPDATE periodicals")] == []

        # An issue with no cover of its own is not even looked up.
        coverless = db.edition()
        coverless.set_periodical(periodical, issue_position=12)
        db.session.flush()
        with db.record_statements() as statements:
            bibliographic._refresh_periodical_cover(db.session, periodical, coverless)
        assert statements == []

    def test_refresh_periodical_cover_locks_only_when_the_cover_moves(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # Working out the winner and writing it are two statements, and
        # another issue of the same magazine can commit in between, so the
        # magazine's row is taken before the second look. That lock is what
        # keeps an older issue from overwriting a newer one's cover, but it
        # also puts every issue of one magazine in a queue, so it is taken
        # only on the rare import that actually moves the cover.
        periodical = Periodical(title="Example Science Monthly")
        db.session.add(periodical)
        bibliographic = BibliographicData(data_source_name=DataSource.GUTENBERG)

        first = db.edition()
        first.published = datetime.date(2026, 11, 1)
        first.cover = Resource(url="http://example.com/november")
        first.set_periodical(periodical, issue_position=11)
        db.session.flush()

        with db.record_statements() as statements:
            bibliographic._refresh_periodical_cover(db.session, periodical, first)
            db.session.flush()
        assert [s for s in statements if s.touches("FOR NO KEY UPDATE")]
        assert periodical.cover_id == first.cover_id

        # Re-importing it moves nothing, so no lock is taken.
        with db.record_statements() as statements:
            bibliographic._refresh_periodical_cover(db.session, periodical, first)
            db.session.flush()
        assert [s for s in statements if s.touches("FOR NO KEY UPDATE")] == []

        # A newer issue still wins after the second look.
        second = db.edition()
        second.published = datetime.date(2026, 12, 1)
        second.cover = Resource(url="http://example.com/december")
        second.set_periodical(periodical, issue_position=12)
        db.session.flush()

        bibliographic._refresh_periodical_cover(db.session, periodical, second)
        db.session.flush()
        assert periodical.cover_id == second.cover_id

        # The lock has to be FOR NO KEY UPDATE, not FOR UPDATE. The issue's
        # `periodical_id` is written before this runs, and the foreign key
        # behind it makes Postgres hold FOR KEY SHARE on the magazine for the
        # rest of the transaction. FOR UPDATE conflicts with that, so two
        # issues of one magazine would wait on each other's foreign key lock
        # and Postgres would kill one of them.
        third = db.edition()
        third.published = datetime.date(2027, 1, 1)
        third.cover = Resource(url="http://example.com/january")
        third.set_periodical(periodical, issue_position=1)
        db.session.flush()
        with db.record_statements() as statements:
            bibliographic._refresh_periodical_cover(db.session, periodical, third)
            db.session.flush()
        assert [s for s in statements if s.touches("FOR UPDATE")] == []

    def test_refresh_periodical_cover_ignores_combined_editions(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # An issue with more than one source also has a combined edition,
        # which carries the same magazine, volume and position as the issue it
        # stands for. It ties with its own sources on every part of the
        # ordering and wins on id for being newer, and it is rebuilt *after*
        # the magazine is refreshed -- so if it counted here, replacing an
        # issue's cover would leave the magazine showing the old one with
        # nothing to correct it.
        periodical = Periodical(title="Example Science Monthly")
        db.session.add(periodical)
        bibliographic = BibliographicData(data_source_name=DataSource.GUTENBERG)

        issue = db.edition()
        issue.published = datetime.date(2026, 11, 1)
        issue.cover = Resource(url="http://example.com/new-cover")
        issue.set_periodical(periodical, issue_position=11)

        # The combined edition, still holding the cover the feed replaced.
        combined = db.edition(data_source_name=DataSourceConstants.PRESENTATION_EDITION)
        combined.published = issue.published
        combined.cover = Resource(url="http://example.com/old-cover")
        combined.set_periodical(periodical, issue_position=11)
        db.session.flush()
        assert combined.id > issue.id

        bibliographic._refresh_periodical_cover(db.session, periodical, issue)
        db.session.flush()

        assert periodical.cover_id == issue.cover_id

    def test_apply_rebuilds_the_work_when_an_issue_gains_a_magazine(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
    ) -> None:
        # The three periodical columns are set here rather than copied by
        # `_update_basic_fields`, so linking an issue to its magazine has to
        # count as a change in its own right. A work's presentation edition is
        # a separate row that copies those columns from its source editions,
        # and without this an issue that gained a magazine would never trigger
        # that copy -- leaving `Work.periodical` None for an issue that plainly
        # has one.
        bibliographic = _issue_from_feed(
            periodical_files_fixture, "magazine_with_volume.json"
        )
        edition, _ = bibliographic.edition(db.session)

        # Strip everything but the serial, so the periodical link is the only
        # thing that could ask for the work to be rebuilt.
        bare = bibliographic.model_copy(
            update={
                "title": None,
                "subtitle": None,
                "sort_title": None,
                "language": None,
                "publisher": None,
                "published": None,
                "imprint": None,
                "subjects": [],
                "contributors": [],
                "measurements": [],
                "links": [],
                "circulation": None,
            }
        )

        _, requires_presentation_update = bare.apply(db.session, edition, None)
        assert requires_presentation_update is True
        assert edition.periodical is not None

        # Applying the same link again asks for nothing.
        _, requires_presentation_update = bare.apply(
            db.session,
            edition,
            None,
            replace=ReplacementPolicy(even_if_not_apparently_updated=True),
        )
        assert requires_presentation_update is False

    def test_apply_fills_in_magazine_details_a_later_issue_carries(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # A magazine is created from whichever issue arrives first, and that
        # issue may not have carried everything.
        issn = IdentifierData(type=Identifier.ISSN, identifier="0317-8471")
        sparse = PeriodicalData(
            serial_type=SerialType.MAGAZINE, identifier=issn, title="Example Weekly"
        )
        full = sparse.model_copy(
            update={
                "publisher": "Example Publishing Co.",
                "language": "eng",
                "title": "A name the first issue did not have",
            }
        )

        def apply_issue(data: PeriodicalData) -> None:
            edition = db.edition()
            BibliographicData(
                data_source_name=edition.data_source.name,
                primary_identifier_data=IdentifierData.from_identifier(
                    edition.primary_identifier
                ),
                periodical=data,
            ).apply(db.session, edition, None)

        apply_issue(sparse)
        [periodical] = db.session.query(Periodical).all()
        assert periodical.publisher is None
        assert periodical.language is None

        apply_issue(full)
        db.session.flush()
        assert periodical.publisher == "Example Publishing Co."
        assert periodical.language == "eng"
        # What was already there keeps the say: the row is shared, and the
        # first source to say something is not overruled by the next one.
        assert periodical.title == "Example Weekly"

    def test_refresh_periodical_cover_compares_volumes_before_issues(
        self, db: DatabaseTransactionFixture
    ) -> None:
        # An issue's position counts within its volume, so it means nothing
        # across the magazine. A magazine whose numbering restarts each volume
        # would otherwise show the cover of issue 12 of the old volume rather
        # than issue 1 of the new one.
        periodical = Periodical(title="Example Science Monthly")
        older = PeriodicalVolume(periodical=periodical, label="2025", position=2025)
        newer = PeriodicalVolume(periodical=periodical, label="2026", position=2026)
        db.session.add_all([periodical, older, newer])
        bibliographic = BibliographicData(data_source_name=DataSource.GUTENBERG)

        def issue(volume: PeriodicalVolume, position: float) -> Edition:
            edition = db.edition()
            edition.cover = Resource(
                url=f"http://example.com/{volume.label}-{position}"
            )
            edition.set_periodical(periodical, volume, issue_position=position)
            return edition

        last_of_the_old_volume = issue(older, 12)
        first_of_the_new_volume = issue(newer, 1)
        db.session.flush()

        bibliographic._refresh_periodical_cover(
            db.session, periodical, last_of_the_old_volume
        )
        assert periodical.cover_id == first_of_the_new_volume.cover_id

    def test_apply_query_count_does_not_grow_with_the_periodical(
        self,
        db: DatabaseTransactionFixture,
        periodical_files_fixture: PeriodicalFilesFixture,
    ) -> None:
        # Each issue is applied on its own, so what matters is that the cost
        # of one issue stays the same however many issues the magazine already
        # has. Measuring one import against another, rather than against a
        # fixed number, keeps this from breaking every time an unrelated query
        # moves.
        def import_one_issue(urn: str) -> int:
            bibliographic = _issue_from_feed(
                periodical_files_fixture, "magazine_with_volume.json"
            )
            bibliographic.primary_identifier_data = IdentifierData.parse_urn(urn)
            edition, _ = bibliographic.edition(db.session)
            db.session.flush()
            db.session.expire_all()
            with db.record_statements() as statements:
                bibliographic.apply(db.session, edition, None)
                db.session.flush()
            return len(statements)

        # Warm up, so the first import's one-off work -- creating the
        # periodical, the volume and the data source -- is not counted.
        import_one_issue("urn:uuid:00000000-0000-4000-8000-000000000000")

        with_one_issue = import_one_issue(
            "urn:uuid:00000000-0000-4000-8000-000000000001"
        )
        for i in range(2, 12):
            import_one_issue(f"urn:uuid:00000000-0000-4000-8000-{i:012d}")
        with_twelve_issues = import_one_issue(
            "urn:uuid:00000000-0000-4000-8000-0000000000ff"
        )

        assert with_twelve_issues == with_one_issue
