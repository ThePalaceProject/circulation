from __future__ import annotations

import re
import urllib.parse
from collections.abc import Mapping, Sequence
from typing import cast

from pymarc import Field, Indicators, Leader, Record, Subfield

from palace.util.datetime_helpers import utc_now
from palace.util.log import LoggerMixin

from palace.manager.core.classifier import Classifier
from palace.manager.sqlalchemy.model.edition import Edition
from palace.manager.sqlalchemy.model.identifier import Identifier
from palace.manager.sqlalchemy.model.licensing import DeliveryMechanism, LicensePool
from palace.manager.sqlalchemy.model.resource import Representation
from palace.manager.sqlalchemy.model.work import Work
from palace.manager.util.languages import LanguageCodes


class Annotator(LoggerMixin):
    """The Annotator knows how to add information about a Work to
    a MARC record."""

    # From https://www.loc.gov/standards/valuelist/marctarget.html
    AUDIENCE_SOURCE = "marctarget"
    AUDIENCE_TERMS: Mapping[str, str] = {
        Classifier.AUDIENCE_CHILDREN: "Juvenile",
        Classifier.AUDIENCE_YOUNG_ADULT: "Adolescent",
        Classifier.AUDIENCE_ADULTS_ONLY: "Adult",
        Classifier.AUDIENCE_ADULT: "General",
    }

    # TODO: Add remaining formats. Maybe there's a better place to
    # store this so it's easier to keep up-to-date.
    # There doesn't seem to be any particular vocabulary for this.
    FORMAT_TERMS: Mapping[tuple[str | None, str | None], str] = {
        (Representation.EPUB_MEDIA_TYPE, DeliveryMechanism.NO_DRM): "EPUB eBook",
        (
            Representation.EPUB_MEDIA_TYPE,
            DeliveryMechanism.ADOBE_DRM,
        ): "Adobe EPUB eBook",
        (Representation.PDF_MEDIA_TYPE, DeliveryMechanism.NO_DRM): "PDF eBook",
        (Representation.PDF_MEDIA_TYPE, DeliveryMechanism.ADOBE_DRM): "Adobe PDF eBook",
    }

    # Field 007 for a sound recording that is accessed remotely.
    # See https://www.loc.gov/marc/bibliographic/bd007s.html
    #   00 s = sound recording
    #   01 r = remote
    #   02 undefined
    #   03 n = speed not applicable
    #   04 u = playback channels unknown
    #   05-11 n = not applicable (groove, dimensions, tape width, tape
    #     configuration, kind of disc, kind of material, kind of cutting)
    #   12 e = digital recording
    #   13 u = capture and storage technique unknown
    _007_SOUND_RECORDING = "sr nu" + "n" * 7 + "eu"

    # Field 008/18-34 for a sound recording (Leader/06 = i).
    # See https://www.loc.gov/marc/bibliographic/bd008m.html
    #   18-19 nn = form of composition not applicable
    #   20 n = format of music not applicable
    #   21 n = music parts not applicable
    #   22 blank = target audience unknown or not specified
    #   23 o = online
    #   24-29 blank = no accompanying matter
    #   30-31 || = literary text not coded
    #   32 undefined
    #   33 n = transposition and arrangement not applicable
    #   34 undefined
    # TODO: Code 30-31 for fiction and nonfiction (for example, "f" for fiction).
    #   Check that Work.fiction is reliable enough first.
    _008_18_34_SOUND_RECORDING = "nnnn o" + " " * 6 + "|| n "

    @classmethod
    def marc_record(
        cls, work: Work, isbn_identifier: Identifier | None, license_pool: LicensePool
    ) -> Record:
        edition = license_pool.presentation_edition
        identifier = license_pool.identifier

        record = cls._record(cls.leader(is_audio=cls._is_audio(edition)))
        cls.add_control_fields(record, identifier, license_pool, edition)
        cls.add_isbn(record, isbn_identifier)

        # TODO: The 240 and 130 fields are for translated works, so they can be grouped even
        #  though they have different titles. We do not group editions of the same work in
        #  different languages, so we can't use those yet.

        if edition is not None:
            cls.add_title(record, edition)
            cls.add_contributors(record, edition)
            cls.add_publisher(record, edition)
            cls.add_physical_description(record, edition)
            cls.add_series(record, edition)
        cls.add_form_subject(record, edition)
        cls.add_distributor(record, license_pool)
        cls.add_summary(record, work)
        cls.add_genres(record, work)

        # Normalize record should always be called after all additions to the
        # record have been completed.
        cls._normalize_record(record)
        return record

    @classmethod
    def _normalize_record(cls, record: Record) -> None:
        """Make any necessary adjustments to the record.

        This method is the place to add record updates that depend on
        information from the MARC record itself.
        """

        # Set the `245` first indicator to "1", if a Main Entry (`1xx`) is present.
        # Otherwise, set it to "0".
        # See: https://www.loc.gov/marc/bibliographic/bd245.html
        _245_fields = record.get_fields("245")
        is_1xx_present = any(
            field
            for field in record.fields
            if field.tag.startswith("1") and len(field.tag) == 3
        )
        _245_first_indicator = "1" if is_1xx_present else "0"
        for field_245 in _245_fields:
            field_245.indicator1 = _245_first_indicator

    @classmethod
    def library_marc_record(
        cls,
        record: Record,
        identifier: Identifier,
        base_url: str,
        library_short_name: str,
        web_client_urls: Sequence[str],
        organization_code: str | None,
        include_summary: bool,
        include_genres: bool,
        delta: bool,
    ) -> Record:
        record = cls._copy_record(record)

        if organization_code:
            cls.add_marc_organization_code(record, organization_code)

        fields_to_remove = []

        if not include_summary:
            fields_to_remove.append("520")

        if not include_genres:
            fields_to_remove.append("650")

        if fields_to_remove:
            record.remove_fields(*fields_to_remove)

        cls.add_web_client_urls(
            record,
            identifier,
            library_short_name,
            base_url,
            web_client_urls,
        )

        if delta:
            cls.set_revised(record)

        return record

    @classmethod
    def _record(cls, leader: str | Leader | None = None) -> Record:
        leader = leader or cls.leader()
        # pymarc's ``Record.leader`` is a ``Leader``, but its ``Record(leader=...)``
        # constructor is typed to accept only ``str`` even though it accepts a
        # ``Leader`` at runtime. Cast to bridge that upstream type asymmetry.
        # TODO: Drop this cast once the fix is released upstream:
        #   https://gitlab.com/pymarc/pymarc/-/merge_requests/229
        return Record(leader=cast(str, leader), force_utf8=True)

    @classmethod
    def _copy_record(cls, record: Record) -> Record:
        copied = cls._record(record.leader)
        copied.add_field(*record.get_fields())
        return copied

    @classmethod
    def set_revised(cls, record: Record, revised: bool = True) -> Record:
        record.leader.record_status = "c" if revised else "n"
        return record

    @classmethod
    def leader(cls, revised: bool = False, is_audio: bool = False) -> str:
        """Build the record leader.

        See https://www.loc.gov/marc/bibliographic/bdleader.html

        :param revised: True if the record is corrected or revised.
        :param is_audio: True if the record is for an audiobook.
        :return: The 24 character leader.
        """
        # The record length is automatically updated once fields are added.
        initial_record_length = "00000"

        if revised:
            record_status = "c"  # Corrected or revised
        else:
            record_status = "n"  # New record

        # 06 Type of record: an electronic resource is coded for its content.
        # i = nonmusical sound recording for audiobooks, a = language material
        # for everything else. Field 008/18-34 must use the matching layout.
        record_type = "i" if is_audio else "a"
        bibliographic_level = "m"  # Monograph/item

        leader = (
            initial_record_length + record_status + record_type + bibliographic_level
        )
        # Additional information about the record that's always the same.
        leader += "  2200000   4500"
        return leader

    @classmethod
    def add_control_fields(
        cls,
        record: Record,
        identifier: Identifier,
        pool: LicensePool,
        edition: Edition | None,
    ) -> None:
        # Unique identifier for this record.
        record.add_field(Field(tag="001", data=identifier.urn))

        # Field 003 (MARC organization code) is library-specific, so it's added separately.

        record.add_field(Field(tag="005", data=utc_now().strftime("%Y%m%d%H%M%S.0")))

        is_audio = cls._is_audio(edition)

        # Field 006: m = computer file, o = online, and the type of computer
        # file is h = sound for audiobooks or d = document for everything else.
        # See https://www.loc.gov/marc/bibliographic/bd006.html
        # Refer to the corresponding positions (18-34) in field 008 for descriptions
        # of field 006 character positions 01-17.
        # See https://www.loc.gov/marc/bibliographic/bd008c.html
        _006_00_00_form_of_material = "m"
        _006_06_06_form_of_item = "o"
        _006_09_09_type_of_computer_file = "h" if is_audio else "d"
        _006_field = (
            _006_00_00_form_of_material
            + " " * 5
            + _006_06_06_form_of_item
            + " " * 2
            + _006_09_09_type_of_computer_file
            + " " * 8
        )
        # If the length is not correct, then this is a programming error.
        assert len(_006_field) == 18
        record.add_field(Field(tag="006", data=_006_field))

        # Field 007 for the electronic resource. Audiobooks also get a second
        # 007 for the sound recording.
        # See https://www.loc.gov/marc/bibliographic/bd007c.html
        # See https://www.loc.gov/marc/bibliographic/bd007s.html
        record.add_field(
            Field(tag="007", data=cls._007_electronic_resource(pool, is_audio))
        )
        if is_audio:
            record.add_field(Field(tag="007", data=cls._007_SOUND_RECORDING))

        # Field 008 (fixed-length data elements):
        # 00-05 Date entered on file
        data = utc_now().strftime("%y%m%d")
        # 06 Type of date / Publication status, 07-10 Date 1
        publication_date = (edition.issued or edition.published) if edition else None
        if publication_date:
            date_type = "s"  # single known date
            # Not using strftime because some years are pre-1900.
            date_value = "%04i" % publication_date.year
        else:
            date_type = "n"  # dates unknown
            date_value = "    "
        data += date_type + date_value
        # 11-14 Date 2
        data += "    "
        # 15-17 Place of publication
        # TODO: Start tracking place of publication when available. Since we don't have
        # this yet, assume everything was published in the US.
        data += "xxu"
        # 18-34 use the layout that matches Leader/06. Audiobooks use the
        # Music layout, and everything else uses the Books layout.
        # See https://www.loc.gov/marc/bibliographic/bd008b.html
        if is_audio:
            data += cls._008_18_34_SOUND_RECORDING
        else:
            # 18-22 (multiple fields)
            data += "     "
            # 23 Form of item
            data += "o"  # "o" = Online
            # 24-28 (multiple fields)
            data += "     "
            # 29-34 Conference publication, Festschrift, Index, (undefined), Literary Form, Biography
            # These should all (except the undefined position) be '|' for "No attempt to code".
            data += "||| ||"
        # 35-37 Language
        language = "eng"
        if edition and edition.language:
            lang_code = LanguageCodes.string_to_alpha_3(edition.language)
            if lang_code is not None:
                language = lang_code
        data += language
        # 38 Modified record
        data += " "
        # 39 Cataloging source
        data += "d"
        record.add_field(Field(tag="008", data=data))

    @staticmethod
    def _is_audio(edition: Edition | None) -> bool:
        """Return True if the edition is an audiobook."""
        return edition is not None and edition.medium == Edition.AUDIO_MEDIUM

    @classmethod
    def _007_electronic_resource(cls, pool: LicensePool, is_audio: bool) -> str:
        """Build the field 007 data for a remote electronic resource.

        See https://www.loc.gov/marc/bibliographic/bd007c.html

        :param pool: The license pool, used to count the file formats.
        :param is_audio: True if the resource is an audiobook.
        :return: The 14 character field 007 data.
        """
        # 03 Color: n = not applicable for audio, c = multicolored for
        # everything else.
        # 05 Sound: a = sound for audio, blank = no sound for everything else.
        # 06-08 Image bit depth: nnn = not applicable for audio, --- = unknown
        # for everything else.
        color = "n" if is_audio else "c"
        sound = "a" if is_audio else " "
        bit_depth = "nnn" if is_audio else "---"

        # 09 File formats: a = one format, m = multiple formats.
        file_formats = "a" if len(pool.available_delivery_mechanisms) == 1 else "m"

        data = "cr " + color + "n" + sound + bit_depth + file_formats + "nuuu"
        # If the length is not correct, then this is a programming error.
        assert len(data) == 14
        return data

    @classmethod
    def add_marc_organization_code(cls, record: Record, marc_org: str) -> None:
        record.add_field(Field(tag="003", data=marc_org))

    @classmethod
    def add_isbn(cls, record: Record, identifier: Identifier | None) -> None:
        # Add the ISBN if we have one.
        if identifier and identifier.identifier:
            record.add_field(
                Field(
                    tag="020",
                    indicators=Indicators(" ", " "),
                    subfields=[
                        Subfield(code="a", value=identifier.identifier),
                    ],
                )
            )

    @classmethod
    def add_title(cls, record: Record, edition: Edition) -> None:
        # Non-filing characters are used to indicate when the beginning of a title
        # should not be used in sorting. This code tries to identify them by comparing
        # the title and the sort_title.
        non_filing_characters = 0
        if (
            edition.title != edition.sort_title
            and edition.sort_title is not None
            and ("," in edition.sort_title)
        ):
            stemmed = edition.sort_title[: edition.sort_title.rindex(",")]
            if edition.title is None:
                cls.logger().warning(
                    "Edition %s has a sort title, but no title.", edition.id
                )
                non_filing_characters = 0
            else:
                non_filing_characters = edition.title.index(stemmed)
                # MARC only supports up to 9 non-filing characters, but if we got more
                # something is probably wrong anyway.
                if non_filing_characters > 9:
                    cls.logger().warning(
                        "Edition %s has %s non-filing characters, but MARC only supports up to 9.",
                        edition.id,
                        non_filing_characters,
                    )
                    non_filing_characters = 0

        subfields = [Subfield("a", str(edition.title or ""))]
        if edition.subtitle:
            subfields += [Subfield("b", str(edition.subtitle))]
        if edition.author:
            subfields += [Subfield("c", str(edition.author))]
        # NB: The `245` first indicator is set to "0" here, but is normalized
        # to its correct value in `cls._normalize_record`.
        record.add_field(
            Field(
                tag="245",
                indicators=Indicators("0", str(non_filing_characters)),
                subfields=subfields,
            )
        )

    @classmethod
    def add_contributors(cls, record: Record, edition: Edition) -> None:
        """Create contributor fields for this edition.

        TODO: Use canonical names from LoC.
        """
        # If there's one author, use the 100 field.
        if edition.sort_author and len(edition.contributions) == 1:
            record.add_field(
                Field(
                    tag="100",
                    indicators=Indicators("1", " "),
                    subfields=[
                        Subfield("a", str(edition.sort_author)),
                    ],
                )
            )

        if len(edition.contributions) > 1:
            for contribution in edition.contributions:
                contributor = contribution.contributor
                if contributor.sort_name and contribution.role:
                    record.add_field(
                        Field(
                            tag="700",
                            indicators=Indicators("1", " "),
                            subfields=[
                                Subfield("a", str(contributor.sort_name)),
                                Subfield("e", contribution.role),
                            ],
                        )
                    )

    @classmethod
    def add_publisher(cls, record: Record, edition: Edition) -> None:
        if edition.publisher:
            publication_date = edition.issued or edition.published
            year = ""
            if publication_date:
                year = str(publication_date.year)
            record.add_field(
                Field(
                    tag="264",
                    indicators=Indicators(" ", "1"),
                    subfields=[
                        Subfield("a", "[Place of publication not identified]"),
                        Subfield("b", str(edition.publisher or "")),
                        Subfield("c", year),
                    ],
                )
            )

    @classmethod
    def add_distributor(cls, record: Record, pool: LicensePool) -> None:
        # Distributor
        record.add_field(
            Field(
                tag="264",
                indicators=Indicators(" ", "2"),
                subfields=[Subfield("b", str(pool.data_source.name))],
            )
        )

    @classmethod
    def add_physical_description(cls, record: Record, edition: Edition) -> None:
        # These 3xx fields are for a physical description of the item.
        if edition.medium == Edition.BOOK_MEDIUM:
            record.add_field(
                Field(
                    tag="300",
                    indicators=Indicators(" ", " "),
                    subfields=[
                        Subfield("a", "1 online resource"),
                    ],
                )
            )

            record.add_field(
                Field(
                    tag="336",
                    indicators=Indicators(" ", " "),
                    subfields=[
                        Subfield("a", "text"),
                        Subfield("b", "txt"),
                        Subfield("2", "rdacontent"),
                    ],
                )
            )
        elif cls._is_audio(edition):
            record.add_field(
                Field(
                    tag="300",
                    indicators=Indicators(" ", " "),
                    subfields=[
                        Subfield("a", "1 sound file"),
                        Subfield("b", "digital"),
                    ],
                )
            )

            record.add_field(
                Field(
                    tag="336",
                    indicators=Indicators(" ", " "),
                    subfields=[
                        Subfield("a", "spoken word"),
                        Subfield("b", "spw"),
                        Subfield("2", "rdacontent"),
                    ],
                )
            )

        record.add_field(
            Field(
                tag="337",
                indicators=Indicators(" ", " "),
                subfields=[
                    Subfield("a", "computer"),
                    Subfield("b", "c"),
                    Subfield("2", "rdamedia"),
                ],
            )
        )

        record.add_field(
            Field(
                tag="338",
                indicators=Indicators(" ", " "),
                subfields=[
                    Subfield("a", "online resource"),
                    Subfield("b", "cr"),
                    Subfield("2", "rdacarrier"),
                ],
            )
        )

        file_type = None
        if edition.medium == Edition.BOOK_MEDIUM:
            file_type = "text file"
        elif cls._is_audio(edition):
            file_type = "audio file"
        if file_type:
            record.add_field(
                Field(
                    tag="347",
                    indicators=Indicators(" ", " "),
                    subfields=[
                        Subfield("a", file_type),
                        Subfield("2", "rda"),
                    ],
                )
            )

    @classmethod
    def add_series(cls, record: Record, edition: Edition) -> None:
        if edition.series:
            subfields = [Subfield("a", str(edition.series))]
            if edition.series_position:
                subfields.extend([Subfield("v", str(edition.series_position))])
            record.add_field(
                Field(
                    tag="490",
                    indicators=Indicators("0", " "),
                    subfields=subfields,
                )
            )

    @classmethod
    def add_summary(cls, record: Record, work: Work) -> None:
        summary = work.summary_text
        if summary:
            stripped = re.sub("<[^>]+?>", " ", summary)
            record.add_field(
                Field(
                    tag="520",
                    indicators=Indicators(" ", " "),
                    subfields=[Subfield("a", stripped)],
                )
            )

    @classmethod
    def add_genres(cls, record: Record, work: Work) -> None:
        """Create subject fields for this work."""
        genres = work.genres

        for genre in genres:
            record.add_field(
                Field(
                    tag="650",
                    indicators=Indicators("0", "7"),
                    subfields=[
                        Subfield("a", genre.name),
                        Subfield("2", "Library Simplified"),
                    ],
                )
            )

    @classmethod
    def add_form_subject(cls, record: Record, edition: Edition | None) -> None:
        """Add a general LCSH form subject for the kind of electronic resource.

        Audiobooks get "Audiobooks." (sh93004333). Everything else gets
        "Electronic books." (sh93007047).

        See https://www.loc.gov/marc/bibliographic/bd655.html
        See https://id.loc.gov/authorities/subjects/sh93004333
        See https://id.loc.gov/authorities/subjects/sh93007047

        :param record: The record to add the field to.
        :param edition: The edition, used to tell audiobooks from ebooks.
        """
        term = "Audiobooks." if cls._is_audio(edition) else "Electronic books."
        record.add_field(
            Field(
                tag="655",
                indicators=Indicators(" ", "0"),
                subfields=[
                    Subfield("a", term),
                ],
            )
        )

    @classmethod
    def add_web_client_urls(
        cls,
        record: Record,
        identifier: Identifier,
        library_short_name: str,
        base_url: str,
        web_client_urls: Sequence[str],
    ) -> None:
        qualified_identifier = urllib.parse.quote(
            f"{identifier.type}/{identifier.identifier}", safe=""
        )
        link = "{}/{}/works/{}".format(
            base_url,
            library_short_name,
            qualified_identifier,
        )
        encoded_link = urllib.parse.quote(link, safe="")

        for web_client_base_url in web_client_urls:
            url = f"{web_client_base_url}/book/{encoded_link}"
            record.add_field(
                Field(
                    tag="856",
                    indicators=Indicators("4", "0"),
                    subfields=[Subfield(code="u", value=url)],
                )
            )
