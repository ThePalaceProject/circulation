# DataSourceConstants, EditionConstants, IdentifierConstants, LinkRelations,
# MediaTypes

import datetime
import re
from collections import OrderedDict
from enum import Enum
from typing import Final

from bidict import frozenbidict

from palace.manager.util.permanent_work_id import (
    BOOK_GROUPING_CATEGORY,
    PERIODICAL_GROUPING_CATEGORY,
    periodical_grouping_category,
)


class DataSourceConstants:
    GUTENBERG = "Gutenberg"
    OVERDRIVE = "Overdrive"
    PROJECT_GITENBERG = "Project GITenberg"
    STANDARD_EBOOKS = "Standard Ebooks"
    UNGLUE_IT = "unglue.it"
    BIBLIOTHECA = "Bibliotheca"
    OCLC = "OCLC Classify"
    OCLC_LINKED_DATA = "OCLC Linked Data"
    AMAZON = "Amazon"
    XID = "WorldCat xID"
    BOUNDLESS = "Boundless"
    WEB = "Web"
    OPEN_LIBRARY = "Open Library"
    CONTENT_CAFE = "Content Cafe"
    VIAF = "VIAF"
    GUTENBERG_COVER_GENERATOR = "Gutenberg Illustrated"
    GUTENBERG_EPUB_GENERATOR = "Project Gutenberg EPUB Generator"
    METADATA_WRANGLER = "Library Simplified metadata wrangler"
    MANUAL = "Manual intervention"
    NOVELIST = "NoveList Select"
    NYT = "New York Times"
    NYPL_SHADOWCAT = "NYPL Shadowcat"
    LIBRARY_STAFF = "Library staff"
    ADOBE = "Adobe DRM"
    PLYMPTON = "Plympton"
    ELIB = "eLiburutegia"
    OA_CONTENT_SERVER = "Library Simplified Open Access Content Server"
    PRESENTATION_EDITION = "Presentation edition generator"
    INTERNAL_PROCESSING = "Library Simplified Internal Process"
    FEEDBOOKS = "FeedBooks"
    BIBBLIO = "Bibblio"
    PROQUEST = "ProQuest"

    DEPRECATED_NAMES: frozenbidict[str, str] = frozenbidict({})

    # When we're generating the presentation edition for a
    # LicensePool, editions are processed based on their data source,
    # in the following order:
    #
    # [all other sources] < [metadata wrangler] < [source of the license pool]
    # < [library staff] < [manual intervention]
    #
    # This list keeps track of the portion of that ordering that's
    # higher priority than the source of the license pool.
    #
    # "LIBRARY_STAFF" comes from the Admin Interface.
    # "MANUAL" is not currently used, but will give the option of putting in
    # software engineer-created system overrides.
    PRESENTATION_EDITION_PRIORITY = [LIBRARY_STAFF, MANUAL]

    # When we're finding the cover image for a book, images from these
    # sources are given priority, in the following order:
    #
    # [Open Library] < [Project Gutenberg] < [Gutenberg cover
    # generator] < [all other data sources] < [metadata wrangler] <
    # [the presentation edition priority sources]
    #
    # This list keeps track of the portion of that ordering that's
    # higher priority than the source of the license pool.
    COVER_IMAGE_PRIORITY = [METADATA_WRANGLER] + PRESENTATION_EDITION_PRIORITY


class EditionConstants:
    ALL_MEDIUM = object()
    BOOK_MEDIUM = "Book"
    PERIODICAL_MEDIUM = "Periodical"
    AUDIO_MEDIUM = "Audio"
    MUSIC_MEDIUM = "Music"
    VIDEO_MEDIUM = "Video"
    IMAGE_MEDIUM = "Image"
    COURSEWARE_MEDIUM = "Courseware"

    # These are all media known to the system.
    KNOWN_MEDIA = (
        BOOK_MEDIUM,
        PERIODICAL_MEDIUM,
        AUDIO_MEDIUM,
        MUSIC_MEDIUM,
        VIDEO_MEDIUM,
        IMAGE_MEDIUM,
        COURSEWARE_MEDIUM,
    )

    # The media a patron can be offered, and the media restriction on the
    # WorkList that stands for a library's whole collection, its one reader.
    #
    # Periodical issues are here whatever PALACE_PERIODICALS_ENABLED says.
    # That WorkList is searched, never queried against the database, and
    # Filter.universal_base_filter takes periodicals out of every search while
    # the setting is off. The setting is sitewide, so turning it on puts
    # issues into every library's top-level search at once, whether or not a
    # library offers the Periodicals entry point and whether or not the
    # clients its patrons use can open an issue.
    FULFILLABLE_MEDIA = (BOOK_MEDIUM, PERIODICAL_MEDIUM, AUDIO_MEDIUM)

    medium_to_additional_type = {
        BOOK_MEDIUM: "http://schema.org/EBook",
        AUDIO_MEDIUM: "http://bib.schema.org/Audiobook",
        PERIODICAL_MEDIUM: "http://schema.org/PublicationIssue",
        MUSIC_MEDIUM: "http://schema.org/MusicRecording",
        VIDEO_MEDIUM: "http://schema.org/VideoObject",
        IMAGE_MEDIUM: "http://schema.org/ImageObject",
        COURSEWARE_MEDIUM: "http://schema.org/Course",
    }

    additional_type_to_medium = {}
    for k, v in list(medium_to_additional_type.items()):
        additional_type_to_medium[v] = k

    additional_type_to_medium["http://schema.org/Book"] = BOOK_MEDIUM
    additional_type_to_medium["http://schema.org/Audiobook"] = AUDIO_MEDIUM

    # Map the medium constants to the strings used when generating
    # permanent work IDs.
    medium_for_permanent_work_id = {
        BOOK_MEDIUM: BOOK_GROUPING_CATEGORY,
        AUDIO_MEDIUM: BOOK_GROUPING_CATEGORY,
        MUSIC_MEDIUM: "music",
        PERIODICAL_MEDIUM: PERIODICAL_GROUPING_CATEGORY,
        VIDEO_MEDIUM: "movie",
        IMAGE_MEDIUM: "image",
        COURSEWARE_MEDIUM: "courseware",
    }

    @classmethod
    def grouping_category_for_permanent_work_id(
        cls,
        medium: str | None,
        published: datetime.date | None = None,
        issue_position: int | float | None = None,
        volume: str | None = None,
    ) -> str | None:
        """Work out the third ingredient of a permanent work ID: what kind of
        thing this is.

        Title and author make up the other two. For most media the answer is
        just the medium, looked up in :attr:`medium_for_permanent_work_id`. One
        issue of a periodical also needs to say which issue it is, or every
        issue of a periodical ends up with the same permanent work ID and the
        whole run collapses into a single Work.

        :param medium: The medium of the item, one of the ``*_MEDIUM``
            constants.
        :param published: The date the item was published. Only used for
            periodicals.
        :param issue_position: Where this issue sorts within its volume. Only
            used for periodicals.
        :param volume: A stable name for the volume this issue belongs to.
            Only used for periodicals.
        :return: A grouping category, or None if we don't know the medium.
        """
        if not medium:
            return None
        category = cls.medium_for_permanent_work_id.get(medium)
        if category == PERIODICAL_GROUPING_CATEGORY:
            return periodical_grouping_category(
                published=published,
                issue_position=issue_position,
                volume=volume,
            )
        return category


class IdentifierConstants:
    # Common types of identifiers.
    OVERDRIVE_ID = "Overdrive ID"
    BIBLIOTHECA_ID = "Bibliotheca ID"
    GUTENBERG_ID = "Gutenberg ID"
    AXIS_360_ID = "Axis 360 ID"
    ELIB_ID = "eLiburutegia ID"
    ASIN = "ASIN"
    ISBN = "ISBN"
    ISSN = "ISSN"
    NOVELIST_ID = "NoveList ID"
    OCLC_WORK = "OCLC Work ID"
    OCLC_NUMBER = "OCLC Number"
    OPEN_LIBRARY_ID = "OLID"
    BIBLIOCOMMONS_ID = "Bibliocommons ID"
    URI = "URI"
    DOI = "DOI"
    UPC = "UPC"
    BIBBLIO_CONTENT_ITEM_ID = "Bibblio Content Item ID"
    SUDOC_CALL_NUMBER = "SuDoc Call Number"
    PROQUEST_ID = "ProQuest Doc ID"

    DEPRECATED_NAMES: frozenbidict[str, str] = frozenbidict()

    LICENSE_PROVIDING_IDENTIFIER_TYPES = [
        BIBLIOTHECA_ID,
        OVERDRIVE_ID,
        AXIS_360_ID,
        GUTENBERG_ID,
        ELIB_ID,
        SUDOC_CALL_NUMBER,
    ]

    URN_SCHEME_PREFIX = "urn:librarysimplified.org/terms/id/"
    ISBN_URN_SCHEME_PREFIX = "urn:isbn:"
    ISSN_URN_SCHEME_PREFIX = "urn:issn:"
    GUTENBERG_URN_SCHEME_PREFIX = "http://www.gutenberg.org/ebooks/"
    GUTENBERG_URN_SCHEME_RE = re.compile(GUTENBERG_URN_SCHEME_PREFIX + "([0-9]+)")
    OTHER_URN_SCHEME_PREFIX = "urn:"

    IDEAL_COVER_ASPECT_RATIO = 2.0 / 3
    IDEAL_IMAGE_HEIGHT = 240
    IDEAL_IMAGE_WIDTH = 160


class IdentifierType(Enum):
    """Enumeration of all available identifier types."""

    OVERDRIVE_ID = IdentifierConstants.OVERDRIVE_ID
    BIBLIOTHECA_ID = IdentifierConstants.BIBLIOTHECA_ID
    GUTENBERG_ID = IdentifierConstants.GUTENBERG_ID
    AXIS_360_ID = IdentifierConstants.AXIS_360_ID
    ELIB_ID = IdentifierConstants.ELIB_ID
    ASIN = IdentifierConstants.ASIN
    ISBN = IdentifierConstants.ISBN
    ISSN = IdentifierConstants.ISSN
    NOVELIST_ID = IdentifierConstants.NOVELIST_ID
    OCLC_WORK = IdentifierConstants.OCLC_WORK
    OCLC_NUMBER = IdentifierConstants.OCLC_NUMBER
    OPEN_LIBRARY_ID = IdentifierConstants.OPEN_LIBRARY_ID
    BIBLIOCOMMONS_ID = IdentifierConstants.BIBLIOCOMMONS_ID
    URI = IdentifierConstants.URI
    DOI = IdentifierConstants.DOI
    UPC = IdentifierConstants.UPC
    BIBBLIO_CONTENT_ITEM_ID = IdentifierConstants.BIBBLIO_CONTENT_ITEM_ID
    SUDOC_CALL_NUMBER = IdentifierConstants.SUDOC_CALL_NUMBER
    PROQUEST_ID = IdentifierConstants.PROQUEST_ID


class LinkRelations:
    # Some common link relations.
    CANONICAL = "canonical"
    GENERIC_OPDS_ACQUISITION = "http://opds-spec.org/acquisition"
    OPEN_ACCESS_DOWNLOAD = "http://opds-spec.org/acquisition/open-access"
    IMAGE = "http://opds-spec.org/image"
    THUMBNAIL_IMAGE = "http://opds-spec.org/image/thumbnail"
    SAMPLE = "http://opds-spec.org/acquisition/sample"
    ILLUSTRATION = "http://librarysimplified.org/terms/rel/illustration"
    REVIEW = "http://schema.org/Review"
    DESCRIPTION = "http://schema.org/description"
    SHORT_DESCRIPTION = "http://librarysimplified.org/terms/rel/short-description"
    AUTHOR = "http://schema.org/author"
    ALTERNATE = "alternate"
    FACET_REL = "http://opds-spec.org/facet"

    # The rel for a link we feed to clients for samples/previews.
    CLIENT_SAMPLE = "preview"

    # opds/opds2 auth token rel
    TOKEN_AUTH = "token_endpoint"

    # TODO: Is this the appropriate relation?
    DRM_ENCRYPTED_DOWNLOAD = "http://opds-spec.org/acquisition/"
    BORROW = "http://opds-spec.org/acquisition/borrow"

    TIME_TRACKING = "http://palaceproject.io/terms/timeTracking"
    DEVICE_REGISTRATION = "http://palaceproject.io/terms/deviceRegistration"

    CIRCULATION_ALLOWED = [
        OPEN_ACCESS_DOWNLOAD,
        DRM_ENCRYPTED_DOWNLOAD,
        BORROW,
        GENERIC_OPDS_ACQUISITION,
    ]
    BIBLIOGRAPHIC_ALLOWED = [
        CANONICAL,
        IMAGE,
        THUMBNAIL_IMAGE,
        ILLUSTRATION,
        REVIEW,
        DESCRIPTION,
        SHORT_DESCRIPTION,
        AUTHOR,
        ALTERNATE,
        SAMPLE,
    ]


class MediaTypes:
    EPUB_MEDIA_TYPE = "application/epub+zip"
    PDF_MEDIA_TYPE = "application/pdf"
    MOBI_MEDIA_TYPE = "application/x-mobipocket-ebook"
    AMAZON_KF8_MEDIA_TYPE = "application/x-mobi8-ebook"
    TEXT_XML_MEDIA_TYPE = "text/xml"
    TEXT_HTML_MEDIA_TYPE = "text/html"
    APPLICATION_XML_MEDIA_TYPE = "application/xml"
    APPLICATION_JSON_MEDIA_TYPE = "application/json"
    JPEG_MEDIA_TYPE = "image/jpeg"
    PNG_MEDIA_TYPE = "image/png"
    GIF_MEDIA_TYPE = "image/gif"
    SVG_MEDIA_TYPE = "image/svg+xml"
    MP3_MEDIA_TYPE = "audio/mpeg"
    MP4_MEDIA_TYPE = "video/mp4"
    WMV_MEDIA_TYPE = "video/x-ms-wmv"
    SCORM_MEDIA_TYPE = "application/vnd.librarysimplified.scorm+zip"
    ZIP_MEDIA_TYPE = "application/zip"
    OCTET_STREAM_MEDIA_TYPE = "application/octet-stream"
    TEXT_PLAIN = "text/plain"
    AUDIOBOOK_MANIFEST_MEDIA_TYPE = "application/audiobook+json"
    AUDIOBOOK_PACKAGE_MEDIA_TYPE = "application/audiobook+zip"
    AUDIOBOOK_PACKAGE_LCP_MEDIA_TYPE = "application/audiobook+lcp"
    MARC_MEDIA_TYPE = "application/marc"

    # To distinguish internally between Overdrive's audiobook and
    # (hopefully future) ebook manifests, we invent values for the
    # 'profile' parameter.
    OVERDRIVE_MANIFEST_MEDIA_TYPE = "application/vnd.overdrive.circulation.api+json"
    OVERDRIVE_AUDIOBOOK_MANIFEST_MEDIA_TYPE = (
        OVERDRIVE_MANIFEST_MEDIA_TYPE + ";profile=audiobook"
    )
    OVERDRIVE_EBOOK_MANIFEST_MEDIA_TYPE = (
        OVERDRIVE_MANIFEST_MEDIA_TYPE + ";profile=ebook"
    )

    AUDIOBOOK_MEDIA_TYPES = [
        OVERDRIVE_AUDIOBOOK_MANIFEST_MEDIA_TYPE,
        AUDIOBOOK_MANIFEST_MEDIA_TYPE,
        AUDIOBOOK_PACKAGE_MEDIA_TYPE,
        AUDIOBOOK_PACKAGE_LCP_MEDIA_TYPE,
        MP3_MEDIA_TYPE,
    ]

    BOOK_MEDIA_TYPES = [
        EPUB_MEDIA_TYPE,
        PDF_MEDIA_TYPE,
        MOBI_MEDIA_TYPE,
        AMAZON_KF8_MEDIA_TYPE,
    ]

    # The media types we take an issue of a periodical in: the whole issue
    # as one PDF, and a web reader. A book comes as a PDF too, so this and
    # BOOK_MEDIA_TYPES share that entry. The web reader is stored under the
    # streaming reader's own content type rather than this one; see
    # `DeliveryMechanism.STREAMING_TEXT_CONTENT_TYPE`.
    #
    # A feed also offers an issue as a manifest with a reading order
    # (application/webpub+json). It is left out because no client reads one:
    # storing it would put a format in the feed that every client hides.
    PERIODICAL_MEDIA_TYPES: Final[tuple[str, ...]] = (
        PDF_MEDIA_TYPE,
        TEXT_HTML_MEDIA_TYPE,
    )

    # These media types are in the order we would prefer to use them.
    # e.g. all else being equal, we would prefer a PNG to a JPEG.
    IMAGE_MEDIA_TYPES = [
        PNG_MEDIA_TYPE,
        JPEG_MEDIA_TYPE,
        GIF_MEDIA_TYPE,
        SVG_MEDIA_TYPE,
    ]

    # If an open access book is imported and not any of these media types,
    # then it won't show up in an OPDS feed.
    SUPPORTED_BOOK_MEDIA_TYPES = [
        EPUB_MEDIA_TYPE,
        PDF_MEDIA_TYPE,
        AUDIOBOOK_MANIFEST_MEDIA_TYPE,
    ]

    # Most of the time, if you believe a resource to be media type A,
    # but then you make a request and get media type B, then the
    # actual media type (B) takes precedence over what you thought it
    # was (A). These media types are the exceptions: they are so
    # generic that they don't tell you anything, so it's more useful
    # to stick with A.
    GENERIC_MEDIA_TYPES = [OCTET_STREAM_MEDIA_TYPE]

    FILE_EXTENSIONS = OrderedDict(
        [
            (EPUB_MEDIA_TYPE, "epub"),
            (MOBI_MEDIA_TYPE, "mobi"),
            (PDF_MEDIA_TYPE, "pdf"),
            (MP3_MEDIA_TYPE, "mp3"),
            (MP4_MEDIA_TYPE, "mp4"),
            (WMV_MEDIA_TYPE, "wmv"),
            (JPEG_MEDIA_TYPE, "jpg"),
            (PNG_MEDIA_TYPE, "png"),
            (SVG_MEDIA_TYPE, "svg"),
            (GIF_MEDIA_TYPE, "gif"),
            (ZIP_MEDIA_TYPE, "zip"),
            (TEXT_PLAIN, "txt"),
            (TEXT_HTML_MEDIA_TYPE, "html"),
            (APPLICATION_XML_MEDIA_TYPE, "xml"),
            (AUDIOBOOK_MANIFEST_MEDIA_TYPE, "audiobook-manifest"),
            (AUDIOBOOK_PACKAGE_MEDIA_TYPE, "audiobook"),
            (SCORM_MEDIA_TYPE, "zip"),
        ]
    )

    COMMON_EBOOK_EXTENSIONS = [".epub", ".pdf", ".audiobook"]
    COMMON_IMAGE_EXTENSIONS = [".jpg", ".jpeg", ".png", ".gif"]

    # Invert FILE_EXTENSIONS and add some extra guesses.
    MEDIA_TYPE_FOR_EXTENSION = {
        ".htm": TEXT_HTML_MEDIA_TYPE,
        ".jpeg": JPEG_MEDIA_TYPE,
    }

    for _media_type, _extension in list(FILE_EXTENSIONS.items()):
        _extension = "." + _extension
        if _extension not in MEDIA_TYPE_FOR_EXTENSION:
            # FILE_EXTENSIONS lists more common extensions first.  If
            # multiple media types have the same extension, the most
            # common media type will be used.
            MEDIA_TYPE_FOR_EXTENSION[_extension] = _media_type


class IntegrationConfigurationConstants:
    DEFAULT_LANE_PRIORITY_LEVEL = 5
