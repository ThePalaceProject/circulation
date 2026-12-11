from __future__ import annotations

import base64
import datetime
import json
from io import BytesIO
from typing import Any
from unittest.mock import MagicMock, create_autospec

import flask
import pytest
from Crypto.PublicKey.RSA import RsaKey, import_key
from PIL import Image
from werkzeug import Response
from werkzeug.datastructures import FileStorage, ImmutableMultiDict

from palace.manager.api.admin.controller.library_settings import (
    LibraryImportInfo,
    LibrarySettingsController,
)
from palace.manager.api.admin.exceptions import AdminNotAuthorized
from palace.manager.api.admin.problem_details import (
    INCOMPLETE_CONFIGURATION,
    INVALID_CONFIGURATION_OPTION,
    LIBRARY_SHORT_NAME_ALREADY_IN_USE,
    UNKNOWN_LANGUAGE,
)
from palace.manager.api.config import Configuration
from palace.manager.api.problem_details import LIBRARY_NOT_FOUND
from palace.manager.core.classifier import Classifier
from palace.manager.feed.facets.constants import FacetConstants
from palace.manager.integration.configuration.library import LibrarySettings
from palace.manager.sqlalchemy.model.admin import AdminRole
from palace.manager.sqlalchemy.model.announcements import (
    SETTING_NAME as ANNOUNCEMENTS_SETTING_NAME,
    Announcement,
    AnnouncementData,
)
from palace.manager.sqlalchemy.model.classification import Genre
from palace.manager.sqlalchemy.model.library import Library, LibraryLogo
from palace.manager.sqlalchemy.util import get_one
from palace.manager.util.problem_detail import ProblemDetail, ProblemDetailException
from tests.fixtures.announcements import AnnouncementFixture
from tests.fixtures.database import DatabaseTransactionFixture
from tests.fixtures.flask import FlaskAppFixture
from tests.fixtures.library import LibraryFixture


@pytest.fixture
def controller(db: DatabaseTransactionFixture) -> LibrarySettingsController:
    mock_manager = MagicMock()
    mock_manager._db = db.session
    return LibrarySettingsController(mock_manager)


class TestLibrarySettings:
    @pytest.fixture()
    def logo_properties(self) -> dict[str, Any]:
        image_data_raw = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x01\x03\x00\x00\x00%\xdbV\xca\x00\x00\x00\x06PLTE\xffM\x00\x01\x01\x01\x8e\x1e\xe5\x1b\x00\x00\x00\x01tRNS\xcc\xd24V\xfd\x00\x00\x00\nIDATx\x9cc`\x00\x00\x00\x02\x00\x01H\xaf\xa4q\x00\x00\x00\x00IEND\xaeB`\x82"
        image_data_b64_bytes = base64.b64encode(image_data_raw)
        image_data_b64_unicode = image_data_b64_bytes.decode("utf-8")
        data_url = "data:image/png;base64," + image_data_b64_unicode
        image = Image.open(BytesIO(image_data_raw))
        return {
            "raw_bytes": image_data_raw,
            "base64_bytes": image_data_b64_bytes,
            "base64_unicode": image_data_b64_unicode,
            "data_url": data_url,
            "image": image,
        }

    def library_form(
        self, library: Library, fields: dict[str, str | list[str]] | None = None
    ) -> ImmutableMultiDict[str, str]:
        fields = fields or {}
        defaults: dict[str, str | list[str]] = {
            "uuid": str(library.uuid),
            "name": "The New York Public Library",
            "short_name": str(library.short_name),
            "website": "https://library.library/",
            "help_email": "help@example.com",
            "default_notification_email": "email@example.com",
        }
        defaults.update(fields)

        form_data = []
        for k, v in defaults.items():
            if isinstance(v, list):
                for value in v:
                    form_data.append((k, value))
            else:
                form_data.append((k, v))

        form = ImmutableMultiDict(form_data)
        return form

    def import_library_payload(
        self,
        *,
        name: str = "Test Library",
        short_name: str = "lib",
        website_url: str = "https://library.example.com",
        patron_support_email: str = "support@example.com",
        large_collection_languages: list[str] | None = None,
        small_collection_languages: list[str] | None = None,
        facets_default_order: str = "added",
        enabled_entry_points: list[str] | None = None,
        description: str | None = None,
        featured_lane_size: int | None = None,
        facets_default_available: str | None = None,
        filtered_audiences: list[str] | None = None,
        filtered_categories: list[str] | None = None,
    ) -> dict[str, Any]:
        """Generate default JSON payload for library import tests.

        The optional settings are left out of the payload entirely unless a
        test passes one, so the default payload exercises the "omitted" case.
        """
        payload: dict[str, Any] = {
            "name": name,
            "short_name": short_name,
            "website_url": website_url,
            "patron_support_email": patron_support_email,
            "large_collection_languages": (
                large_collection_languages
                if large_collection_languages is not None
                else ["English"]
            ),
            "small_collection_languages": (
                small_collection_languages
                if small_collection_languages is not None
                else ["Spanish"]
            ),
            "facets_default_order": facets_default_order,
            "enabled_entry_points": (
                enabled_entry_points
                if enabled_entry_points is not None
                else ["All", "Book", "Audio"]
            ),
        }
        optional: dict[str, Any] = {
            "description": description,
            "featured_lane_size": featured_lane_size,
            "facets_default_available": facets_default_available,
            "filtered_audiences": filtered_audiences,
            "filtered_categories": filtered_categories,
        }
        payload.update({k: v for k, v in optional.items() if v is not None})
        return payload

    def test_libraries_get_with_no_libraries(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        # Delete any existing library created by the controller test setup.
        library = get_one(db.session, Library)
        if library:
            db.session.delete(library)

        with flask_app_fixture.test_request_context_system_admin("/"):
            response = controller.process_get()
            assert isinstance(response.json, dict)
            assert response.json.get("libraries") == []

    def test_libraries_get_with_announcements(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        announcement_fixture: AnnouncementFixture,
    ):
        # Delete any existing library created by the controller test setup.
        library = get_one(db.session, Library)
        if library:
            db.session.delete(library)

        # Set some announcements for this library.
        test_library = db.library("Library 1", "L1")
        a1 = announcement_fixture.active_announcement(db.session, test_library)
        a2 = announcement_fixture.expired_announcement(db.session, test_library)
        a3 = announcement_fixture.forthcoming_announcement(db.session, test_library)

        # When we request information about this library...
        with flask_app_fixture.test_request_context_system_admin("/"):
            response = controller.process_get()
            assert isinstance(response.json, dict)
            library_settings = response.json.get("libraries", [])[0].get("settings")

            # We find out about the library's announcements.
            announcements = library_settings.get(ANNOUNCEMENTS_SETTING_NAME)
            assert [
                str(a2.id),
                str(a1.id),
                str(a3.id),
            ] == [x.get("id") for x in json.loads(announcements)]

            # The objects found in `library_settings` aren't exactly
            # the same as what is stored in the database: string dates
            # can be parsed into datetime.date objects.
            for i in json.loads(announcements):
                assert isinstance(
                    datetime.datetime.strptime(i.get("start"), "%Y-%m-%d"),
                    datetime.date,
                )
                assert isinstance(
                    datetime.datetime.strptime(i.get("finish"), "%Y-%m-%d"),
                    datetime.date,
                )

    def test_libraries_get_with_logo(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        logo_properties: dict[str, Any],
    ):
        library = db.default_library()

        # Give the library a logo
        library.logo = LibraryLogo(content=logo_properties["base64_bytes"])

        # When we request information about this library...
        with flask_app_fixture.test_request_context_system_admin("/"):
            response = controller.process_get()
        assert isinstance(response.json, dict)
        libraries = response.json.get("libraries", [])
        assert len(libraries) == 1
        library_settings = libraries[0].get("settings")

        assert "logo" in library_settings
        assert library_settings["logo"] == logo_properties["data_url"]

    def test_libraries_get_reads_announcements_and_logos_once(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
        announcement_fixture: AnnouncementFixture,
        logo_properties: dict[str, Any],
    ) -> None:
        """The listing reads announcements and logos once, however many libraries it has.

        Each is fetched in a single query. Left to lazy loading they are two
        queries per library -- one for the library's announcements, one for
        its logo -- so this test fails if either goes back to being read one
        library at a time.
        """
        # Delete any existing library created by the controller test setup, so
        # that every library in the listing is one this test set up.
        library = get_one(db.session, Library)
        if library:
            db.session.delete(library)

        for i in range(5):
            new_library = library_fixture.library(f"Library {i}", f"L{i}")
            announcement_fixture.active_announcement(db.session, new_library)
            new_library.logo = LibraryLogo(content=logo_properties["base64_bytes"])

        with flask_app_fixture.test_request_context_system_admin("/"):
            with db.record_statements(expire=True) as statements:
                response = controller.process_get()

        assert response.status_code == 200
        assert isinstance(response.json, dict)
        libraries = response.json["libraries"]
        assert len(libraries) == 5
        # Every library's announcement and logo made it into the response...
        assert all("announcements" in l["settings"] for l in libraries)
        assert all(
            l["settings"]["logo"] == logo_properties["data_url"] for l in libraries
        )
        # ...from a single query each.
        assert len([q for q in statements if q.touches("announcements")]) == 1
        assert len([q for q in statements if q.touches("libraries_logos")]) == 1

    def test_libraries_get_does_not_read_invisible_libraries_rows(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
        announcement_fixture: AnnouncementFixture,
        logo_properties: dict[str, Any],
    ) -> None:
        """An admin's listing reads rows only for the libraries it shows them.

        The announcements and the logo are fetched in one query each, but
        keyed to the libraries this admin can see. An admin with access to one
        library shouldn't pay to load every other library's logo -- which is
        why LibraryLogo is a table of its own.
        """
        # Delete any existing library created by the controller test setup, so
        # that every library in the listing is one this test set up.
        existing = get_one(db.session, Library)
        if existing:
            db.session.delete(existing)

        libraries = []
        for i in range(5):
            library = library_fixture.library(f"Library {i}", f"L{i}")
            announcement_fixture.active_announcement(db.session, library)
            library.logo = LibraryLogo(content=logo_properties["base64_bytes"])
            libraries.append(library)

        # The admin is a librarian at one of the five libraries.
        visible, *invisible = libraries
        admin = flask_app_fixture.admin_user(
            email="librarian@example.org", role=AdminRole.LIBRARIAN, library=visible
        )

        with flask_app_fixture.test_request_context("/", admin=admin):
            with db.record_statements(expire=True) as statements:
                response = controller.process_get()

        assert response.status_code == 200
        assert isinstance(response.json, dict)
        assert [l["uuid"] for l in response.json["libraries"]] == [visible.uuid]

        invisible_ids = {library.id for library in invisible}
        for table in ("announcements", "libraries_logos"):
            [query] = [q for q in statements if q.touches(table)]
            values = query.values
            assert visible.id in values
            assert invisible_ids.isdisjoint(values)

    def test_libraries_get_with_multiple_libraries(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
    ):
        # Delete any existing library created by the controller test setup.
        library = get_one(db.session, Library)
        if library:
            db.session.delete(library)

        l1 = library_fixture.library("Library 1", "L1")
        l2 = library_fixture.library("Library 2", "L2")
        l3 = library_fixture.library("Library 3", "L3")

        # L2 has some additional library-wide settings.
        settings = library_fixture.settings(l2)
        settings.featured_lane_size = 5
        settings.facets_default_order = FacetConstants.ORDER_TITLE
        settings.facets_enabled_order = [
            FacetConstants.ORDER_TITLE,
            FacetConstants.ORDER_AUTHOR,
        ]
        settings.large_collection_languages = ["French"]
        l2.update_settings(settings)

        # The admin only has access to L1 and L2.
        admin = flask_app_fixture.admin_user()
        admin.remove_role(AdminRole.SYSTEM_ADMIN)
        admin.add_role(AdminRole.LIBRARIAN, l1)
        admin.add_role(AdminRole.LIBRARY_MANAGER, l2)

        with flask_app_fixture.test_request_context("/", admin=admin):
            response = controller.process_get()
            assert isinstance(response.json, dict)
            libraries = response.json.get("libraries", [])
            assert 2 == len(libraries)

            assert l1.uuid == libraries[0].get("uuid")
            assert l2.uuid == libraries[1].get("uuid")

            assert l1.name == libraries[0].get("name")
            assert l2.name == libraries[1].get("name")

            assert l1.short_name == libraries[0].get("short_name")
            assert l2.short_name == libraries[1].get("short_name")

            assert {
                "website": "http://library.com",
                "help_web": "http://library.com/support",
            } == libraries[0].get("settings")
            assert 6 == len(libraries[1].get("settings").keys())
            settings_dict = libraries[1].get("settings")
            assert 5 == settings_dict.get("featured_lane_size")
            assert FacetConstants.ORDER_TITLE == settings_dict.get(
                "facets_default_order"
            )
            assert [
                FacetConstants.ORDER_TITLE,
                FacetConstants.ORDER_AUTHOR,
            ] == settings_dict.get("facets_enabled_order")
            assert ["fre"] == settings_dict.get("large_collection_languages")

    def test_libraries_post_errors(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        logo_properties: dict[str, Any],
        monkeypatch: pytest.MonkeyPatch,
    ):
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict([])
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INCOMPLETE_CONFIGURATION.uri
            assert (
                "Required field 'Name' is missing."
                == excinfo.value.problem_detail.detail
            )

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("name", "Brooklyn Public Library"),
                ]
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INCOMPLETE_CONFIGURATION.uri
            assert (
                "Required field 'Short name' is missing."
                == excinfo.value.problem_detail.detail
            )

        library = db.library()
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(library, {"uuid": "1234"})
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == LIBRARY_NOT_FOUND.uri

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("name", "Brooklyn Public Library"),
                    ("short_name", str(library.short_name)),
                ]
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()

            assert excinfo.value.problem_detail == LIBRARY_SHORT_NAME_ALREADY_IN_USE

        bpl = db.library(short_name="bpl")
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("uuid", str(bpl.uuid)),
                    ("name", "Brooklyn Public Library"),
                    ("short_name", str(library.short_name)),
                ]
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail == LIBRARY_SHORT_NAME_ALREADY_IN_USE

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("uuid", str(library.uuid)),
                    ("name", "The New York Public Library"),
                    ("short_name", str(library.short_name)),
                ]
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INCOMPLETE_CONFIGURATION.uri

        # Either patron support email or website MUST be present
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("name", "Email or Website Library"),
                    ("short_name", "Email or Website"),
                    ("website", "http://example.org"),
                    ("default_notification_email_address", "email@example.org"),
                ]
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INCOMPLETE_CONFIGURATION.uri
            assert excinfo.value.problem_detail.detail is not None
            assert (
                "'Patron support email address' or 'Patron support website'"
                in excinfo.value.problem_detail.detail
            )

        # Test a web primary and secondary color that doesn't contrast
        # well on white. Here primary will, secondary should not.
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(
                library,
                {
                    "web_primary_color": "#000000",
                    "web_secondary_color": "#e0e0e0",
                },
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INVALID_CONFIGURATION_OPTION.uri
            assert excinfo.value.problem_detail.detail is not None
            assert (
                "contrast-ratio.com/#%23e0e0e0-on-%23ffffff"
                in excinfo.value.problem_detail.detail
            )
            assert (
                "contrast-ratio.com/#%23e0e0e0-on-%23ffffff"
                in excinfo.value.problem_detail.detail
            )

        # Test a list of web header links and a list of labels that
        # aren't the same length.
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(
                library,
                {
                    "web_header_links": [
                        "http://library.com/1",
                        "http://library.com/2",
                    ],
                    "web_header_labels": "One",
                },
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INVALID_CONFIGURATION_OPTION.uri

        # Test bad language code
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(
                library, {"tiny_collection_languages": "zzz"}
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == UNKNOWN_LANGUAGE.uri
            assert excinfo.value.problem_detail.detail is not None
            assert (
                '"zzz" is not a valid language code'
                in excinfo.value.problem_detail.detail
            )

        # Test uploading a logo that is in the wrong format.
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(library)
            flask.request.files = ImmutableMultiDict(
                {
                    "logo": FileStorage(
                        stream=BytesIO(b"not a png"),
                        content_type="application/pdf",
                        filename="logo.png",
                    )
                }
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INVALID_CONFIGURATION_OPTION.uri
            assert excinfo.value.problem_detail.detail is not None
            assert (
                "Image upload must be in GIF, PNG, or JPG format."
                in excinfo.value.problem_detail.detail
            )

        # Test uploading a logo that we can't open to resize.
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(library)
            flask.request.files = ImmutableMultiDict(
                {
                    "logo": FileStorage(
                        stream=BytesIO(b"not a png"),
                        content_type="image/png",
                        filename="logo.png",
                    )
                }
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INVALID_CONFIGURATION_OPTION.uri
            assert excinfo.value.problem_detail.detail is not None
            assert (
                "Unable to open uploaded image" in excinfo.value.problem_detail.detail
            )

        # Test uploading a logo with too many pixels (a potential
        # decompression bomb). Lower Pillow's limit so a small fixture image
        # trips it rather than allocating a real multi-hundred-megapixel image.
        monkeypatch.setattr(Image, "MAX_IMAGE_PIXELS", 0)
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = self.library_form(library)
            flask.request.files = ImmutableMultiDict(
                {
                    "logo": FileStorage(
                        stream=BytesIO(logo_properties["raw_bytes"]),
                        content_type="image/png",
                        filename="logo.png",
                    )
                }
            )
            with pytest.raises(ProblemDetailException) as excinfo:
                controller.process_post()
            assert excinfo.value.problem_detail.uri == INVALID_CONFIGURATION_OPTION.uri
            assert excinfo.value.problem_detail.detail is not None
            assert (
                "Uploaded image has too many pixels"
                in excinfo.value.problem_detail.detail
            )

    def test__process_image(self, logo_properties: dict[str, Any]):
        image, expected_encoded_image = (
            logo_properties[key] for key in ("image", "base64_bytes")
        )
        processed_image = LibrarySettingsController._process_image(image)
        assert processed_image == expected_encoded_image

        # CMYK should be converted to RGBA
        image = logo_properties["image"].convert("CMYK")
        assert image.mode == "CMYK"

        processed_image = LibrarySettingsController._process_image(image)
        rgba_image = image.convert("RGBA")
        bio = BytesIO()
        rgba_image.save(bio, "PNG")
        assert processed_image == base64.b64encode(bio.getvalue())

    def test_libraries_post_create(
        self,
        logo_properties: dict[str, Any],
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        announcement_fixture: AnnouncementFixture,
    ):
        # Pull needed properties from logo fixture
        image_data, expected_logo_data_url, image = (
            logo_properties[key] for key in ("raw_bytes", "data_url", "image")
        )
        # LibrarySettingsController scales down images that are too large,
        # so we fail here if our test fixture image is large enough to cause
        # a mismatch between the expected data URL and the one configured.
        assert max(*image.size) <= Configuration.LOGO_MAX_DIMENSION

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("name", "The New York Public Library"),
                    ("short_name", "nypl"),
                    ("library_description", "Short description of library"),
                    ("website", "https://library.library/"),
                    ("tiny_collection_languages", "ger"),
                    (
                        ANNOUNCEMENTS_SETTING_NAME,
                        json.dumps(
                            [
                                AnnouncementData(
                                    content="This is announcement one.",
                                    start=announcement_fixture.today,
                                    finish=announcement_fixture.tomorrow,
                                ).as_dict(),
                                AnnouncementData(
                                    content="This is announcement two.",
                                    start=announcement_fixture.tomorrow,
                                    finish=announcement_fixture.in_a_week,
                                ).as_dict(),
                            ]
                        ),
                    ),
                    (
                        "default_notification_email_address",
                        "email@example.com",
                    ),
                    ("help_email", "help@example.com"),
                    ("featured_lane_size", "5"),
                    (
                        "facets_default_order",
                        FacetConstants.ORDER_ADDED_TO_COLLECTION,
                    ),
                    (
                        "facets_enabled_order" + "_" + FacetConstants.ORDER_TITLE,
                        "",
                    ),
                    (
                        "facets_enabled_order"
                        + "_"
                        + FacetConstants.ORDER_ADDED_TO_COLLECTION,
                        "",
                    ),
                ]
            )
            flask.request.files = ImmutableMultiDict(
                {
                    "logo": FileStorage(
                        stream=BytesIO(image_data),
                        content_type="image/png",
                        filename="logo.png",
                    )
                }
            )
            response = controller.process_post()
            assert response.status_code == 201

        library = get_one(db.session, Library, short_name="nypl")
        assert isinstance(library, Library)
        assert library.uuid == response.get_data(as_text=True)
        assert library.name == "The New York Public Library"
        assert library.short_name == "nypl"
        assert library.settings.featured_lane_size == 5
        assert (
            library.settings.facets_default_order
            == FacetConstants.ORDER_ADDED_TO_COLLECTION
        )
        assert library.settings.facets_enabled_order == [
            FacetConstants.ORDER_TITLE,
            FacetConstants.ORDER_ADDED_TO_COLLECTION,
        ]
        assert library.logo is not None
        assert expected_logo_data_url == library.logo.data_url

        # Make sure public and private key were generated and stored.
        assert library.private_key is not None
        assert library.public_key is not None
        assert "BEGIN PUBLIC KEY" in library.public_key
        private_key = import_key(library.private_key)
        assert isinstance(private_key, RsaKey)
        public_key = import_key(library.public_key)
        assert isinstance(public_key, RsaKey)
        expected_public = private_key.public_key().export_key().decode("utf-8")
        assert library.public_key == expected_public

        # Announcements were validated and the result was written to the database, such that we can
        # parse it as a list of Announcement objects.
        announcements = (
            db.session.execute(Announcement.library_announcements(library))
            .scalars()
            .all()
        )
        assert [
            "This is announcement one.",
            "This is announcement two.",
        ] == [x.content for x in announcements]
        assert all(isinstance(x, Announcement) for x in announcements)

        # When the library was created, default lanes were also created
        # according to its language setup. This library has one tiny
        # collection (not a good choice for a real library), so only
        # two lanes were created: "Other Languages" and then "German"
        # underneath it.
        [german, other_languages] = sorted(library.lanes, key=lambda x: x.display_name)
        assert None == other_languages.parent
        assert ["ger"] == other_languages.languages
        assert other_languages == german.parent
        assert ["ger"] == german.languages

    def test_libraries_post_edit(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
    ):
        # A library already exists.
        settings = library_fixture.mock_settings()
        settings.featured_lane_size = 5
        settings.facets_default_order = FacetConstants.ORDER_ADDED_TO_COLLECTION
        settings.facets_enabled_order = [
            FacetConstants.ORDER_TITLE,
            FacetConstants.ORDER_ADDED_TO_COLLECTION,
        ]
        library_to_edit = library_fixture.library(
            "New York Public Library", "nypl", settings
        )
        library_to_edit.logo = LibraryLogo(content=b"A tiny image")
        library_fixture.reset_settings_cache(library_to_edit)

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("uuid", str(library_to_edit.uuid)),
                    ("name", "The New York Public Library"),
                    ("short_name", "nypl"),
                    ("featured_lane_size", "20"),
                    ("minimum_featured_quality", "0.9"),
                    ("website", "https://library.library/"),
                    (
                        "default_notification_email_address",
                        "email@example.com",
                    ),
                    ("help_email", "help@example.com"),
                    (
                        "facets_default_order",
                        FacetConstants.ORDER_AUTHOR,
                    ),
                    (
                        "facets_enabled_order" + "_" + FacetConstants.ORDER_AUTHOR,
                        "",
                    ),
                    (
                        "facets_enabled_order"
                        + "_"
                        + FacetConstants.ORDER_ADDED_TO_COLLECTION,
                        "",
                    ),
                ]
            )
            response = controller.process_post()
            assert response.status_code == 200

        library = get_one(db.session, Library, uuid=library_to_edit.uuid)

        assert library is not None
        assert library.uuid == response.get_data(as_text=True)
        assert library.name == "The New York Public Library"
        assert library.short_name == "nypl"

        # The library-wide settings were updated.
        assert library.settings.website == "https://library.library"
        assert (
            library.settings.default_notification_email_address == "email@example.com"
        )
        assert library.settings.help_email == "help@example.com"
        assert library.settings.featured_lane_size == 20
        assert library.settings.minimum_featured_quality == 0.9
        assert library.settings.facets_default_order == FacetConstants.ORDER_AUTHOR
        assert library.settings.facets_enabled_order == [
            FacetConstants.ORDER_AUTHOR,
            FacetConstants.ORDER_ADDED_TO_COLLECTION,
        ]

        # The library-wide logo was not updated and has been left alone.
        assert library.logo.content == b"A tiny image"

    def test_library_post_empty_values_edit(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
    ):
        settings = library_fixture.mock_settings()
        settings.library_description = "description"
        library_to_edit = library_fixture.library(
            "New York Public Library", "nypl", settings
        )
        library_fixture.reset_settings_cache(library_to_edit)

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("uuid", str(library_to_edit.uuid)),
                    ("name", "The New York Public Library"),
                    ("short_name", "nypl"),
                    ("library_description", ""),  # empty value
                    ("website", "https://library.library/"),
                    ("help_email", "help@example.com"),
                ]
            )
            response = controller.process_post()
            assert response.status_code == 200

        library = get_one(db.session, Library, uuid=library_to_edit.uuid)
        assert library is not None
        assert library.settings.library_description is None

    def test_library_post_empty_values_create(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            flask.request.form = ImmutableMultiDict(
                [
                    ("name", "The New York Public Library"),
                    ("short_name", "nypl"),
                    ("library_description", ""),  # empty value
                    ("website", "https://library.library/"),
                    ("help_email", "help@example.com"),
                ]
            )
            response: Response = controller.process_post()
            assert response.status_code == 201
            uuid = response.get_data(as_text=True)

        library = get_one(db.session, Library, uuid=uuid)
        assert library is not None
        assert library.settings.library_description is None

    def test_library_delete(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        library = db.library()

        with flask_app_fixture.test_request_context("/", method="DELETE"):
            with pytest.raises(AdminNotAuthorized):
                controller.process_delete(str(library.uuid))

        with flask_app_fixture.test_request_context_system_admin("/", method="DELETE"):
            response = controller.process_delete(str(library.uuid))
            assert response.status_code == 200

        queried_library = get_one(db.session, Library, uuid=library.uuid)
        assert queried_library is None

    def test_process_libraries(
        self, flask_app_fixture: FlaskAppFixture, controller: LibrarySettingsController
    ):
        mock_process_get = create_autospec(controller.process_get)
        controller.process_get = mock_process_get
        mock_process_post = create_autospec(controller.process_post)
        controller.process_post = mock_process_post

        # Make sure we call process_get for a get request
        with flask_app_fixture.test_request_context("/", method="GET"):
            controller.process_libraries()

        mock_process_get.assert_called_once()
        mock_process_post.assert_not_called()
        mock_process_get.reset_mock()
        mock_process_post.reset_mock()

        # Make sure we call process_post for a post request
        with flask_app_fixture.test_request_context("/", method="POST"):
            controller.process_libraries()

        mock_process_get.assert_not_called()
        mock_process_post.assert_called_once()
        mock_process_get.reset_mock()
        mock_process_post.reset_mock()

        # For any other request, make sure we return a ProblemDetail
        with flask_app_fixture.test_request_context("/", method="PUT"):
            resp = controller.process_libraries()

        mock_process_get.assert_not_called()
        mock_process_post.assert_not_called()
        assert isinstance(resp, ProblemDetail)

        # Make sure that if process_get or process_post raises a ProblemError,
        # we return the problem detail.
        mock_process_get.side_effect = ProblemDetailException(
            problem_detail=INCOMPLETE_CONFIGURATION.detailed("test")
        )
        with flask_app_fixture.test_request_context("/", method="GET"):
            resp = controller.process_libraries()
        assert isinstance(resp, ProblemDetail)
        assert resp.detail == "test"

    def test_import_libraries_success(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test successful import of multiple libraries."""
        libraries_data = {
            "libraries": [
                self.import_library_payload(
                    name="Test Library 1",
                    short_name="lib1",
                    website_url="https://library1.example.com",
                    patron_support_email="support1@example.com",
                ),
                self.import_library_payload(
                    name="Test Library 2",
                    short_name="lib2",
                    website_url="https://library2.example.com",
                    patron_support_email="support2@example.com",
                ),
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 200
            assert isinstance(response.json, dict)
            result = response.json

            assert result["result"] == "success"
            assert len(result["created"]) == 2
            assert len(result["skipped"]) == 0
            assert len(result["errors"]) == 0

            # Verify the created libraries are in the response
            assert result["created"][0]["name"] == "Test Library 1"
            assert result["created"][0]["short_name"] == "lib1"
            assert result["created"][0]["is_new"] is True

            assert result["created"][1]["name"] == "Test Library 2"
            assert result["created"][1]["short_name"] == "lib2"
            assert result["created"][1]["is_new"] is True

        # Verify libraries were actually created in the database
        lib1 = get_one(db.session, Library, short_name="lib1")
        assert lib1 is not None
        assert lib1.name == "Test Library 1"
        assert lib1.settings.website == "https://library1.example.com"
        assert lib1.settings.help_email == "support1@example.com"
        assert lib1.settings.large_collection_languages == ["eng"]
        assert lib1.settings.small_collection_languages == ["spa"]
        assert lib1.settings.facets_default_order == "added"
        assert lib1.settings.enabled_entry_points == ["All", "Book", "Audio"]

        lib2 = get_one(db.session, Library, short_name="lib2")
        assert lib2 is not None
        assert lib2.name == "Test Library 2"
        assert lib2.settings.website == "https://library2.example.com"
        assert lib2.settings.help_email == "support2@example.com"
        assert lib2.settings.large_collection_languages == ["eng"]
        assert lib2.settings.small_collection_languages == ["spa"]
        assert lib2.settings.facets_default_order == "added"
        assert lib2.settings.enabled_entry_points == ["All", "Book", "Audio"]

        # Verify default lanes were created
        assert len(lib1.lanes) > 0
        assert len(lib2.lanes) > 0

    def test_import_libraries_skip_existing(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
    ):
        """Test that importing an existing library skips it (doesn't update)."""
        # Create an existing library
        existing_lib = library_fixture.library("Old Name", "existing")
        original_name = existing_lib.name
        original_website = (
            existing_lib.settings.website if existing_lib.settings.website else None
        )
        original_email = (
            existing_lib.settings.help_email
            if existing_lib.settings.help_email
            else None
        )

        libraries_data = {
            "libraries": [
                self.import_library_payload(
                    name="Updated Name",
                    short_name="existing",
                    website_url="https://updated.example.com",
                    patron_support_email="updated@example.com",
                )
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 200
            assert isinstance(response.json, dict)
            result = response.json

            assert result["result"] == "success"
            assert len(result["created"]) == 0
            assert len(result["skipped"]) == 1
            assert len(result["errors"]) == 0

            # Verify the skipped library info (returns existing name, not the new one)
            assert result["skipped"][0]["name"] == original_name
            assert result["skipped"][0]["short_name"] == "existing"
            assert result["skipped"][0]["is_new"] is False

        # Verify library was NOT updated in the database
        db.session.refresh(existing_lib)
        assert existing_lib.name == original_name  # Still has old name
        # Settings should be unchanged (or whatever they were before)
        if original_website:
            assert existing_lib.settings.website == original_website
        if original_email:
            assert existing_lib.settings.help_email == original_email

    def test_import_libraries_missing_libraries_field(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that missing 'libraries' field returns error."""
        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={}
        ):
            response = controller.import_libraries()
            assert isinstance(response, ProblemDetail)
            assert response.uri == INCOMPLETE_CONFIGURATION.uri
            assert "libraries" in str(response.detail)

    def test_import_libraries_not_a_list(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that non-list 'libraries' field returns error."""
        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": "not a list"}
        ):
            response = controller.import_libraries()
            assert isinstance(response, ProblemDetail)
            assert response.uri == INCOMPLETE_CONFIGURATION.uri
            assert "must be a list" in str(response.detail)

    def test_import_libraries_missing_required_fields(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that missing required fields in library data returns partial errors."""
        valid_payload = self.import_library_payload(
            name="Valid Library",
            short_name="valid",
            website_url="https://valid.example.com",
            patron_support_email="valid@example.com",
        )
        missing_name_payload = self.import_library_payload(
            name="Missing Name Entry",
            short_name="missing_name",
            website_url="https://example.com",
            patron_support_email="support@example.com",
        )
        missing_name_payload.pop("name")

        missing_short_name_payload = self.import_library_payload(
            name="Missing Short Name",
            short_name="missing_short_name",
            website_url="https://example.com",
            patron_support_email="support@example.com",
        )
        missing_short_name_payload.pop("short_name")

        missing_website_payload = self.import_library_payload(
            name="Missing Website",
            short_name="missing_website",
            website_url="https://example.com",
            patron_support_email="support@example.com",
        )
        missing_website_payload.pop("website_url")

        missing_email_payload = self.import_library_payload(
            name="Missing Email",
            short_name="missing_email",
            website_url="https://example.com",
            patron_support_email="support@example.com",
        )
        missing_email_payload.pop("patron_support_email")

        libraries_data = {
            "libraries": [
                valid_payload,
                missing_name_payload,
                missing_short_name_payload,
                missing_website_payload,
                missing_email_payload,
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            assert isinstance(response.json, dict)
            result = response.json

            assert result["result"] == "success"
            assert len(result["created"]) == 1  # Only the valid one
            assert len(result["skipped"]) == 0
            assert len(result["errors"]) == 4  # Four errors

            # Verify the valid library was created
            assert result["created"][0]["name"] == "Valid Library"

            # Verify all errors are reported
            assert result["errors"][0]["index"] == 1
            assert "name" in result["errors"][0]["error"]

            assert result["errors"][1]["index"] == 2
            assert "short_name" in result["errors"][1]["error"]

            assert result["errors"][2]["index"] == 3
            assert "website_url" in result["errors"][2]["error"]

            assert result["errors"][3]["index"] == 4
            assert "patron_support_email" in result["errors"][3]["error"]

        # Verify only the valid library was created
        valid_lib = get_one(db.session, Library, short_name="valid")
        assert valid_lib is not None

        invalid_lib = get_one(db.session, Library, short_name="missing_name")
        assert invalid_lib is None

    def test_import_libraries_invalid_email(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid email format is caught."""
        libraries_data = {
            "libraries": [
                self.import_library_payload(
                    name="Invalid Email Library",
                    short_name="invalid_email",
                    website_url="https://example.com",
                    patron_support_email="not-an-email",
                )
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            assert isinstance(response.json, dict)
            result = response.json

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "Invalid settings" in result["errors"][0]["error"]

    def test_import_libraries_invalid_large_collection_languages(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid large collection languages are rejected."""
        payload = self.import_library_payload(
            name="Invalid Large Languages",
            short_name="invalid_large_lang",
            website_url="https://example.com",
            patron_support_email="lang@example.com",
        )
        payload["large_collection_languages"] = ["xx"]

        libraries_data = {"libraries": [payload]}

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "Invalid Large Languages" in result["errors"][0]["error"]

        # Verify library was not created
        assert get_one(db.session, Library, short_name="invalid_large_lang") is None

    def test_import_libraries_invalid_small_collection_languages(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid small collection languages are rejected."""
        payload = self.import_library_payload(
            name="Invalid Small Languages",
            short_name="invalid_small_lang",
            website_url="https://example.com",
            patron_support_email="lang@example.com",
        )
        payload["small_collection_languages"] = ["xx"]

        libraries_data = {"libraries": [payload]}

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "Invalid Small Languages" in result["errors"][0]["error"]

        assert get_one(db.session, Library, short_name="invalid_small_lang") is None

    def test_import_libraries_invalid_followed_by_valid(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid email format is caught."""
        libraries_data = {
            "libraries": [
                self.import_library_payload(
                    name="Invalid Library",
                    short_name="invalid",
                    website_url="https://example.com",
                    patron_support_email="not-an-email",
                ),
                self.import_library_payload(
                    name="Valid Library",
                    short_name="valid",
                    website_url="https://example.com",
                    patron_support_email="email@example.com",
                ),
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 1
            assert len(result["errors"]) == 1
            assert "Invalid settings" in result["errors"][0]["error"]

            # The invalid library should not be in the database.
            controller.check_short_name_unique(library=None, short_name="invalid")
            # the valid library should be
            with pytest.raises(ProblemDetailException):
                controller.check_short_name_unique(library=None, short_name="valid")

    def test_import_libraries_invalid_url(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid URL format is caught."""
        libraries_data = {
            "libraries": [
                self.import_library_payload(
                    name="Valid Library",
                    short_name="valid_short_name",
                    website_url="invalid_url",
                    patron_support_email="valid-support@example.com",
                )
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "Invalid settings" in result["errors"][0]["error"]

    def test_import_libraries_invalid_facets_default_order(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid facets default order is rejected."""
        payload = self.import_library_payload(
            name="Invalid Facets Library",
            short_name="invalid_facets",
            website_url="https://example.com",
            patron_support_email="facets@example.com",
        )
        payload["facets_default_order"] = "invalid-order"

        libraries_data = {"libraries": [payload]}

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "Invalid Facets" in result["errors"][0]["error"]

        assert get_one(db.session, Library, short_name="invalid_facets") is None

    def test_import_libraries_invalid_enabled_entry_points(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that invalid entry points are rejected."""
        payload = self.import_library_payload(
            name="Invalid Entry Points",
            short_name="invalid_entry_points",
            website_url="https://example.com",
            patron_support_email="entry@example.com",
        )
        payload["enabled_entry_points"] = ["All", "InvalidEntryPoint"]

        libraries_data = {"libraries": [payload]}

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "Invalid Entry Points" in result["errors"][0]["error"]

        assert get_one(db.session, Library, short_name="invalid_entry_points") is None

    def test_import_libraries_optional_settings(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ) -> None:
        """The optional lane, availability and content filter settings are applied."""
        payload = self.import_library_payload(
            name="Filtered Library",
            short_name="filtered",
            description="A library for testing",
            featured_lane_size=35,
            facets_default_available=FacetConstants.AVAILABLE_NOW,
            filtered_audiences=["Research", "Adults Only"],
            filtered_categories=["Erotica", "Horror"],
        )

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": [payload]}
        ):
            response = controller.import_libraries()
            assert response.status_code == 200

        library = get_one(db.session, Library, short_name="filtered")
        assert library is not None
        # The CSV/JSON field is called "description"; the setting it feeds is
        # "library_description".
        assert library.settings.library_description == "A library for testing"
        assert library.settings.featured_lane_size == 35
        assert library.settings.facets_default_available == FacetConstants.AVAILABLE_NOW
        assert library.settings.filtered_audiences == ["Research", "Adults Only"]
        # The CSV/JSON field is called "filtered_categories"; the setting it
        # feeds is still called "filtered_genres".
        assert library.settings.filtered_genres == ["Erotica", "Horror"]

    def test_import_libraries_optional_settings_omitted(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ) -> None:
        """Leaving the optional settings out keeps the LibrarySettings defaults."""
        payload = self.import_library_payload(name="Plain Library", short_name="plain")
        assert "featured_lane_size" not in payload

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": [payload]}
        ):
            response = controller.import_libraries()
            assert response.status_code == 200

        library = get_one(db.session, Library, short_name="plain")
        assert library is not None
        assert library.settings.library_description is None
        defaults = LibrarySettings.model_fields
        assert library.settings.featured_lane_size == (
            defaults["featured_lane_size"].default
        )
        assert library.settings.facets_default_available == FacetConstants.AVAILABLE_ALL
        assert library.settings.filtered_audiences == []
        assert library.settings.filtered_genres == []

    @pytest.mark.parametrize(
        "field,value,expected_in_error",
        [
            pytest.param(
                "featured_lane_size",
                0,
                "'Maximum number of books in the 'featured' lanes' validation "
                "error: Input should be greater than 0",
                id="featured_lane_size_zero",
            ),
            pytest.param(
                "featured_lane_size",
                -5,
                "'Maximum number of books in the 'featured' lanes' validation "
                "error: Input should be greater than 0",
                id="featured_lane_size_negative",
            ),
            pytest.param(
                "featured_lane_size",
                "many",
                "featured_lane_size",
                id="featured_lane_size_not_a_number",
            ),
            pytest.param(
                "facets_default_available",
                "whenever",
                "Default Availability",
                id="availability_unknown",
            ),
            pytest.param(
                "facets_default_available",
                FacetConstants.AVAILABLE_NOT_NOW,
                "Default Availability",
                id="availability_qa_only",
            ),
            pytest.param(
                "filtered_audiences",
                ["Adult", "Grown-ups"],
                "Grown-ups",
                id="audience_unknown",
            ),
            pytest.param(
                "filtered_audiences", ["adult"], "adult", id="audience_wrong_case"
            ),
            pytest.param(
                "filtered_categories",
                ["Horror", "Not A Category"],
                "Not A Category",
                id="category_unknown",
            ),
            pytest.param(
                "filtered_categories", ["horror"], "horror", id="category_wrong_case"
            ),
        ],
    )
    def test_import_libraries_invalid_optional_settings(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        field: str,
        value: Any,
        expected_in_error: str,
    ) -> None:
        """Bad values for the optional settings are reported, and no library is created."""
        payload = self.import_library_payload(
            name="Bad Settings Library", short_name="bad_settings"
        )
        payload[field] = value

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": [payload]}
        ):
            response = controller.import_libraries()
            assert response.status_code == 207
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert expected_in_error in result["errors"][0]["error"]

        assert get_one(db.session, Library, short_name="bad_settings") is None

    def test_import_libraries_filtered_categories_match_database_genres(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ) -> None:
        """The accepted categories are the genre names the database stores."""
        genre_names = sorted(name for (name,) in db.session.query(Genre.name).all())
        assert genre_names, "expected the test database to be seeded with genres"

        payload = self.import_library_payload(
            name="All Categories Library",
            short_name="all_categories",
            filtered_categories=genre_names,
        )

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": [payload]}
        ):
            response = controller.import_libraries()
            assert response.status_code == 200

        library = get_one(db.session, Library, short_name="all_categories")
        assert library is not None
        assert library.settings.filtered_genres == genre_names

    def test_import_libraries_filtered_audiences_accepts_every_audience(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ) -> None:
        """Every audience the classifier defines is a legal CSV value."""
        audiences = sorted(Classifier.AUDIENCES)
        payload = self.import_library_payload(
            name="All Audiences Library",
            short_name="all_audiences",
            filtered_audiences=audiences,
        )

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": [payload]}
        ):
            response = controller.import_libraries()
            assert response.status_code == 200

        library = get_one(db.session, Library, short_name="all_audiences")
        assert library is not None
        assert library.settings.filtered_audiences == audiences

    def test_import_libraries_keeps_the_original_problem_detail(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ) -> None:
        """A failure keeps the problem detail LibrarySettings chose for it."""
        # A bad language code raises UNKNOWN_LANGUAGE rather than the generic
        # INVALID_CONFIGURATION_OPTION, and that distinction should survive the
        # trip through the import.
        library_import_info = LibraryImportInfo(
            **self.import_library_payload(
                name="Bad Language Library",
                short_name="bad_language",
                large_collection_languages=["NotALanguage"],
            )
        )

        with flask_app_fixture.test_request_context_system_admin("/", method="POST"):
            with pytest.raises(ProblemDetailException) as excinfo:
                controller._import_single_library(library_import_info)

        problem_detail = excinfo.value.problem_detail
        assert problem_detail.uri == UNKNOWN_LANGUAGE.uri
        assert problem_detail.uri != INVALID_CONFIGURATION_OPTION.uri
        # The library is still named, so an operator can find the row at fault.
        assert problem_detail.detail is not None
        assert "Bad Language Library" in problem_detail.detail

    def test_import_libraries_reports_an_unexpected_settings_error(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A bug is reported to the operator and logged, not quietly swallowed."""

        # LibrarySettings reports validation failures as ProblemDetailExceptions.
        # Anything else is a bug on our side, so it should leave a traceback in
        # the log rather than looking like a mistake in the operator's CSV.
        def explode(**kwargs: Any) -> None:
            raise RuntimeError("the database went away")

        monkeypatch.setattr(
            "palace.manager.api.admin.controller.library_settings.LibrarySettings",
            explode,
        )

        payload = self.import_library_payload(
            name="Unlucky Library", short_name="unlucky"
        )

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json={"libraries": [payload]}
        ):
            response = controller.import_libraries()
            assert response.status_code == 207
            result = response.get_json()
            assert isinstance(result, dict)

            assert len(result["created"]) == 0
            assert len(result["errors"]) == 1
            assert "the database went away" in result["errors"][0]["error"]

        assert get_one(db.session, Library, short_name="unlucky") is None

        # The broad except keeps one bug from abandoning an import of a hundred
        # other libraries, so the log is the only place it can be noticed.
        assert "Unexpected error" in caplog.text
        assert "Unlucky Library" in caplog.text
        assert "RuntimeError: the database went away" in caplog.text

    def test_import_libraries_mixed_success_and_errors(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
        library_fixture: LibraryFixture,
    ):
        """Test importing multiple libraries with some successes, skips and errors."""
        # Create an existing library to test skip
        existing = library_fixture.library("Old Name", "existing")
        original_name = existing.name

        new1_payload = self.import_library_payload(
            name="New Library 1",
            short_name="new1",
            website_url="https://new1.example.com",
            patron_support_email="new1@example.com",
        )
        missing_name_payload = self.import_library_payload(
            name="Error Library Missing Name",
            short_name="error1",
            website_url="https://error1.example.com",
            patron_support_email="error1@example.com",
        )
        missing_name_payload.pop("name")
        existing_override_payload = self.import_library_payload(
            name="Updated Library",
            short_name="existing",
            website_url="https://updated.example.com",
            patron_support_email="updated@example.com",
        )
        new2_payload = self.import_library_payload(
            name="New Library 2",
            short_name="new2",
            website_url="https://new2.example.com",
            patron_support_email="new2@example.com",
        )
        invalid_email_payload = self.import_library_payload(
            name="Invalid Email",
            short_name="error2",
            website_url="https://error2.example.com",
            patron_support_email="not-an-email",
        )

        libraries_data = {
            "libraries": [
                new1_payload,
                missing_name_payload,
                existing_override_payload,
                new2_payload,
                invalid_email_payload,
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207  # Multi-Status
            assert isinstance(response.json, dict)
            result = response.json

            assert result["result"] == "success"
            assert len(result["created"]) == 2  # new1 and new2
            assert len(result["skipped"]) == 1  # existing
            assert len(result["errors"]) == 2  # error1 and error2

            # Verify created libraries
            created_names = [lib["name"] for lib in result["created"]]
            assert "New Library 1" in created_names
            assert "New Library 2" in created_names

            # Verify skipped library (returns existing name, not the new one)
            assert result["skipped"][0]["name"] == original_name
            assert result["skipped"][0]["short_name"] == "existing"

            # Verify errors
            assert result["errors"][0]["index"] == 1
            assert result["errors"][1]["index"] == 4

    def test_import_libraries_rollback_on_complete_failure(
        self,
        flask_app_fixture: FlaskAppFixture,
        controller: LibrarySettingsController,
        db: DatabaseTransactionFixture,
    ):
        """Test that when all imports fail, no libraries are created."""
        libraries_data = {
            "libraries": [
                {
                    # Missing all required fields except name
                    "name": "Invalid 1",
                },
                {
                    # Missing all required fields except name
                    "name": "Invalid 2",
                },
            ]
        }

        with flask_app_fixture.test_request_context_system_admin(
            "/", method="POST", json=libraries_data
        ):
            response = controller.import_libraries()
            assert response.status_code == 207
            assert isinstance(response.json, dict)
            result = response.json

            assert len(result["created"]) == 0
            assert len(result["skipped"]) == 0
            assert len(result["errors"]) == 2

        # Verify no libraries were created
        all_libs = db.session.query(Library).all()
        # Should only have the default library from fixtures
        assert all(lib.name not in ["Invalid 1", "Invalid 2"] for lib in all_libs)
