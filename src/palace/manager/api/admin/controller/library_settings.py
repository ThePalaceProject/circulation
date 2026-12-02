from __future__ import annotations

import base64
import json
import uuid
from collections import defaultdict
from io import BytesIO
from typing import Any, cast

import flask
from flask import Response
from flask_babel import lazy_gettext as _
from PIL import Image, UnidentifiedImageError
from PIL.Image import DecompressionBombError, Resampling
from pydantic import BaseModel, ValidationError
from sqlalchemy import select
from werkzeug.datastructures import FileStorage

from palace.util.log import LoggerMixin

from palace.manager.api.admin.announcement_list_validator import (
    AnnouncementListValidator,
)
from palace.manager.api.admin.controller.base import AdminPermissionsControllerMixin
from palace.manager.api.admin.form_data import ProcessFormData
from palace.manager.api.admin.problem_details import (
    INCOMPLETE_CONFIGURATION,
    INVALID_CONFIGURATION_OPTION,
    LIBRARY_SHORT_NAME_ALREADY_IN_USE,
)
from palace.manager.api.admin.util.flask import get_request_admin
from palace.manager.api.circulation_manager import CirculationManager
from palace.manager.api.config import Configuration
from palace.manager.api.lanes import create_default_lanes
from palace.manager.api.problem_details import LIBRARY_NOT_FOUND
from palace.manager.integration.configuration.library import LibrarySettings
from palace.manager.sqlalchemy.listeners import site_configuration_has_changed
from palace.manager.sqlalchemy.model.announcements import (
    SETTING_NAME as ANNOUNCEMENT_SETTING_NAME,
    Announcement,
)
from palace.manager.sqlalchemy.model.library import Library, LibraryLogo
from palace.manager.sqlalchemy.model.resource import Representation
from palace.manager.sqlalchemy.util import create, get_one
from palace.manager.util.json import json_serializer
from palace.manager.util.problem_detail import ProblemDetail, ProblemDetailException


class LibraryImportInfo(BaseModel):
    """The subset of a library's configuration that can be set when importing.

    Fields that default to ``None`` are optional: when one is omitted, the
    library is created with whatever :class:`LibrarySettings` uses as its
    default for that setting.
    """

    name: str
    short_name: str
    website_url: str
    patron_support_email: str
    large_collection_languages: list[str]
    small_collection_languages: list[str]
    facets_default_order: str
    enabled_entry_points: list[str]
    description: str | None = None
    # A plain int, not a PositiveInt: the "greater than zero" rule belongs to
    # LibrarySettings.featured_lane_size. Checking it here as well would state
    # it twice, and a bad size would be reported as a raw pydantic error rather
    # than in the same form as the other settings.
    featured_lane_size: int | None = None
    facets_default_available: str | None = None
    filtered_audiences: list[str] | None = None
    # Named for the "Filtered categories" label the admin interface shows. The
    # underlying library setting is still called `filtered_genres`.
    filtered_categories: list[str] | None = None


class LibrarySettingsController(AdminPermissionsControllerMixin, LoggerMixin):
    def __init__(self, manager: CirculationManager) -> None:
        self._db = manager._db

    def process_libraries(self) -> Response | ProblemDetail:
        try:
            if flask.request.method == "GET":
                return self.process_get()
            elif flask.request.method == "POST":
                return self.process_post()
            else:
                return INCOMPLETE_CONFIGURATION
        except ProblemDetailException as e:
            self._db.rollback()
            return e.problem_detail

    def process_get(self) -> Response:
        libraries_response = []
        libraries = self._db.query(Library).order_by(Library.name).all()
        admin = get_request_admin(default=None)

        # Only include libraries this admin has librarian access to.
        visible_libraries = [
            library for library in libraries if admin and admin.is_librarian(library)
        ]
        visible_library_ids = [library.id for library in visible_libraries]

        # The announcements and the logo are both reported for every visible
        # library below. Fetch each in a single query, rather than one query
        # per library.
        #
        # Both queries are keyed to the visible libraries rather than eager
        # loaded on the query above, so that an admin who can see a few of the
        # libraries on this circulation manager doesn't pull every library's
        # rows -- LibraryLogo in particular is a table of its own precisely so
        # that its images aren't loaded when they aren't needed.
        announcements_by_library: dict[int, list[Announcement]] = defaultdict(list)
        for announcement in self._db.scalars(
            Announcement.announcements_for_libraries(visible_library_ids)
        ):
            announcements_by_library[announcement.library_id].append(announcement)

        logos_by_library = {
            logo.library_id: logo
            for logo in self._db.scalars(
                select(LibraryLogo).where(
                    LibraryLogo.library_id.in_(visible_library_ids)
                )
            )
        }

        for library in visible_libraries:
            settings = library.settings_dict

            # TODO: It would be nice to make this more sane in the future, but right now the admin interface
            #  is expecting the "announcements" field to be a JSON string, within the JSON document we send,
            #  so it ends up being double-encoded. This is a quick fix to make it work without modifying the
            #  admin interface.
            announcements = [
                x.to_data().as_dict() for x in announcements_by_library[library.id]
            ]
            if announcements:
                settings["announcements"] = json.dumps(announcements)

            logo = logos_by_library.get(library.id)
            if logo:
                settings["logo"] = logo.data_url

            libraries_response += [
                dict(
                    uuid=library.uuid,
                    name=library.name,
                    short_name=library.short_name,
                    settings=settings,
                )
            ]
        return Response(
            json_serializer(
                {
                    "libraries": libraries_response,
                    "settings": LibrarySettings.configuration_form(self._db),
                }
            ),
            status=200,
            mimetype="application/json",
        )

    def process_post(self) -> Response:
        is_new = False
        form_data = flask.request.form

        library_uuid = form_data.get("uuid")
        if library_uuid:
            library = self.get_library_from_uuid(library_uuid)
        else:
            library = None

        name = form_data.get("name", "").strip()
        if name == "":
            raise ProblemDetailException(
                problem_detail=INCOMPLETE_CONFIGURATION.detailed(
                    "Required field 'Name' is missing."
                )
            )

        short_name = form_data.get("short_name", "").strip()
        if short_name == "":
            raise ProblemDetailException(
                problem_detail=INCOMPLETE_CONFIGURATION.detailed(
                    "Required field 'Short name' is missing."
                )
            )

        self.check_short_name_unique(library, short_name)
        validated_settings = ProcessFormData.get_settings(LibrarySettings, form_data)

        if not library:
            # Everyone can modify an existing library, but only a system admin can create a new one.
            self.require_system_admin()
            library, is_new = self.create_library(short_name)

        library.name = name
        library.short_name = short_name
        library.settings_dict = validated_settings.model_dump()

        # Validate and scale logo
        self.scale_and_store_logo(library, flask.request.files.get("logo"))

        if ANNOUNCEMENT_SETTING_NAME in flask.request.form:
            validated_announcements = (
                AnnouncementListValidator().validate_announcements(
                    flask.request.form[ANNOUNCEMENT_SETTING_NAME]
                )
            )
            existing_announcements = (
                self._db.execute(Announcement.library_announcements(library))
                .scalars()
                .all()
            )
            Announcement.sync(
                self._db, existing_announcements, validated_announcements, library
            )

        # Trigger a site configuration change
        site_configuration_has_changed(self._db)

        if is_new:
            # Now that the configuration settings are in place, create
            # a default set of lanes.
            create_default_lanes(self._db, library)
            return Response(str(library.uuid), 201)
        else:
            return Response(str(library.uuid), 200)

    def create_library(self, short_name: str) -> tuple[Library, bool]:
        public_key, private_key = Library.generate_keypair()
        library, is_new = create(
            self._db,
            Library,
            short_name=short_name,
            uuid=str(uuid.uuid4()),
            public_key=public_key,
            private_key=private_key,
        )
        return library, is_new

    def import_libraries(self) -> Response | ProblemDetail:
        """Import multiple libraries from JSON data. Libraries that already exist will not be updated.

        Expected JSON format:
        {
            "libraries": [
                {
                    "name": "Library Name",
                    "short_name": "lib_short",
                    "website_url": "https://example.com",
                    "patron_support_email": "support@example.com",
                    "large_collection_languages": ["en"],
                    "small_collection_languages": ["es"],
                    "facets_default_order": "added",
                    "enabled_entry_points": ["All", "Book", "Audio"],

                    # The remaining fields are optional. Anything left out
                    # keeps the default that LibrarySettings defines.
                    "description": "A library for testing",
                    "featured_lane_size": 35,
                    "facets_default_available": "now",
                    "filtered_audiences": ["Research"],
                    "filtered_categories": ["Erotica", "Horror"]
                },
                ...
            ]
        }
        """
        try:
            data = flask.request.json
            if not data or "libraries" not in data:
                raise ProblemDetailException(
                    problem_detail=INCOMPLETE_CONFIGURATION.detailed(
                        "Request must include 'libraries' field."
                    )
                )

            libraries_data = data["libraries"]
            if not isinstance(libraries_data, list):
                raise ProblemDetailException(
                    problem_detail=INCOMPLETE_CONFIGURATION.detailed(
                        "'libraries' must be a list."
                    )
                )

            created = []
            skipped = []
            errors = []
            tx = self._db
            for idx, library_data in enumerate(libraries_data):
                with tx.begin_nested() as nested_tx:
                    try:

                        library_import_info = LibraryImportInfo(**library_data)
                        result = self._import_single_library(library_import_info)
                        if result["is_new"]:
                            created.append(result)
                        else:
                            skipped.append(result)
                    except ProblemDetailException as e:
                        nested_tx.rollback()
                        errors.append(
                            {
                                "index": idx,
                                "data": library_data,
                                "error": str(e.problem_detail.detail),
                            }
                        )
                    except ValidationError as e:
                        nested_tx.rollback()
                        errors.append(
                            {"index": idx, "data": library_data, "error": str(e)}
                        )

            # Commit if there were any successful imports
            if created:
                site_configuration_has_changed(self._db)

            return Response(
                json_serializer(
                    {
                        "result": "success",
                        "created": created,
                        "skipped": skipped,
                        "errors": errors,
                    }
                ),
                status=(
                    200 if not errors else 207
                ),  # 207 Multi-Status if there were any errors
                mimetype="application/json",
            )

        except ProblemDetailException as e:
            return e.problem_detail

    def _import_single_library(
        self, library_import_info: LibraryImportInfo
    ) -> dict[str, Any]:
        """Import a single library."""
        # Check if library already exists
        existing_library = get_one(
            self._db, Library, short_name=library_import_info.short_name
        )

        if existing_library:
            # Library already exists, skip it (don't update)
            return {
                "uuid": str(existing_library.uuid),
                "name": existing_library.name,
                "short_name": existing_library.short_name,
                "is_new": False,
            }

        # Check that short_name is unique
        self.check_short_name_unique(None, library_import_info.short_name)
        # Create new library
        library, is_new = self.create_library(library_import_info.short_name)

        # Set library properties
        library.name = library_import_info.name
        library.short_name = library_import_info.short_name

        # Build settings dictionary
        settings_data: dict[str, Any] = {
            "website": library_import_info.website_url,
            "help_email": library_import_info.patron_support_email,
            "large_collection_languages": library_import_info.large_collection_languages,
            "small_collection_languages": library_import_info.small_collection_languages,
            "facets_default_order": library_import_info.facets_default_order,
            "enabled_entry_points": library_import_info.enabled_entry_points,
        }

        # The remaining settings are optional. Only pass along the ones the
        # import actually supplied, so that LibrarySettings fills in its own
        # default for anything left out.
        optional_settings: dict[str, Any] = {
            # Named `description` in the CSV and the request, because that is
            # what the column has always been called; the setting it feeds is
            # `library_description`.
            "library_description": library_import_info.description,
            "featured_lane_size": library_import_info.featured_lane_size,
            "facets_default_available": library_import_info.facets_default_available,
            "filtered_audiences": library_import_info.filtered_audiences,
            "filtered_genres": library_import_info.filtered_categories,
        }
        settings_data.update(
            {
                key: value
                for key, value in optional_settings.items()
                if value is not None
            }
        )

        # Validate settings using LibrarySettings model
        try:
            validated_settings = LibrarySettings(**settings_data)
            library.settings_dict = validated_settings.model_dump()
        except ProblemDetailException as e:
            # LibrarySettings reports a validation failure as a
            # ProblemDetailException, and it doesn't always choose
            # INVALID_CONFIGURATION_OPTION: a bad language code raises
            # UNKNOWN_LANGUAGE, and a missing field raises
            # INCOMPLETE_CONFIGURATION. Keep whichever it picked, since it says
            # more than the generic one, and add the name of the library, which
            # is what an operator needs in order to find the row at fault.
            reason = e.problem_detail.detail or e.problem_detail.title
            raise ProblemDetailException(
                problem_detail=e.problem_detail.detailed(
                    f"Invalid settings for library '{library_import_info.name}': {reason}"
                )
            )
        except Exception as e:
            # Anything that isn't a validation failure is a bug in our code
            # rather than a problem with this row. Each library is imported in
            # its own savepoint, so reporting it against this one library keeps
            # a single bug from abandoning an import of a hundred others. Log it
            # with a traceback, though, so that it can't be mistaken for an
            # operator's mistake and quietly ignored.
            self.log.exception(
                "Unexpected error applying the imported settings for library " "'%s'.",
                library_import_info.name,
            )
            raise ProblemDetailException(
                problem_detail=INVALID_CONFIGURATION_OPTION.detailed(
                    f"Invalid settings for library '{library_import_info.name}': {e}"
                )
            )

        # Create default lanes for new libraries
        create_default_lanes(self._db, library)

        return {
            "uuid": str(library.uuid),
            "name": library.name,
            "short_name": library.short_name,
            "website_url": library_import_info.website_url,
            "is_new": is_new,
        }

    def process_delete(self, library_uuid: str) -> Response:
        self.require_system_admin()
        library = self.get_library_from_uuid(library_uuid)
        self._db.delete(library)
        return Response(str(_("Deleted")), 200)

    def get_library_from_uuid(self, library_uuid: str) -> Library:
        # Library UUID is required when editing an existing library
        # from the admin interface, and isn't present for new libraries.
        library = get_one(
            self._db,
            Library,
            uuid=library_uuid,
        )
        if library:
            return library
        else:
            raise ProblemDetailException(
                problem_detail=LIBRARY_NOT_FOUND.detailed(
                    _("The specified library uuid does not exist.")
                )
            )

    def check_short_name_unique(
        self, library: Library | None, short_name: str | None
    ) -> None:
        if not library or (short_name and short_name != library.short_name):
            # If you're adding a new short_name, either by editing an
            # existing library or creating a new library, it must be unique.
            library_with_short_name = get_one(self._db, Library, short_name=short_name)
            if library_with_short_name:
                raise ProblemDetailException(
                    problem_detail=LIBRARY_SHORT_NAME_ALREADY_IN_USE
                )

    @staticmethod
    def _process_image(image: Image.Image, _format: str = "PNG") -> bytes:
        """Convert PIL image to RGBA if necessary and return it
        as base64 encoded bytes.
        """
        buffer = BytesIO()
        # If the image is not RGB, RGBA or P convert it
        # https://pillow.readthedocs.io/en/stable/handbook/concepts.html#modes
        if image.mode not in ("RGB", "RGBA", "P"):
            image = image.convert("RGBA")
        image.save(buffer, format=_format)
        return base64.b64encode(buffer.getvalue())

    @classmethod
    def scale_and_store_logo(
        cls,
        library: Library,
        image_file: FileStorage | None,
        max_dimension: int = Configuration.LOGO_MAX_DIMENSION,
    ) -> None:
        if not image_file:
            return None

        allowed_types = [
            Representation.JPEG_MEDIA_TYPE,
            Representation.PNG_MEDIA_TYPE,
            Representation.GIF_MEDIA_TYPE,
        ]
        image_type = image_file.headers.get("Content-Type")
        if image_type not in allowed_types:
            raise ProblemDetailException(
                INVALID_CONFIGURATION_OPTION.detailed(
                    f"Image upload must be in GIF, PNG, or JPG format. (Upload was {image_type}.)"
                )
            )

        try:
            image = Image.open(image_file.stream)
        except DecompressionBombError:
            # Pillow raises this when an image's pixel count (width * height)
            # is large enough to be a potential decompression bomb, well before
            # we ever get a chance to scale it down. Give the admin an
            # actionable message rather than a generic "unable to open" error.
            # MAX_IMAGE_PIXELS is None when the check is disabled, but in that
            # case this exception can't be raised, so the limit is always set.
            pixel_limit = 2 * cast(int, Image.MAX_IMAGE_PIXELS)
            raise ProblemDetailException(
                INVALID_CONFIGURATION_OPTION.detailed(
                    f"Uploaded image has too many pixels and could not be "
                    f"processed. Please upload an image smaller than "
                    f"{pixel_limit:,} total pixels (width x height)."
                )
            )
        except UnidentifiedImageError:
            raise ProblemDetailException(
                INVALID_CONFIGURATION_OPTION.detailed(
                    f"Unable to open uploaded image, please try again or upload a different image."
                )
            )
        width, height = image.size
        if width > max_dimension or height > max_dimension:
            image.thumbnail((max_dimension, max_dimension), Resampling.LANCZOS)

        image_data = cls._process_image(image)
        if library.logo:
            library.logo.content = image_data
        else:
            library.logo = LibraryLogo(content=image_data)
