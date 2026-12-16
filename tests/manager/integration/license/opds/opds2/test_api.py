from collections.abc import Generator
from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest

from palace.util.datetime_helpers import utc_now

from palace.manager.api.circulation.exceptions import CannotFulfill
from palace.manager.api.circulation.fulfillment import (
    Fulfillment,
    RedirectFulfillment,
    StreamingFulfillment,
)
from palace.manager.celery.tasks import opds2 as opds2_celery
from palace.manager.integration.license.opds.opds2.api import OPDS2API
from palace.manager.integration.license.opds.requests import (
    BasicAuthOpdsRequest,
    NoAuthOpdsRequest,
)
from palace.manager.integration.patron_auth.saml.metadata.model import (
    SAMLAttribute,
    SAMLAttributeStatement,
    SAMLAttributeType,
    SAMLSubject,
)
from palace.manager.sqlalchemy.constants import MediaTypes
from palace.manager.sqlalchemy.model.collection import Collection
from palace.manager.sqlalchemy.model.datasource import DataSource
from palace.manager.sqlalchemy.model.licensing import (
    DeliveryMechanism,
    LicensePool,
    LicensePoolDeliveryMechanism,
)
from tests.fixtures.database import DatabaseTransactionFixture
from tests.fixtures.http import MockHttpClientFixture


class Opds2ApiFixture:
    def __init__(
        self, db: DatabaseTransactionFixture, http_client: MockHttpClientFixture
    ):
        self.patron = db.patron()
        self.collection: Collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds_settings(
                external_account_id="http://opds2.example.org/feed",
                data_source="test",
            ),
        )
        self.collection.integration_configuration.context = {
            OPDS2API.TOKEN_AUTH_CONFIG_KEY: "http://example.org/token?userName={patron_id}"
        }

        self.http_client = http_client
        self.data_source = DataSource.lookup(db.session, "test", autocreate=True)

        self.pool = MagicMock(spec=LicensePool)
        self.mechanism = MagicMock(spec=LicensePoolDeliveryMechanism)
        # A file to hand over, not a reader to open. Say so, because a bare
        # mock answers every question truthily and fulfillment asks this one.
        self.mechanism.delivery_mechanism.is_streaming = False
        self.pool.available_delivery_mechanisms = [self.mechanism]
        self.pool.data_source = self.data_source
        self.mechanism.resource.representation.public_url = (
            "http://example.org/11234/fulfill?authToken={authentication_token}"
        )

        self.api = OPDS2API(db.session, self.collection)

    def queue_default_auth_token_response(self) -> None:
        """Queue a successful authentication token response."""
        self.http_client.queue_response(200, content="plaintext-auth-token")

    def fulfill(self) -> Fulfillment:
        return self.api.fulfill(self.patron, "", self.pool, self.mechanism)


@pytest.fixture
def opds2_api_fixture(
    db: DatabaseTransactionFixture,
    http_client: MockHttpClientFixture,
) -> Generator[Opds2ApiFixture, None, None]:
    yield Opds2ApiFixture(db, http_client)


class TestOpds2Api:
    def test_token_fulfill(self, opds2_api_fixture: Opds2ApiFixture):
        opds2_api_fixture.queue_default_auth_token_response()
        fulfillment = opds2_api_fixture.fulfill()
        assert isinstance(fulfillment, RedirectFulfillment)

        patron_id = opds2_api_fixture.patron.identifier_to_remote_service(
            opds2_api_fixture.data_source
        )

        assert len(opds2_api_fixture.http_client.requests) == 1
        assert (
            opds2_api_fixture.http_client.requests[0]
            == f"http://example.org/token?userName={patron_id}"
        )

        assert (
            fulfillment.content_link
            == "http://example.org/11234/fulfill?authToken=plaintext-auth-token"
        )

    def test_token_fulfill_alternate_template(self, opds2_api_fixture: Opds2ApiFixture):
        # Alternative templating
        opds2_api_fixture.queue_default_auth_token_response()
        opds2_api_fixture.mechanism.resource.representation.public_url = (
            "http://example.org/11234/fulfill{?authentication_token}"
        )
        fulfillment = opds2_api_fixture.fulfill()
        assert isinstance(fulfillment, RedirectFulfillment)

        assert (
            fulfillment.content_link
            == "http://example.org/11234/fulfill?authentication_token=plaintext-auth-token"
        )

    def test_token_fulfill_web_reader(self, opds2_api_fixture: Opds2ApiFixture):
        """An issue's web reader gets its token resolved like anything else.

        Token auth rewrites the link on whatever fulfillment it is given. A
        reader is handed back as an OPDS entry rather than a redirect, so
        this checks that it keeps that form while its token is resolved. The
        feed advertises the entry, and a redirect would not match it.
        """
        opds2_api_fixture.queue_default_auth_token_response()
        opds2_api_fixture.mechanism.delivery_mechanism.is_streaming = True
        representation = opds2_api_fixture.mechanism.resource.representation
        representation.public_url = (
            "http://reader.example.com/issues/3c7d5e21{?authentication_token}"
        )
        representation.media_type = MediaTypes.TEXT_HTML_MEDIA_TYPE

        fulfillment = opds2_api_fixture.fulfill()

        assert isinstance(fulfillment, StreamingFulfillment)
        assert (
            fulfillment.content_link
            == "http://reader.example.com/issues/3c7d5e21?authentication_token=plaintext-auth-token"
        )
        assert (
            fulfillment.content_type
            == MediaTypes.TEXT_HTML_MEDIA_TYPE + DeliveryMechanism.STREAMING_PROFILE
        )

    def test_token_fulfill_400_response(self, opds2_api_fixture: Opds2ApiFixture):
        # non-200 response
        opds2_api_fixture.http_client.queue_response(400, content="error")
        with pytest.raises(CannotFulfill):
            opds2_api_fixture.fulfill()

    def test_token_fulfill_no_template(self, opds2_api_fixture: Opds2ApiFixture):
        # No templating in the url
        opds2_api_fixture.mechanism.resource.representation.public_url = (
            "http://example.org/11234/fulfill"
        )
        fulfillment = opds2_api_fixture.fulfill()
        assert isinstance(fulfillment, RedirectFulfillment)
        assert (
            fulfillment.content_link
            == opds2_api_fixture.mechanism.resource.representation.public_url
        )

    def test_token_fulfill_no_endpoint_config(self, opds2_api_fixture: Opds2ApiFixture):
        # No token endpoint config
        opds2_api_fixture.api.token_auth_configuration = None
        mock = MagicMock()
        opds2_api_fixture.api.fulfill_token_auth = mock
        opds2_api_fixture.fulfill()
        # we never call the token auth function
        assert mock.call_count == 0

    @pytest.mark.parametrize(
        "username,password,expect_auth",
        [
            pytest.param(None, None, False, id="no_auth"),
            pytest.param("test_user", "test_pass", True, id="with_basic_auth"),
        ],
    )
    def test_get_authentication_token(
        self,
        db: DatabaseTransactionFixture,
        http_client: MockHttpClientFixture,
        username: str | None,
        password: str | None,
        expect_auth: bool,
    ):
        # Create collection with or without credentials based on parameters
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds_settings(
                external_account_id="http://opds2.example.org/feed",
                data_source="test",
                username=username,
                password=password,
            ),
        )
        api = OPDS2API(db.session, collection)
        patron = db.patron()
        data_source = DataSource.lookup(db.session, "test", autocreate=True)

        http_client.queue_response(200, content="plaintext-auth-token")
        token = api.get_authentication_token(
            patron, data_source, "http://example.org/token"
        )

        assert token == "plaintext-auth-token"
        assert http_client.requests == ["http://example.org/token"]

        # Verify authentication was sent or not based on configuration
        request_kwargs = http_client.requests_args[0]
        if expect_auth:
            assert request_kwargs.get("auth") == (username, password)
        else:
            assert "auth" not in request_kwargs

    def test_get_authentication_token_400_response(
        self, opds2_api_fixture: Opds2ApiFixture, caplog: pytest.LogCaptureFixture
    ):
        opds2_api_fixture.http_client.queue_response(400, content="error")
        with pytest.raises(CannotFulfill):
            opds2_api_fixture.api.get_authentication_token(
                opds2_api_fixture.patron, opds2_api_fixture.data_source, ""
            )

        # Verify detailed error message is logged
        assert "Could not authenticate the patron" in caplog.text
        assert "Bad status code 400" in caplog.text
        assert "expected 2xx" in caplog.text

    def test_get_authentication_token_bad_response(
        self, opds2_api_fixture: Opds2ApiFixture, caplog: pytest.LogCaptureFixture
    ):
        opds2_api_fixture.http_client.queue_response(200, content="")
        with pytest.raises(CannotFulfill):
            opds2_api_fixture.api.get_authentication_token(
                opds2_api_fixture.patron, opds2_api_fixture.data_source, ""
            )

        # Verify detailed error message is logged
        assert "Could not authenticate the patron" in caplog.text
        assert "Empty response from" in caplog.text
        assert "expected an authentication token" in caplog.text

    def test_import_task(self) -> None:
        collection_id = MagicMock()
        force = MagicMock()
        with patch.object(opds2_celery, "import_collection") as mock_import:
            result = OPDS2API.import_task(collection_id, force)

        mock_import.s.assert_called_once_with(collection_id, force=force)
        assert result == mock_import.s.return_value

    def test_reap_task(self) -> None:
        collection_id = MagicMock()
        with patch.object(opds2_celery, "import_and_reap_not_found_chord") as mock_reap:
            result = OPDS2API.reap_task(collection_id)

        mock_reap.assert_called_once_with(collection_id)
        assert result == mock_reap.return_value

    def test_get_authentication_token_with_saml_parameters(
        self, opds2_api_fixture: Opds2ApiFixture
    ):
        """Test get_authentication_token expands SAML parameters in URL templates"""
        # Create SAML credentials with full data (entity ID and affiliation)
        attributes = [
            SAMLAttribute(
                name=SAMLAttributeType.eduPersonScopedAffiliation.name,
                values=["faculty@example.edu", "member@example.edu"],
            )
        ]
        attribute_statement = SAMLAttributeStatement(attributes)
        saml_subject = SAMLSubject(
            idp="https://idp.example.org/shibboleth",
            name_id=None,
            attribute_statement=attribute_statement,
        )

        # Create credential for the patron
        opds2_api_fixture.api.saml_credential_manager.create_saml_token(
            opds2_api_fixture.api._db, opds2_api_fixture.patron, saml_subject
        )

        # Test 1: Template with only saml_entity_id
        opds2_api_fixture.queue_default_auth_token_response()
        token = opds2_api_fixture.api.get_authentication_token(
            opds2_api_fixture.patron,
            opds2_api_fixture.data_source,
            "http://example.org/token?idp={saml_entity_id}",
        )
        assert token == "plaintext-auth-token"
        called_url = opds2_api_fixture.http_client.requests[0]
        assert (
            called_url
            == "http://example.org/token?idp=https%3A%2F%2Fidp.example.org%2Fshibboleth"
        )

        # Test 2: Template with both saml_entity_id and saml_person_scoped_affiliation
        opds2_api_fixture.http_client.requests.clear()
        opds2_api_fixture.queue_default_auth_token_response()
        token = opds2_api_fixture.api.get_authentication_token(
            opds2_api_fixture.patron,
            opds2_api_fixture.data_source,
            "http://example.org/token?idp={saml_entity_id}&affiliation={saml_person_scoped_affiliation}",
        )
        assert token == "plaintext-auth-token"
        called_url = opds2_api_fixture.http_client.requests[0]
        assert (
            called_url
            == "http://example.org/token?idp=https%3A%2F%2Fidp.example.org%2Fshibboleth&affiliation=faculty%40example.edu,member%40example.edu"
        )

    @pytest.mark.parametrize(
        "template_url,saml_subject,expected_missing",
        [
            pytest.param(
                "http://example.org/token?idp={saml_entity_id}",
                None,
                ["saml_entity_id"],
                id="no_credentials_requires_entity_id",
            ),
            pytest.param(
                "http://example.org/token?aff={saml_person_scoped_affiliation}",
                None,
                ["saml_person_scoped_affiliation"],
                id="no_credentials_requires_affiliation",
            ),
            pytest.param(
                "http://example.org/token?idp={saml_entity_id}&aff={saml_person_scoped_affiliation}",
                None,
                ["saml_entity_id", "saml_person_scoped_affiliation"],
                id="no_credentials_requires_both",
            ),
            pytest.param(
                "http://example.org/token?idp={saml_entity_id}&aff={saml_person_scoped_affiliation}",
                SAMLSubject(
                    idp="https://idp.example.org/shibboleth",
                    name_id=None,
                    attribute_statement=None,
                ),
                ["saml_person_scoped_affiliation"],
                id="has_entity_id_only_requires_both",
            ),
            pytest.param(
                "http://example.org/token?aff={saml_person_scoped_affiliation}",
                SAMLSubject(
                    idp="https://idp.example.org/shibboleth",
                    name_id=None,
                    attribute_statement=SAMLAttributeStatement(
                        [
                            SAMLAttribute(
                                name=SAMLAttributeType.givenName.name,
                                values=["John"],
                            )
                        ]
                    ),
                ),
                ["saml_person_scoped_affiliation"],
                id="has_other_attributes_but_missing_affiliation",
            ),
        ],
    )
    def test_get_authentication_token_missing_saml_credentials(
        self,
        opds2_api_fixture: Opds2ApiFixture,
        caplog: pytest.LogCaptureFixture,
        template_url: str,
        saml_subject: SAMLSubject | None,
        expected_missing: list[str],
    ):
        """Test that we fail when template requires SAML params but patron lacks them"""
        # Set up SAML credentials if provided
        if saml_subject:
            opds2_api_fixture.api.saml_credential_manager.create_saml_token(
                opds2_api_fixture.api._db, opds2_api_fixture.patron, saml_subject
            )

        # Attempt to get token should fail
        with pytest.raises(CannotFulfill):
            opds2_api_fixture.api.get_authentication_token(
                opds2_api_fixture.patron,
                opds2_api_fixture.data_source,
                template_url,
            )

        # Verify the error was logged with details about what's missing
        assert "Template requires SAML parameters" in caplog.text
        assert "is missing:" in caplog.text
        # Check each expected missing variable appears in the log (order may vary)
        for missing_var in expected_missing:
            assert missing_var in caplog.text

    def test_get_authentication_token_no_patron_id_in_template(
        self, opds2_api_fixture: Opds2ApiFixture
    ):
        """Test that we don't fetch patron_id if template doesn't need it"""
        # Queue the response
        opds2_api_fixture.queue_default_auth_token_response()

        # Mock identifier_to_remote_service to ensure it's not called
        with patch.object(
            opds2_api_fixture.patron, "identifier_to_remote_service"
        ) as mock_identifier:
            # Template has no variables, so no patron_id lookup should occur
            token = opds2_api_fixture.api.get_authentication_token(
                opds2_api_fixture.patron,
                opds2_api_fixture.data_source,
                "http://example.org/token?key=value",
            )

            # Verify identifier_to_remote_service was NOT called
            mock_identifier.assert_not_called()

        assert token == "plaintext-auth-token"
        assert len(opds2_api_fixture.http_client.requests) == 1

        # Verify the URL was called without patron_id
        called_url = opds2_api_fixture.http_client.requests[0]
        assert called_url == "http://example.org/token?key=value"

    def test_should_reap_no_reap_schedule(self, db: DatabaseTransactionFixture) -> None:
        """Test that should_reap returns False when reap_schedule is None."""
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds2_settings(),
        )

        # No reap_schedule set (default is None)
        assert OPDS2API.should_reap(collection) is False

    def test_should_reap_reap_schedule_never_reaped(
        self, db: DatabaseTransactionFixture
    ) -> None:
        """Test that should_reap returns True when schedule is set but never reaped."""
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds2_settings(
                reap_schedule="0 0 * * 1",  # Midnight every Monday
            ),
        )

        # No last_reap_time set, so should reap
        assert OPDS2API.should_reap(collection) is True

    def test_should_reap_reap_schedule_time_passed(
        self, db: DatabaseTransactionFixture
    ) -> None:
        """Test that should_reap returns True when scheduled time has passed."""
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds2_settings(
                reap_schedule="0 0 * * *",  # Daily at midnight
            ),
        )

        # Set last_reap_time to 2 days ago
        two_days_ago = utc_now() - timedelta(days=2)
        collection.integration_configuration.context_update(
            {OPDS2API.LAST_REAP_TIME_KEY: two_days_ago.isoformat()}
        )

        # Should reap since we're past the scheduled time
        assert OPDS2API.should_reap(collection) is True

    def test_should_reap_reap_schedule_time_not_passed(
        self, db: DatabaseTransactionFixture
    ) -> None:
        """Test that should_reap returns False when scheduled time has not passed."""
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds2_settings(
                reap_schedule="0 0 * * 1",  # Midnight every Monday
            ),
        )

        # Set last_reap_time to 1 minute ago
        one_minute_ago = utc_now() - timedelta(minutes=1)
        collection.integration_configuration.context_update(
            {OPDS2API.LAST_REAP_TIME_KEY: one_minute_ago.isoformat()}
        )

        # Should not reap since next Monday hasn't occurred yet
        assert OPDS2API.should_reap(collection) is False

    def test_init_no_auth(self, db: DatabaseTransactionFixture) -> None:
        """Test that OPDS2API initializes with NoAuthOpdsRequest when no credentials."""
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds2_settings(),
        )

        api = OPDS2API(db.session, collection)

        # Verify that _request is an instance of NoAuthOpdsRequest
        assert isinstance(api._request, NoAuthOpdsRequest)

    def test_init_basic_auth(self, db: DatabaseTransactionFixture) -> None:
        """Test that OPDS2API initializes with BasicAuthOpdsRequest when credentials provided."""
        collection = db.collection(
            protocol=OPDS2API,
            settings=db.opds2_settings(
                username="test_user",
                password="test_pass",
            ),
        )

        api = OPDS2API(db.session, collection)

        # Verify that _request is an instance of BasicAuthOpdsRequest
        assert isinstance(api._request, BasicAuthOpdsRequest)
