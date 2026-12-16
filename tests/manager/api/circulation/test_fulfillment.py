from unittest.mock import MagicMock, patch

import pytest
from flask import Response

from palace.util.log import LogLevel

from palace.manager.api.circulation.fulfillment import (
    DirectFulfillment,
    FetchFulfillment,
    RedirectFulfillment,
    StreamingFulfillment,
    url_fulfillment,
)
from palace.manager.sqlalchemy.model.licensing import DeliveryMechanism
from palace.manager.util.http.exception import BadResponseException
from tests.fixtures.http import MockHttpClientFixture


class TestDirectFulfillment:
    def test_response(self) -> None:
        fulfillment = DirectFulfillment("This is some content.", "text/plain")
        response = fulfillment.response()
        assert isinstance(response, Response)
        assert response.status_code == 200
        assert response.get_data(as_text=True) == "This is some content."
        assert response.content_type == "text/plain"

    def test__repr__(self) -> None:
        fulfillment = DirectFulfillment("test", "foo/bar")
        assert (
            fulfillment.__repr__()
            == "<DirectFulfillment: content_type: foo/bar, content: 4 bytes>"
        )


class TestRedirectFulfillment:
    def test_response(self) -> None:
        fulfillment = RedirectFulfillment("http://some.location", "foo/bar")
        response = fulfillment.response()
        assert isinstance(response, Response)
        assert response.status_code == 302
        assert response.headers["Location"] == "http://some.location"
        assert response.content_type != "foo/bar"
        assert response.content_type == "text/plain"

    def test__repr__(self) -> None:
        fulfillment = RedirectFulfillment("http://some.location")
        assert (
            fulfillment.__repr__()
            == "<RedirectFulfillment: content_link: http://some.location>"
        )

        fulfillment = RedirectFulfillment("http://some.location", "foo/bar")
        assert (
            fulfillment.__repr__()
            == "<RedirectFulfillment: content_link: http://some.location, content_type: foo/bar>"
        )


class TestFetchFulfillment:
    def test_fetch_fulfillment(self, http_client: MockHttpClientFixture) -> None:
        http_client.queue_response(
            204,
            content="This is some content.",
            media_type="application/xyz",
            headers={"X-Test": "test"},
        )
        fulfillment = FetchFulfillment("http://some.location", "foo/bar")
        response = fulfillment.response()
        assert isinstance(response, Response)
        # The external requests status code is passed through.
        assert response.status_code == 204
        # As is its content.
        assert response.get_data(as_text=True) == "This is some content."
        # Any content type set on the fulfillment, overrides the content type from the request.
        assert response.content_type == "foo/bar"
        assert http_client.requests == ["http://some.location"]
        assert "X-Test" not in response.headers

        # If no content type is set on the fulfillment, the content type from the request is used.
        http_client.reset_mock()
        http_client.queue_response(
            200, content="Other content.", media_type="application/xyz"
        )
        fulfillment = FetchFulfillment("http://some.other.location")
        response = fulfillment.response()
        assert isinstance(response, Response)
        assert response.status_code == 200
        assert response.get_data(as_text=True) == "Other content."
        assert response.content_type == "application/xyz"
        assert http_client.requests == ["http://some.other.location"]
        [kwargs] = http_client.requests_args
        assert kwargs["allow_redirects"] is True

        # If the content type is not set on the fulfillment, and the response does not have a content type,
        # we fall back to no content type.
        http_client.reset_mock()
        http_client.queue_response(200, content="Other content.")
        fulfillment = FetchFulfillment("http://some.other.location")
        response = fulfillment.response()
        assert isinstance(response, Response)
        assert response.content_type is None

    def test_fetch_fulfillment_include_headers(
        self, http_client: MockHttpClientFixture
    ) -> None:
        # If include_headers is set, the headers are set when the fetch is made, but
        # not included in the response.
        http_client.queue_response(
            204, content="This is some content.", media_type="application/xyz"
        )
        fulfillment = FetchFulfillment(
            "http://some.location", "foo/bar", include_headers={"X-Test": "test"}
        )
        response = fulfillment.response()
        assert isinstance(response, Response)
        assert response.status_code == 204
        assert response.get_data(as_text=True) == "This is some content."
        assert response.content_type == "foo/bar"
        assert "X-Test" not in response.headers
        assert http_client.requests == ["http://some.location"]
        [kwargs] = http_client.requests_args
        assert kwargs["headers"] is not None
        assert kwargs["headers"]["X-Test"] == "test"

    def test_fetch_fulfillment_allowed_response_codes(
        self, caplog: pytest.LogCaptureFixture, http_client: MockHttpClientFixture
    ) -> None:
        caplog.set_level(LogLevel.error)

        response_content = (
            '{"type":"http://opds-spec.org/odl/error/checkout/expired",'
            '"title":"the license has expired",'
            '"detail":"loan_term_limit_reached","status":403}'
        )
        http_client.queue_response(
            403,
            content=response_content,
            media_type="application/api-problem+json",
        )
        fulfillment = FetchFulfillment(
            "http://some.location", allowed_response_codes=["2xx"]
        )
        with pytest.raises(BadResponseException) as excinfo:
            fulfillment.response()

        assert (
            excinfo.value.problem_detail.detail
            == "The server made a request to some.location, and got an unexpected or invalid response."
        )

        assert len(caplog.records) == 1
        [record] = caplog.records

        assert (
            "Error fulfilling loan. Bad response from: http://some.location."
            in record.msg
        )

        # Verify structured data is included in the log record for CloudWatch querying.
        assert getattr(record, "palace_fulfillment_url") == "http://some.location"
        assert getattr(record, "palace_fulfillment_status_code") == 403
        # JSON responses are parsed into dicts for structured querying.
        response = getattr(record, "palace_fulfillment_response")
        assert isinstance(response, dict)
        assert response["title"] == "the license has expired"
        headers = getattr(record, "palace_fulfillment_headers")
        assert isinstance(headers, dict)
        assert headers["content-type"] == "application/api-problem+json"

    def test_fetch_fulfillment_non_json_error(
        self, caplog: pytest.LogCaptureFixture, http_client: MockHttpClientFixture
    ) -> None:
        """Non-JSON error responses are logged as raw strings."""

        caplog.set_level(LogLevel.error)
        response_content = "<html><body>Bad Gateway</body></html>"
        http_client.queue_response(
            502,
            content=response_content,
            media_type="text/html",
        )
        fulfillment = FetchFulfillment(
            "http://some.location", allowed_response_codes=["2xx"]
        )
        with pytest.raises(BadResponseException):
            fulfillment.response()

        assert len(caplog.records) == 1
        [record] = caplog.records

        assert getattr(record, "palace_fulfillment_status_code") == 502
        assert getattr(record, "palace_fulfillment_response") == response_content
        headers = getattr(record, "palace_fulfillment_headers")
        assert isinstance(headers, dict)
        assert headers["content-type"] == "text/html"

    def test__repr__(self) -> None:
        fulfillment = FetchFulfillment("http://some.location")
        assert (
            fulfillment.__repr__()
            == "<FetchFulfillment: content_link: http://some.location>"
        )

        fulfillment = FetchFulfillment("http://some.location", "foo/bar")
        assert (
            fulfillment.__repr__()
            == "<FetchFulfillment: content_link: http://some.location, content_type: foo/bar>"
        )


class TestStreamingFulfillment:
    def test_response(self) -> None:
        """Test that response() generates OPDS feed."""
        fulfillment = StreamingFulfillment("http://streaming.reader", "text/html")
        mock_circulation = MagicMock()
        mock_loan = MagicMock()
        mock_response = MagicMock(spec=Response)

        with patch("palace.manager.feed.acquisition.OPDSAcquisitionFeed") as mock_feed:
            mock_feed.single_entry_loans_feed.return_value = mock_response
            response = fulfillment.response(mock_circulation, mock_loan)

        mock_feed.single_entry_loans_feed.assert_called_once_with(
            mock_circulation, mock_loan, fulfillment=fulfillment
        )
        assert response is mock_response

    def test_streaming_profile_appended(self) -> None:
        """Test that the streaming profile is automatically appended to content type."""
        fulfillment = StreamingFulfillment("http://streaming.reader", "text/html")
        expected_content_type = "text/html" + DeliveryMechanism.STREAMING_PROFILE
        assert fulfillment.content_type == expected_content_type

    def test_streaming_profile_not_appended_when_no_content_type(self) -> None:
        """Test that no content type is set when None is passed."""
        fulfillment = StreamingFulfillment("http://streaming.reader")
        assert fulfillment.content_type is None

    def test__repr__(self) -> None:
        fulfillment = StreamingFulfillment("http://streaming.reader")
        assert (
            fulfillment.__repr__()
            == "<StreamingFulfillment: content_link: http://streaming.reader>"
        )

        fulfillment = StreamingFulfillment("http://streaming.reader", "text/html")
        expected_content_type = "text/html" + DeliveryMechanism.STREAMING_PROFILE
        assert (
            fulfillment.__repr__()
            == f"<StreamingFulfillment: content_link: http://streaming.reader, content_type: {expected_content_type}>"
        )


class TestUrlFulfillment:
    @pytest.mark.parametrize(
        "is_streaming, expected_cls, expected_content_type",
        [
            pytest.param(
                False,
                RedirectFulfillment,
                "application/pdf",
                id="a-file-redirects",
            ),
            pytest.param(
                True,
                StreamingFulfillment,
                "text/html" + DeliveryMechanism.STREAMING_PROFILE,
                id="a-reader-gets-an-opds-entry",
            ),
        ],
    )
    def test_url_fulfillment(
        self,
        is_streaming: bool,
        expected_cls: type,
        expected_content_type: str,
    ) -> None:
        """A reader is handed back as an OPDS entry, a file as a redirect."""
        mechanism = MagicMock(spec=DeliveryMechanism)
        mechanism.is_streaming = is_streaming
        content_type = "text/html" if is_streaming else "application/pdf"

        fulfillment = url_fulfillment(
            mechanism, "http://example.org/content", content_type
        )

        assert isinstance(fulfillment, expected_cls)
        assert fulfillment.content_link == "http://example.org/content"
        assert fulfillment.content_type == expected_content_type
