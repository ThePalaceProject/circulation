from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from palace.manager.api.circulation.data import LoanInfo
from palace.manager.api.circulation.exceptions import (
    CurrentlyAvailable,
    FormatNotAvailable,
    NotOnHold,
)
from palace.manager.api.circulation.fulfillment import (
    RedirectFulfillment,
    StreamingFulfillment,
)
from palace.manager.celery.tasks import opds1
from palace.manager.integration.license.opds.opds1.api import OPDSAPI
from palace.manager.sqlalchemy.constants import MediaTypes
from palace.manager.sqlalchemy.model.licensing import (
    DeliveryMechanism,
    LicensePool,
    LicensePoolDeliveryMechanism,
)
from palace.manager.sqlalchemy.model.resource import Representation, Resource
from tests.fixtures.database import DatabaseTransactionFixture


class OPDSAPIFixture:
    def __init__(self, db: DatabaseTransactionFixture):
        self.db = db
        self.session = db.session
        self.collection = db.collection(
            protocol=OPDSAPI,
            settings=db.opds_settings(
                external_account_id="http://opds2.example.org/feed",
            ),
        )
        self.api = OPDSAPI(self.session, self.collection)

        self.mock_patron = MagicMock()
        self.mock_pin = MagicMock(spec=str)
        self.mock_licensepool = MagicMock(spec=LicensePool)
        self.mock_licensepool.collection = self.collection


@pytest.fixture
def opds_api_fixture(db: DatabaseTransactionFixture) -> OPDSAPIFixture:
    return OPDSAPIFixture(db)


class TestOPDSAPI:
    def test_checkin(self, opds_api_fixture: OPDSAPIFixture) -> None:
        # Make sure we can call checkin() without getting an exception.
        # The function is a no-op for this api, so we don't need to
        # test anything else.
        opds_api_fixture.api.checkin(
            opds_api_fixture.mock_patron,
            opds_api_fixture.mock_pin,
            opds_api_fixture.mock_licensepool,
        )

    def test_release_hold(self, opds_api_fixture: OPDSAPIFixture) -> None:
        # This api doesn't support holds. So we expect an exception.
        with pytest.raises(NotOnHold):
            opds_api_fixture.api.release_hold(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
            )

    def test_place_hold(self, opds_api_fixture: OPDSAPIFixture) -> None:
        # This api doesn't support holds. So we expect an exception.
        with pytest.raises(CurrentlyAvailable):
            opds_api_fixture.api.place_hold(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
                None,
            )

    def test_update_availability(self, opds_api_fixture: OPDSAPIFixture) -> None:
        # This function is a no-op since we already know the availability
        # of the license pool for any OPDS content. So we just make sure
        # we can call it without getting an exception.
        opds_api_fixture.api.update_availability(opds_api_fixture.mock_licensepool)

    def test_checkout(self, opds_api_fixture: OPDSAPIFixture) -> None:
        # Make sure checkout returns a LoanInfo object with the correct
        # collection id.
        delivery_mechanism = MagicMock(spec=LicensePoolDeliveryMechanism)
        loan = opds_api_fixture.api.checkout(
            opds_api_fixture.mock_patron,
            opds_api_fixture.mock_pin,
            opds_api_fixture.mock_licensepool,
            delivery_mechanism,
        )
        assert isinstance(loan, LoanInfo)
        assert loan.collection_id == opds_api_fixture.mock_licensepool.collection_id

    @pytest.mark.parametrize(
        "is_streaming, expected",
        [
            # A redirect points at a URL, which anyone can follow.
            pytest.param(False, True, id="a-file-needs-no-loan"),
            # A reader is handed back as an OPDS entry built around a Loan,
            # so there is nothing to give a patron who has none.
            pytest.param(True, False, id="a-reader-needs-one"),
        ],
    )
    def test_can_fulfill_without_loan(
        self, opds_api_fixture: OPDSAPIFixture, is_streaming: bool, expected: bool
    ) -> None:
        mock_lpdm = MagicMock(spec=LicensePoolDeliveryMechanism)
        mock_lpdm.delivery_mechanism = MagicMock(spec=DeliveryMechanism)
        mock_lpdm.delivery_mechanism.is_streaming = is_streaming
        assert (
            opds_api_fixture.api.can_fulfill_without_loan(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_licensepool,
                mock_lpdm,
            )
            is expected
        )

    def test_fulfill(self, opds_api_fixture: OPDSAPIFixture) -> None:
        # We only fulfill if the requested format matches an available format
        # for the license pool.
        mock_mechanism = MagicMock(spec=DeliveryMechanism)
        # A file to hand over, not a reader to open. Say so, because a bare
        # mock answers every question truthily and fulfillment asks this one.
        mock_mechanism.is_streaming = False
        mock_lpdm = MagicMock(spec=LicensePoolDeliveryMechanism)
        mock_lpdm.delivery_mechanism = mock_mechanism

        # This license pool has no available formats.
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = []
        with pytest.raises(FormatNotAvailable):
            opds_api_fixture.api.fulfill(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
                mock_lpdm,
            )

        # This license pool has a delivery mechanism, but it's not the one
        # we're looking for.
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = [
            MagicMock(),
            MagicMock(),
        ]
        with pytest.raises(FormatNotAvailable):
            opds_api_fixture.api.fulfill(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
                mock_lpdm,
            )

        # This license pool has the delivery mechanism we're looking for, but
        # it does not have a resource.
        mock_lpdm.resource = None
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = [mock_lpdm]
        with pytest.raises(FormatNotAvailable):
            opds_api_fixture.api.fulfill(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
                mock_lpdm,
            )

        # This license pool has the delivery mechanism we're looking for, and
        # it has a resource, but the resource doesn't have a representation.
        mock_lpdm.resource = MagicMock(spec=Resource)
        mock_lpdm.resource.representation = None
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = [mock_lpdm]
        with pytest.raises(FormatNotAvailable):
            opds_api_fixture.api.fulfill(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
                mock_lpdm,
            )

        # This license pool has the delivery mechanism we're looking for, and
        # it has a resource, the resource has a representation, but the
        # representation doesn't have a URL.
        mock_lpdm.resource.representation = MagicMock(spec=Representation)
        mock_lpdm.resource.representation.public_url = None
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = [mock_lpdm]
        with pytest.raises(FormatNotAvailable):
            opds_api_fixture.api.fulfill(
                opds_api_fixture.mock_patron,
                opds_api_fixture.mock_pin,
                opds_api_fixture.mock_licensepool,
                mock_lpdm,
            )

        # This license pool has everything we need, so we can fulfill.
        mock_lpdm.resource.representation.public_url = "http://foo.com/bar.epub"
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = [
            MagicMock(),
            MagicMock(),
            mock_lpdm,
        ]
        fulfillment = opds_api_fixture.api.fulfill(
            opds_api_fixture.mock_patron,
            opds_api_fixture.mock_pin,
            opds_api_fixture.mock_licensepool,
            mock_lpdm,
        )
        assert isinstance(fulfillment, RedirectFulfillment)
        assert fulfillment.content_link == mock_lpdm.resource.representation.public_url
        assert fulfillment.content_type == mock_lpdm.resource.representation.media_type

    def test_fulfill_streaming(self, opds_api_fixture: OPDSAPIFixture) -> None:
        """A reader is fulfilled with an OPDS entry, not a redirect.

        The feed gives a streaming mechanism an OPDS entry indirection, so
        the client is told to fetch an entry and read the reader's link out
        of it. Handing back a redirect would not match what was advertised.
        """
        mock_mechanism = MagicMock(spec=DeliveryMechanism)
        mock_mechanism.is_streaming = True
        mock_lpdm = MagicMock(spec=LicensePoolDeliveryMechanism)
        mock_lpdm.delivery_mechanism = mock_mechanism
        mock_lpdm.resource.representation = MagicMock(spec=Representation)
        mock_lpdm.resource.representation.public_url = "http://foo.com/reader"
        mock_lpdm.resource.representation.media_type = MediaTypes.TEXT_HTML_MEDIA_TYPE
        opds_api_fixture.mock_licensepool.available_delivery_mechanisms = [mock_lpdm]

        fulfillment = opds_api_fixture.api.fulfill(
            opds_api_fixture.mock_patron,
            opds_api_fixture.mock_pin,
            opds_api_fixture.mock_licensepool,
            mock_lpdm,
        )

        assert isinstance(fulfillment, StreamingFulfillment)
        assert fulfillment.content_link == "http://foo.com/reader"
        # The reader's media type picks up the streaming profile, which is
        # how the client tells a reader from a file of the same media type.
        assert (
            fulfillment.content_type
            == MediaTypes.TEXT_HTML_MEDIA_TYPE + DeliveryMechanism.STREAMING_PROFILE
        )

    def test_import_task(self) -> None:
        collection_id = MagicMock()
        force = MagicMock()
        with patch.object(opds1, "import_collection") as mock_import:
            result = OPDSAPI.import_task(collection_id, force)

        mock_import.s.assert_called_once_with(collection_id, force=force)
        assert result == mock_import.s.return_value

    def test_reap_task(self) -> None:
        collection_id = MagicMock()
        with patch.object(opds1, "import_and_reap_not_found_chord") as mock_reap:
            result = OPDSAPI.reap_task(collection_id)

        mock_reap.assert_called_once_with(collection_id)
        assert result == mock_reap.return_value
