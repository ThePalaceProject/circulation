import json
import logging
import os
from contextlib import AbstractContextManager, nullcontext
from typing import Any

import pytest
from dependency_injector.wiring import Provide
from pydantic_settings import PydanticBaseSettingsSource
from pytest import MonkeyPatch

from palace.manager.core.config import CannotLoadConfiguration
from palace.manager.integration.settings import BaseSettings
from palace.manager.service.sitewide import (
    SitewideConfiguration,
    periodicals_enabled,
)
from tests.fixtures.services import ServicesFixture


class SitewideConfigurationFixture:
    def __init__(self, monkeypatch: MonkeyPatch):
        self.monkeypatch = monkeypatch

        # Make sure the environment is empty before we start
        for key in os.environ.keys():
            if key.startswith("PALACE_"):
                monkeypatch.delenv(key)

        # Patch the customise_sources method to make sure we only use the mock env
        monkeypatch.setattr(
            SitewideConfiguration,
            "settings_customise_sources",
            self.customize_sources,
            raising=False,
        )

        # Add the settings we need in order to be able to instantiate the configuration
        monkeypatch.setenv("PALACE_BASE_URL", "http://example.com")
        monkeypatch.setenv(
            "PALACE_SECRET_KEY", "a very long and complicated secret key"
        )

    @classmethod
    def customize_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (env_settings,)

    def set(self, key: str, value: str | None) -> None:
        if value is None:
            self.delete(key)
        else:
            self.monkeypatch.setenv(key, value)

    def delete(self, key: str) -> None:
        self.monkeypatch.delenv(key, raising=False)

    def get_context_manager(self, expected: Any) -> AbstractContextManager:
        if isinstance(expected, type) and issubclass(expected, Exception):
            return pytest.raises(expected)
        else:
            return nullcontext()


@pytest.fixture()
def sitewide_configuration_fixture(
    monkeypatch: MonkeyPatch,
) -> SitewideConfigurationFixture:
    return SitewideConfigurationFixture(monkeypatch)


class TestSitewideConfiguration:
    @pytest.mark.parametrize(
        "url, expected",
        [
            ("http://example.com", "http://example.com"),
            ("http://example.com/", "http://example.com"),
            ("http://example.com/foo/bar/", "http://example.com/foo/bar"),
            ("missing scheme", CannotLoadConfiguration),
            (None, None),
        ],
    )
    def test_base_url(
        self,
        sitewide_configuration_fixture: SitewideConfigurationFixture,
        url: str | None,
        expected: str | type[Exception],
    ):
        sitewide_configuration_fixture.set("PALACE_BASE_URL", url)

        context = sitewide_configuration_fixture.get_context_manager(expected)
        with context:
            config = SitewideConfiguration()
            assert config.base_url == expected

    @pytest.mark.parametrize(
        "patron_web_hostnames, expected",
        [
            (None, []),
            ("foo", CannotLoadConfiguration),
            ("*", "*"),
            ("http://test.com", ["http://test.com"]),
            ("http://test.com/path", CannotLoadConfiguration),
            ("http://x.com|http://y.com/", ["http://x.com", "http://y.com"]),
            ("http://x.com/ |   http://y.com ", ["http://x.com", "http://y.com"]),
            ("http://x.com/ |   http://y.com/path ", CannotLoadConfiguration),
        ],
    )
    def test_patron_web_hostnames(
        self,
        sitewide_configuration_fixture: SitewideConfigurationFixture,
        patron_web_hostnames: str | None,
        expected: str | type[Exception] | list[str],
    ):
        sitewide_configuration_fixture.set(
            "PALACE_PATRON_WEB_HOSTNAMES", patron_web_hostnames
        )

        context = sitewide_configuration_fixture.get_context_manager(expected)
        with context:
            config = SitewideConfiguration()
            assert config.patron_web_hostnames == expected

    @pytest.mark.parametrize(
        "web_catalog_default_url, expected",
        [
            pytest.param(None, None, id="unset"),
            pytest.param(
                "https://catalog.example.com",
                "https://catalog.example.com",
                id="host-only",
            ),
            pytest.param(
                "https://catalog.example.com/",
                "https://catalog.example.com",
                id="trailing-slash-stripped",
            ),
            pytest.param(
                "https://catalog.example.com/lib/",
                "https://catalog.example.com/lib",
                id="path-allowed",
            ),
            pytest.param(
                "catalog.example.com", CannotLoadConfiguration, id="missing-scheme"
            ),
        ],
    )
    def test_web_catalog_default_url(
        self,
        sitewide_configuration_fixture: SitewideConfigurationFixture,
        web_catalog_default_url: str | None,
        expected: str | None | type[Exception],
    ) -> None:
        sitewide_configuration_fixture.set(
            "PALACE_WEB_CATALOG_DEFAULT_URL", web_catalog_default_url
        )

        context = sitewide_configuration_fixture.get_context_manager(expected)
        with context:
            config = SitewideConfiguration()
            assert config.web_catalog_default_url == expected

    @pytest.mark.parametrize(
        "web_catalog_default_url, patron_web_default_url, expected, expected_warning",
        [
            pytest.param(
                None,
                "https://old.example.com/lib/",
                "https://old.example.com/lib",
                "PALACE_PATRON_WEB_DEFAULT_URL is deprecated. Rename it to "
                "PALACE_WEB_CATALOG_DEFAULT_URL.",
                id="deprecated-url-is-used-when-new-url-is-unset",
            ),
            pytest.param(
                "https://new.example.com",
                "https://old.example.com",
                "https://new.example.com",
                "PALACE_PATRON_WEB_DEFAULT_URL is deprecated and is ignored, since "
                "PALACE_WEB_CATALOG_DEFAULT_URL is also set. Remove "
                "PALACE_PATRON_WEB_DEFAULT_URL.",
                id="new-url-wins",
            ),
            pytest.param(
                "https://new.example.com",
                None,
                "https://new.example.com",
                None,
                id="no-warning-without-deprecated-url",
            ),
        ],
    )
    def test_deprecated_patron_web_default_url(
        self,
        sitewide_configuration_fixture: SitewideConfigurationFixture,
        caplog: pytest.LogCaptureFixture,
        web_catalog_default_url: str | None,
        patron_web_default_url: str | None,
        expected: str,
        expected_warning: str | None,
    ) -> None:
        sitewide_configuration_fixture.set(
            "PALACE_WEB_CATALOG_DEFAULT_URL", web_catalog_default_url
        )
        sitewide_configuration_fixture.set(
            "PALACE_PATRON_WEB_DEFAULT_URL", patron_web_default_url
        )
        caplog.set_level(logging.WARNING)

        config = SitewideConfiguration()

        assert config.web_catalog_default_url == expected
        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        assert warnings == ([expected_warning] if expected_warning else [])

    @pytest.mark.parametrize(
        "quicksight_authorized_arns, expected",
        [
            ("invalid json", CannotLoadConfiguration),
            (json.dumps(["a", "b"]), CannotLoadConfiguration),
            (json.dumps({"a": "b"}), CannotLoadConfiguration),
            (json.dumps({"a": ["b", "c"]}), {"a": ["b", "c"]}),
        ],
    )
    def test_quicksight_authorized_arns(
        self,
        sitewide_configuration_fixture: SitewideConfigurationFixture,
        quicksight_authorized_arns: str | None,
        expected: dict[str, str] | None | type[Exception],
    ):
        sitewide_configuration_fixture.set(
            "PALACE_QUICKSIGHT_AUTHORIZED_ARNS",
            quicksight_authorized_arns,
        )
        context = sitewide_configuration_fixture.get_context_manager(expected)
        with context:
            config = SitewideConfiguration()
            assert config.quicksight_authorized_arns == expected


class TestPeriodicalsEnabled:
    def test_an_unwired_container_hides_periodicals(self) -> None:
        # Before the container is wired, the injected value is the Provide
        # marker, which is truthy. Passing it explicitly is the same value
        # injection would supply then, and it does not depend on whether some
        # earlier test in this session wired the container.
        marker = Provide["config.sitewide.periodicals_enabled"]
        assert bool(marker) is True
        assert periodicals_enabled(enabled=marker) is False

    @pytest.mark.parametrize("enabled", [True, False])
    def test_reads_the_wired_value(
        self, services_fixture: ServicesFixture, enabled: bool
    ) -> None:
        services_fixture.set_sitewide_config_option("periodicals_enabled", enabled)
        assert periodicals_enabled() is enabled

    def test_nothing_but_true_counts_as_on(self) -> None:
        # The comparison against True, rather than a plain truth test, is what
        # makes the two cases above come out the way they do. Changing it to
        # bool(enabled) would reveal periodicals wherever the container has not
        # been wired.
        assert periodicals_enabled(enabled="false") is False  # type: ignore[arg-type] # a truthy non-bool is the point
        assert periodicals_enabled(enabled=1) is False  # type: ignore[arg-type] # a truthy non-bool is the point
