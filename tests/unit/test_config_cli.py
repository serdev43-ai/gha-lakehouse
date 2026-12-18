"""Unit tests for settings and the CLI skeleton."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from gha_lakehouse.cli import app
from gha_lakehouse.ops.config import Settings

pytestmark = pytest.mark.unit


def test_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GHA_CATALOG", "gha_prod")
    monkeypatch.setenv("GHA_SAMPLE_RATE", "5")
    monkeypatch.setenv("DATABRICKS_TOKEN", "fake-token-for-tests")
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.gha_catalog == "gha_prod"
    assert s.gha_sample_rate == 5
    assert s.volume_root() == "/Volumes/gha_prod/landing/gharchive"
    assert "fake-token-for-tests" not in repr(s)


def test_sample_rate_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GHA_SAMPLE_RATE", "0")
    with pytest.raises(ValueError):
        Settings(_env_file=None)  # type: ignore[call-arg]


def test_cli_config_masks_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    from gha_lakehouse.ops import config

    monkeypatch.setenv("DATABRICKS_TOKEN", "fake-token-for-tests")
    config.get_settings.cache_clear()
    result = CliRunner().invoke(app, ["config"])
    config.get_settings.cache_clear()
    assert result.exit_code == 0
    assert "fake-token-for-tests" not in result.output
    assert "databricks_token=**********" in result.output


def test_cli_version() -> None:
    result = CliRunner().invoke(app, ["version"])
    assert result.exit_code == 0
    assert result.output.strip()
