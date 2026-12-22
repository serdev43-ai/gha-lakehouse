"""Login-based bot rules (pure Python twin of the Spark expression)."""

from __future__ import annotations

import pytest

from gha_lakehouse.silver.bots import classify_login, known_bot_logins

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("login", "expected"),
    [
        ("dependabot[bot]", (True, "suffix_bot")),
        ("GitHub-Actions[BOT]", (True, "suffix_bot")),
        ("renovate-bot", (True, "known_list")),
        ("BrewTestBot", (True, "machine_name")),
        ("cl-dev-bot", (True, "machine_name")),
        ("swift-ci", (True, "machine_name")),
        ("k8s-ci-robot", (True, "machine_name")),
        ("solace-re-bot-1", (True, "machine_name")),
        ("robotics-lab", (False, None)),  # human false-positive guards
        ("RyanTalbot", (False, None)),
        ("Talbot", (False, None)),
        ("jean-marci", (False, None)),
        ("abbot", (False, None)),
        ("botanist", (False, None)),
        (None, (False, None)),
        ("", (False, None)),
    ],
)
def test_classify_login(login: str | None, expected: tuple[bool, str | None]) -> None:
    assert classify_login(login) == expected


def test_seed_loaded_and_lowercase() -> None:
    logins = known_bot_logins()
    assert "dependabot-preview" in logins
    assert all(login == login.lower() for login in logins)
