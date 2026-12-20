"""Data-quality parts that need no Spark: anomaly detection, hour parsing, contracts on disk."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from gha_lakehouse.quality.checks import CheckResult, hourly_anomalies
from gha_lakehouse.quality.contract import available_contracts, load_contract
from gha_lakehouse.quality.runner import DQGateError, hours_to_evaluate, parse_source_hour

pytestmark = pytest.mark.unit
DAY = datetime(2026, 1, 14)


def week_of_counts(value: int = 1000, jitter: int = 20) -> dict[datetime, int]:
    start = DAY - timedelta(days=7)
    return {start + timedelta(hours=i): value + (i % 5 - 2) * jitter for i in range(7 * 24)}


def test_anomaly_passes_for_normal_hours() -> None:
    counts = week_of_counts()
    today = [DAY + timedelta(hours=h) for h in range(3)]
    counts.update({h: 1010 for h in today})
    r = hourly_anomalies(counts, "t", today)
    assert (r.status, r.observed) == ("pass", 0.0)


def test_anomaly_flags_spike_and_missing_hour() -> None:
    counts = week_of_counts()
    today = [DAY + timedelta(hours=h) for h in range(3)]
    counts.update({today[0]: 1000, today[1]: 5000})  # today[2] has no rows
    r = hourly_anomalies(counts, "t", today)
    assert (r.status, r.observed) == ("fail", 2.0)
    assert "2026-01-14-1" in r.details and "missing ['2026-01-14-2']" in r.details


def test_anomaly_skips_without_baseline_but_still_flags_missing() -> None:
    today = [DAY + timedelta(hours=h) for h in range(2)]
    assert hourly_anomalies({today[0]: 5, today[1]: 7}, "t", today).status == "skip"
    assert hourly_anomalies({today[0]: 5}, "t", today).status == "fail"


def test_anomaly_flat_baseline_uses_relative_band() -> None:
    counts = {DAY - timedelta(hours=i + 1): 100 for i in range(48)}  # MAD = 0
    assert hourly_anomalies({**counts, DAY: 140}, "t", [DAY]).status == "pass"
    assert hourly_anomalies({**counts, DAY: 160}, "t", [DAY]).status == "fail"


def test_parse_source_hour_and_evaluation_window() -> None:
    assert parse_source_hour("2026-01-14-7") == DAY + timedelta(hours=7)
    assert parse_source_hour("not-an-hour") is None
    counts = {DAY + timedelta(hours=h): 1 for h in (14, 15, 17)}
    # starts at the first ingested hour, not midnight; hour 16 is included (and missing)
    assert [h.hour for h in hours_to_evaluate(counts)] == [14, 15, 16, 17]
    longer = {DAY - timedelta(hours=1): 1, DAY + timedelta(hours=2): 1}
    assert [h.hour for h in hours_to_evaluate(longer)] == [0, 1, 2]  # latest day from midnight
    assert hours_to_evaluate({}) == []


def test_every_contract_loads_with_a_grain_and_owner() -> None:
    names = available_contracts()
    assert names == [
        "bronze.gha_events",
        "gold.fct_pull_request",
        "gold.fct_repo_daily_activity",
        "silver.events_core",
        "silver.pull_request_events",
    ]
    for name in names:
        c = load_contract(name)
        assert c.table == name and c.owner and c.grain and c.columns
        assert set(c.primary_key) <= {col.name for col in c.columns}


def test_gate_error_names_blocking_checks() -> None:
    r = CheckResult("silver.events_core", "unique:event_id", "error", "fail", 1.0, "0")
    assert r.blocking
    assert not CheckResult("t", "c", "warn", "fail", 1.0, "0").blocking
    assert "silver.events_core:unique:event_id" in str(DQGateError([r]))
