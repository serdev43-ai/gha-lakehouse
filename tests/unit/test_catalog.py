"""ensure_catalog: catalogs API first, CREATE CATALOG on a warehouse for Default Storage."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import InvalidState, NotFound
from databricks.sdk.service.sql import StatementState

from gha_lakehouse.ops.catalog import ensure_catalog


def _client(state: StatementState = StatementState.SUCCEEDED) -> MagicMock:
    w = MagicMock()
    w.catalogs.get.side_effect = NotFound("no such catalog")
    w.warehouses.list.return_value = iter([SimpleNamespace(id="wh1")])
    w.statement_execution.execute_statement.return_value = SimpleNamespace(
        status=SimpleNamespace(state=state, error=None)
    )
    return w


def test_existing_catalog_is_left_alone() -> None:
    w = MagicMock()
    assert ensure_catalog(w, "gha_dev") is False
    w.catalogs.create.assert_not_called()


def test_api_is_used_when_it_works() -> None:
    w = _client()
    assert ensure_catalog(w, "gha_dev") is True
    w.statement_execution.execute_statement.assert_not_called()


def test_default_storage_falls_back_to_sql() -> None:
    w = _client()
    w.catalogs.create.side_effect = InvalidState("Metastore storage root URL does not exist")
    assert ensure_catalog(w, "gha_dev") is True
    call = w.statement_execution.execute_statement.call_args.kwargs
    assert call["warehouse_id"] == "wh1"
    assert call["statement"].startswith("CREATE CATALOG IF NOT EXISTS `gha_dev`")


def test_failed_statement_and_odd_names_raise() -> None:
    w = _client(StatementState.FAILED)
    w.catalogs.create.side_effect = InvalidState("Metastore storage root URL does not exist")
    with pytest.raises(RuntimeError, match="CREATE CATALOG gha_dev"):
        ensure_catalog(w, "gha_dev")
    with pytest.raises(ValueError, match="plain catalog name"):
        ensure_catalog(w, "gha`; DROP")
