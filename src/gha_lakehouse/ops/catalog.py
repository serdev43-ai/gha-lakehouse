"""Create the target's Unity Catalog catalog before `bundle deploy` (bundles manage the schemas and
volumes inside it, see resources/uc.yml). Idempotent: an existing catalog is left untouched."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from gha_lakehouse.ops.layout import sql_str

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

COMMENT = (
    "gha-lakehouse: GH Archive medallion lakehouse (schemas and volumes managed by the bundle)"
)


def ensure_catalog(w: WorkspaceClient, name: str) -> bool:
    """Returns True when the catalog was created, False when it already existed.

    Workspaces on Default Storage (Free Edition) refuse the catalogs API with InvalidState, because
    the metastore has no storage root. CREATE CATALOG on a SQL warehouse works there.
    """
    from databricks.sdk.errors import InvalidState, NotFound

    try:
        w.catalogs.get(name)
        return False
    except NotFound:
        pass
    try:
        w.catalogs.create(name=name, comment=COMMENT)
    except InvalidState:
        _create_with_sql(w, name)
    return True


def _create_with_sql(w: WorkspaceClient, name: str) -> None:
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState

    if not re.fullmatch(r"\w+", name):
        raise ValueError(f"not a plain catalog name: {name!r}")
    warehouse = next(iter(w.warehouses.list()), None)
    if warehouse is None or warehouse.id is None:
        raise RuntimeError("no SQL warehouse to run CREATE CATALOG on")
    resp = w.statement_execution.execute_statement(
        statement=f"CREATE CATALOG IF NOT EXISTS `{name}` COMMENT {sql_str(COMMENT)}",
        warehouse_id=warehouse.id,
        wait_timeout="50s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
    )
    state = resp.status.state if resp.status else None
    if state != StatementState.SUCCEEDED:
        raise RuntimeError(f"CREATE CATALOG {name}: {state} {resp.status and resp.status.error}")
