"""Create the target's Unity Catalog catalog before `bundle deploy` (bundles manage the schemas and
volumes inside it, see resources/uc.yml). Idempotent: an existing catalog is left untouched."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

COMMENT = (
    "gha-lakehouse: GH Archive medallion lakehouse (schemas and volumes managed by the bundle)"
)


def ensure_catalog(w: WorkspaceClient, name: str) -> bool:
    """Returns True when the catalog was created, False when it already existed."""
    from databricks.sdk.errors import NotFound

    try:
        w.catalogs.get(name)
        return False
    except NotFound:
        w.catalogs.create(name=name, comment=COMMENT)
        return True
