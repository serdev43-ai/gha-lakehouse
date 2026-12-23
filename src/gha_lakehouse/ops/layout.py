"""Where tables live: Unity Catalog names on Databricks, Delta paths in the local lake.

Transforms never build names themselves; job entrypoints get a Layout and ask it.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Layout:
    catalog: str | None = None  # Databricks: tables are <catalog>.<schema>.<name>
    lake_root: str | None = None  # local: tables are <lake_root>/<schema>/<name>
    checkpoint_root: str | None = None  # Databricks: a Volume path, e.g. /Volumes/c/ops/checkpoints

    def __post_init__(self) -> None:
        if (self.catalog is None) == (self.lake_root is None):
            raise ValueError("give exactly one of catalog or lake_root")

    @classmethod
    def local(cls, lake_root: str) -> Layout:
        return cls(lake_root=lake_root.rstrip("/"))

    def table(self, schema: str, name: str) -> str:
        if self.lake_root:
            return f"{self.lake_root}/{schema}/{name}"
        return f"{self.catalog}.{schema}.{name}"

    def checkpoint(self, name: str) -> str:
        if self.lake_root:
            return f"{self.lake_root}/_checkpoints/{name}"
        if not self.checkpoint_root:
            raise ValueError("checkpoint_root is required on Databricks")
        return f"{self.checkpoint_root.rstrip('/')}/{name}"


def sql_str(value: str) -> str:
    """A SQL string literal: quotes and backslashes escaped."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
