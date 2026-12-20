"""DQ failure drill on the local lake (docs/runbook.md).

inject <schema/table>: append one existing row again (a duplicate key), remember the good version.
restore <schema/table>: RESTORE the table to that version.
Usage (in the dev container): uv run python scripts/dq_drill.py inject silver/events_core
"""

from __future__ import annotations

import sys
from pathlib import Path

from gha_lakehouse.ops.spark import local_spark


def main(action: str, table: str = "silver/events_core", lake: str = "data/lake") -> None:
    root = str(Path(lake).resolve())
    target = f"delta.`{root}/{table}`"
    state = Path(root) / "_drill" / table.replace("/", ".")
    spark = local_spark(warehouse=f"{root}/_warehouse")
    spark.sparkContext.setLogLevel("ERROR")
    if action == "inject":
        row = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()
        assert row is not None
        state.parent.mkdir(parents=True, exist_ok=True)
        state.write_text(str(row.version))
        spark.sql(f"INSERT INTO {target} SELECT * FROM {target} LIMIT 1")
        print(f"injected 1 duplicate row into {table} (good version {row.version})")
    elif action == "restore":
        version = int(state.read_text())
        spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF {version}")
        print(f"restored {table} to version {version}")
    else:
        raise SystemExit(f"unknown action {action!r}: use inject or restore")


if __name__ == "__main__":
    main(*sys.argv[1:])
