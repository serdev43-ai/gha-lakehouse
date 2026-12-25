# ADR-0003: Bronze as a Lakeflow pipeline or as a job

- **Status:** proposed. The final choice needs a measurement on the Free Edition workspace.
- **Date:** 2026-12-24

## Context

Bronze reads hourly GH Archive files from a Unity Catalog Volume with Auto Loader. Databricks offers two ways to run it:

- a **Lakeflow declarative pipeline** with expectations and an event log;
- a **plain job task** that runs the same Auto Loader stream with `availableNow`.

Data-quality expectations and the `ops.pipeline_dq` view ([data-quality.md](../data-quality.md)) only exist in the pipeline option.

## Options

| | Lakeflow pipeline | Job task (current) |
|---|---|---|
| Built-in DQ expectations and event log | yes | no, checks run in `quality/` |
| Local tests without Databricks | harder | same code runs locally |
| Free Edition compute cost | unknown, not measured | measured in [sizing](../sizing.md) |

## Decision (current)

Bronze runs as a **job task**, so the same code is tested locally and in CI. The pipeline option stays open until its compute cost on Free Edition is measured. If it fits the daily quota, bronze moves to a pipeline and the expectations replace part of `quality/`.
