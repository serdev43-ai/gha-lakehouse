# ADR-0007: Deployment as code: one Asset Bundle, one catalog per target, PAT auth

- **Status:** accepted for `dev`, deployed to a Free Edition workspace on 2026-12-23. `prod` and the CI deploy are not tried yet.
- **Date:** 2026-12-20, updated 2026-12-23

## Context

Every Databricks object (jobs, schemas, volumes, later the dashboard) must be deployed from git to `dev` and `prod`, by GitHub Actions, with an approval for `prod`.

Constraints:
- Free Edition has no account console or account-level APIs, and sign-in is limited to email OTP, Google and Microsoft (no SSO or SCIM). Source: the [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) page, updated 2026-11-16.
- The code addresses tables as `<catalog>.<schema>.<table>` with fixed schema names (`bronze`, `silver`, `gold`, `ops`, `landing`).

## Decisions

1. **One bundle** (`databricks.yml` + `resources/`) defines:
   - the schemas and volumes (`resources/uc.yml`);
   - the jobs `gha_daily`, `gha_backfill` and `gha_maintenance` (`resources/jobs/`).

   `gha_benchmark` arrives in Phase 8 and the dashboard in Phase 9. Tasks are `python_wheel_task`s that call the `gha-task` entry point of the wheel the bundle builds (`artifacts`: `uv build --wheel`, `dynamic_version: true`). They run on serverless environment version 6, the latest in the docs (2026-12-09), set by the variable `environment_version`.
2. **One catalog per target** (`gha_dev`, `gha_prod`) rather than schema prefixes.
   - The same code and contracts work in both targets.
   - `experimental.skip_name_prefix_for_schema: true` keeps development mode from renaming the schemas. An empty
     `presets.name_prefix` does not: CLI 1.32.0 treats it as unset (`dev_<user>_bronze`, seen on 2026-12-23).
   - Development mode still pauses schedules and marks resources as development.
   - The catalog itself is created before deploy by `gha ensure-catalog` (databricks-sdk, idempotent). Bundles manage what is inside it.
   - Free Edition uses Default Storage: the catalogs API refuses to create a catalog (`InvalidState`), but `CREATE CATALOG` on the SQL warehouse works. `ensure-catalog` tries the API and falls back to SQL.
3. **Auth: a short-lived PAT** stored as `DATABRICKS_TOKEN` in the GitHub Environments `dev` and `prod`, together with `DATABRICKS_HOST` and `ALERT_EMAIL`.
   - OAuth M2M needs a service principal, and GitHub OIDC federation needs an account-level federation policy. Neither is documented for Free Edition, which has no account console. **Verify** in the workspace (Settings → Identity and access) before adopting either.
   - Rotation: create a PAT with the shortest practical lifetime (≤ 30 days), update both environment secrets, revoke the old one. A calendar reminder lives with the owner.
   - Local deploys need no token: `databricks auth login` (OAuth in the browser) works on Free Edition and was used for the first `dev` deploy.
4. **`run_as` in prod** is the deploying user (`${workspace.current_user.userName}`), with `CAN_MANAGE` for that user. Without service principals there is no other identity to run as.
5. **GitHub Actions** (`.github/workflows/deploy.yml`):
   - a push to `main` deploys `dev`;
   - a `v*` tag or a manual run with `target=prod` deploys `prod` through the `prod` Environment, whose required reviewer is the owner (a repo setting);
   - steps: `gha ensure-catalog` → `bundle validate` → `bundle deploy --auto-approve` → `bundle summary` into the step summary, with the workspace URL removed;
   - off until the repo variable `DEPLOY_ENABLED=true` is set;
   - never runs for pull requests.
6. **Offline validation.** `databricks bundle validate` needs real credentials: CLI 1.32.0 fails with "cannot configure default credentials" for a host without auth (tried 2026-12-20). So CI (no secrets) instead:
   - validates every bundle YAML file against the JSON schema from `databricks bundle schema`;
   - checks every job DAG against the code: the commands and options exist, dependencies exist, DQ tasks gate each layer;
   - builds the wheel and checks its entry point and package data (`tests/unit/test_bundle.py`, `make bundle-check`).

   The real `bundle validate` runs in `deploy.yml`, where secrets exist.
7. **Terraform (optional in the spec) is not added.** With no account-level API on Free Edition, Terraform could only manage workspace-level UC objects that the bundle already owns (schemas, volumes). Two tools owning the same schemas would fight over them. If grants are needed, they go in the bundle's `grants` blocks.

## Consequences

- Every Databricks object of this project is in git. Anything found in the workspace that is not in the bundle is drift: check it with `databricks jobs list` after the first deploy.
- The prod jobs stop if the owner's user is removed or the PAT expires. Expiry shows up as a failed scheduled run and email. Rotation is documented above.
- Open items need the workspace:
  - `bundle deploy` for `prod`;
  - the deploy workflow with a real token.

  They are tracked in [free-edition-limits.md](../free-edition-limits.md).
