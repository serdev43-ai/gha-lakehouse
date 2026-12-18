"""Typed settings from environment / .env (pydantic-settings).

Catalog and schema names are never hardcoded in transforms: they come from here locally and from
bundle variables on Databricks.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    databricks_host: str | None = Field(default=None, description="Workspace URL")
    databricks_token: SecretStr | None = Field(default=None, description="Personal access token")
    gha_catalog: str = Field(default="gha_dev", description="Unity Catalog catalog for this target")
    gha_sample_rate: int = Field(
        default=100, ge=1, le=100, description="Percent of repos kept by the repo-hash sample"
    )
    gha_event_types: str | None = Field(
        default=None, description="Comma-separated event-type allowlist; empty = all types"
    )
    gha_landing: Literal["local", "volume"] = Field(
        default="local", description="Where ingestion writes: local dir or the UC Volume"
    )
    gha_local_landing_dir: str = Field(default="data/landing", description="Root for local mode")
    gha_ingest_concurrency: int = Field(default=4, ge=1, le=8)
    github_token: SecretStr | None = Field(default=None, description="Optional, for enrichment")
    user_agent: str = Field(
        default="gha-lakehouse/0.1 (portfolio data pipeline)",
        description="Descriptive User-Agent for GH Archive / GitHub requests, no personal data",
    )

    def event_type_list(self) -> list[str] | None:
        if not self.gha_event_types:
            return None
        return [t.strip() for t in self.gha_event_types.split(",") if t.strip()]

    def volume_root(self) -> str:
        """Root of the landing volume for this catalog."""
        return f"/Volumes/{self.gha_catalog}/landing/gharchive"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
