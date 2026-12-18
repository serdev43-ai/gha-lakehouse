"""Typed settings from environment / .env (pydantic-settings).

Catalog and schema names are never hardcoded in transforms: they come from here locally and from
bundle variables on Databricks.
"""

from __future__ import annotations

from functools import lru_cache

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
    github_token: SecretStr | None = Field(default=None, description="Optional, for enrichment")
    user_agent: str = Field(
        default="gha-lakehouse/0.1 (portfolio data pipeline)",
        description="Descriptive User-Agent for GH Archive / GitHub requests, no personal data",
    )

    def volume_root(self) -> str:
        """Root of the landing volume for this catalog."""
        return f"/Volumes/{self.gha_catalog}/landing/gharchive"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
