"""gha-lakehouse: GH Archive -> Databricks medallion lakehouse."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("gha-lakehouse")
except PackageNotFoundError:  # running from a source tree without install
    __version__ = "0.0.0"
