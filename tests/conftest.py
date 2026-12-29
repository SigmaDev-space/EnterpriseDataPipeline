"""Pytest configuration and fixtures for local and Databricks integration tests.

Local unit tests do not require Databricks authentication.
Set RUN_DATABRICKS_INTEGRATION_TESTS=1 to enable Databricks Connect.
"""

import csv
import json
import os
import pathlib
import sys
from contextlib import contextmanager

try:
    import pytest
    from databricks.connect import DatabricksSession
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession
except ImportError as exc:
    raise ImportError(
        "Test dependencies not found. Run tests using 'uv run pytest'. See https://docs.astral.sh/uv/"
    ) from exc


def _is_databricks_integration_enabled() -> bool:
    """Return whether Databricks integration tests were explicitly requested."""
    return os.getenv("RUN_DATABRICKS_INTEGRATION_TESTS", "").strip() == "1"


def _enable_fallback_compute() -> None:
    """Enable serverless compute if no compute is specified."""
    conf = WorkspaceClient().config

    if conf.serverless_compute_id or conf.cluster_id or os.environ.get("SPARK_REMOTE"):
        return

    url = "https://docs.databricks.com/dev-tools/databricks-connect/cluster-config"

    print(
        "No compute specified; falling back to serverless compute.",
        file=sys.stderr,
    )
    print(f"See {url} for manual configuration.", file=sys.stdout)

    os.environ["DATABRICKS_SERVERLESS_COMPUTE_ID"] = "auto"


@contextmanager
def _allow_stderr_output(config: pytest.Config):
    """Temporarily disable pytest output capture."""
    capman = config.pluginmanager.get_plugin("capturemanager")

    if capman:
        with capman.global_and_fixture_disabled():
            yield
    else:
        yield


def pytest_configure(config: pytest.Config) -> None:
    """Configure Databricks only when integration tests are enabled."""
    if not _is_databricks_integration_enabled():
        return

    with _allow_stderr_output(config):
        _enable_fallback_compute()

        # Initialize Spark eagerly and validate DB Connect compatibility.
        if hasattr(DatabricksSession.builder, "validateSession"):
            DatabricksSession.builder.validateSession().getOrCreate()
        else:
            DatabricksSession.builder.getOrCreate()


@pytest.fixture()
def spark() -> SparkSession:
    """Provide a Databricks Connect SparkSession for integration tests."""
    if not _is_databricks_integration_enabled():
        pytest.skip("Spark tests require Databricks integration mode. Set RUN_DATABRICKS_INTEGRATION_TESTS=1.")

    return DatabricksSession.builder.getOrCreate()


@pytest.fixture()
def load_fixture(spark: SparkSession):
    """Provide a callable to load JSON or CSV from the fixtures directory.

    Example:
        def test_using_fixture(load_fixture):
            data = load_fixture("my_data.csv")
            assert data.count() >= 1
    """

    def _loader(filename: str):
        fixture_dir = pathlib.Path(__file__).parent.parent / "fixtures"
        path = fixture_dir / filename

        if not path.is_file():
            raise FileNotFoundError(f"Fixture file not found: {path}")

        suffix = path.suffix.lower()

        if suffix == ".json":
            rows = json.loads(path.read_text(encoding="utf-8"))
            return spark.createDataFrame(rows)

        if suffix == ".csv":
            with path.open(newline="", encoding="utf-8") as file:
                rows = list(csv.DictReader(file))

            if not rows:
                raise ValueError(f"CSV fixture is empty: {path}")

            return spark.createDataFrame(rows)

        raise ValueError(f"Unsupported fixture type: {suffix}")

    return _loader
