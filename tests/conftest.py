import os
import sys
import types

import pytest

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

try:
    import delta.tables  # noqa: F401
except ImportError:
    sys.modules["delta"] = types.ModuleType("delta")
    sys.modules["delta.tables"] = types.ModuleType("delta.tables")
    sys.modules["delta.tables"].DeltaTable = object


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    activa = SparkSession.getActiveSession()
    if activa is not None:
        return activa
    return (SparkSession.builder.master("local[1]")
            .appName("tests")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


@pytest.fixture
def logger():
    import logging
    return logging.LoggerAdapter(logging.getLogger("tests"), {"run_id": "test"})
