# tests/test_dag_structure.py

import sys
import pytest

# ----------------------------------------------------------------------
# SKIP ON WINDOWS
# ----------------------------------------------------------------------
# Airflow relies on POSIX features like os.register_at_fork,
# which are missing on Windows. To avoid crashes, we skip the
# entire test module if the platform is Windows.
# ----------------------------------------------------------------------
if sys.platform.startswith("win"):
    pytest.skip(
        "DagBag tests are not supported on Windows. "
        "Run inside Linux/WSL2 or Docker.",
        allow_module_level=True
    )

from airflow.models import DagBag


# ----------------------------------------------------------------------
# FIXTURE: Load all DAGs once for the module
# ----------------------------------------------------------------------
@pytest.fixture(scope="module")
def dag_bag():
    """Load all DAGs from the dags/ folder for testing."""
    return DagBag(dag_folder="dags", include_examples=False)


# ----------------------------------------------------------------------
# TESTS
# ----------------------------------------------------------------------
def test_dag_import_errors(dag_bag):
    """Ensure there are no DAG import errors."""
    assert len(dag_bag.import_errors) == 0, (
        f"DAG import failures detected: {dag_bag.import_errors}"
    )


def test_dags_loaded(dag_bag):
    """Ensure at least one DAG is loaded from the folder."""
    assert len(dag_bag.dags) > 0, "No DAGs were loaded from the dags folder"


@pytest.mark.parametrize("dag_id", [
    "malaria_data_pipeline_v3",   # Replace or add more DAG IDs as needed
])
def test_specific_dags_exist(dag_bag, dag_id):
    """Ensure specific DAGs are present in DagBag."""
    assert dag_id in dag_bag.dags, f"DAG '{dag_id}' not found in dag_bag"
