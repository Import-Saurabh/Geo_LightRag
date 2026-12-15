"""Pytest configuration and global fixtures for isolated PostgreSQL testing."""
import os
import shutil
import tempfile
from pathlib import Path

import pytest

from server.config import settings

# Disable background scheduler during all test executions to prevent live network calls
settings.scheduler_enabled = False
# Disable kuzu for general tests unless explicitly tested
settings.use_kuzu = False

_test_pg_dir = Path(tempfile.mkdtemp(prefix="newsgraph_pgtest_"))
_explicit_test_dsn = os.environ.get("TEST_DATABASE_URL")

if _explicit_test_dsn:
    settings.database_url = _explicit_test_dsn
else:
    settings.database_url = None
    settings.pg_data_dir = _test_pg_dir

from server.database import close_db_connection, init_db

init_db(seed=True)


@pytest.fixture(scope="session", autouse=True)
def cleanup_test_db():
    yield
    close_db_connection()
    try:
        shutil.rmtree(_test_pg_dir, ignore_errors=True)
    except Exception:
        pass
