"""Tests for the capacity-pool operator CLI."""

import os

import pytest
from click.testing import CliRunner

from tasktiger.capacity.cli import cli

COORDINATOR_PORT = int(os.environ.get("CAPACITY_COORDINATOR_PORT", "6381"))
TEST_DB = int(os.environ.get("REDIS_DB", "7"))


@pytest.fixture
def coordinator_url():
    import redis as redis_lib

    conn = redis_lib.Redis(port=COORDINATOR_PORT, db=TEST_DB, decode_responses=True)
    conn.flushdb()
    yield f"redis://localhost:{COORDINATOR_PORT}/{TEST_DB}"
    conn.flushdb()
    conn.close()


def test_quota_set_and_get(cli_runner, coordinator_url):
    result = cli_runner.invoke(
        cli,
        ["--coordinator", coordinator_url, "quota", "set", "line-a", "40"],
    )
    assert result.exit_code == 0, result.output
    assert '"quota": 40' in result.output
    assert '"used": 0' in result.output
    assert '"remaining": 40' in result.output

    result = cli_runner.invoke(
        cli, ["--coordinator", coordinator_url, "quota", "get", "line-a"]
    )
    assert result.exit_code == 0
    assert '"configured": true' in result.output


def test_backend_lifecycle(cli_runner, coordinator_url):
    result = cli_runner.invoke(
        cli,
        [
            "--coordinator",
            coordinator_url,
            "backend",
            "add",
            "redis-a",
            f"redis://localhost:6379/{TEST_DB}",
            "inspection",
        ],
    )
    assert result.exit_code == 0, result.output
    assert '"status": "active"' in result.output

    result = cli_runner.invoke(
        cli,
        ["--coordinator", coordinator_url, "backend", "deactivate", "redis-a"],
    )
    assert result.exit_code == 0
    assert "draining" in result.output

    result = cli_runner.invoke(
        cli,
        ["--coordinator", coordinator_url, "backend", "activate", "redis-a"],
    )
    assert result.exit_code == 0
    assert "active" in result.output

    result = cli_runner.invoke(
        cli, ["--coordinator", coordinator_url, "backend", "list"]
    )
    assert result.exit_code == 0
    assert "redis-a" in result.output


def test_backend_remove_and_reconcile(cli_runner, coordinator_url):
    cli_runner.invoke(
        cli,
        [
            "--coordinator",
            coordinator_url,
            "backend",
            "add",
            "redis-a",
            f"redis://localhost:6379/{TEST_DB}",
            "inspection",
        ],
    )
    result = cli_runner.invoke(
        cli,
        [
            "--coordinator",
            coordinator_url,
            "backend",
            "remove",
            "redis-a",
            "--grace-period",
            "0",
        ],
    )
    assert result.exit_code == 0, result.output
    assert '"removed": "redis-a"' in result.output


@pytest.fixture
def cli_runner():
    return CliRunner()
