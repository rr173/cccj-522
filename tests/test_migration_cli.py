"""Tests for the migration operator CLI."""

import json
import os

import pytest
from click.testing import CliRunner

from tasktiger.migration.cli import cli

from .config import REDIS_HOST, TEST_DB
from .test_migration import QUEUE, _make_tiger, future, record_execution

NEW_DB = int(os.environ.get("REDIS_NEW_DB", str(TEST_DB + 1)))
OLD_URL = "redis://%s:6379/%d" % (REDIS_HOST, TEST_DB)
NEW_URL = "redis://%s:6379/%d" % (REDIS_HOST, NEW_DB)


@pytest.fixture
def cli_runner():
    return CliRunner()


@pytest.fixture
def tigers():
    old = _make_tiger(TEST_DB)
    new = _make_tiger(NEW_DB)
    old.connection.flushdb()
    new.connection.flushdb()
    yield old, new
    old.connection.flushdb()
    new.connection.flushdb()
    old.connection.close()
    new.connection.close()
    old.connection.connection_pool.disconnect()
    new.connection.connection_pool.disconnect()


def _base_args():
    return ["--old", OLD_URL, "--new", NEW_URL]


def test_migrate_finalize_status_and_router_commands(cli_runner, tigers):
    old, new = tigers
    task = old.delay(record_execution, args=["cli"], queue=QUEUE, when=future(3600))

    result = cli_runner.invoke(cli, _base_args() + ["migrate", QUEUE])
    assert result.exit_code == 0, result.output
    assert '"migrated": 1' in result.output

    result = cli_runner.invoke(cli, _base_args() + ["finalize", QUEUE])
    assert result.exit_code == 0, result.output
    assert '"sealed": true' in result.output

    result = cli_runner.invoke(cli, _base_args() + ["status"])
    assert result.exit_code == 0, result.output
    report = json.loads(result.output)
    assert report["old_redis_decommissionable"] is True

    # Customer-service commands by original task id.
    result = cli_runner.invoke(cli, _base_args() + ["get", QUEUE, task.id])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["state"] == "scheduled"

    result = cli_runner.invoke(
        cli, _base_args() + ["reschedule", QUEUE, task.id, "2030-01-01T00:00:00"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["status"] == "rescheduled"

    result = cli_runner.invoke(cli, _base_args() + ["cancel", QUEUE, task.id])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["status"] == "cancelled"

    result = cli_runner.invoke(cli, _base_args() + ["get", QUEUE, task.id])
    assert result.exit_code == 1
    assert "not_found" in result.output


def test_finalize_fails_with_remaining_work(cli_runner, tigers):
    old, _new = tigers
    old.delay(record_execution, args=["cli2"], queue=QUEUE, when=future(3600))
    result = cli_runner.invoke(cli, _base_args() + ["finalize", QUEUE])
    assert result.exit_code == 1
    assert '"sealed": false' in result.output
