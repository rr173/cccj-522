"""
Operator CLI for the online scheduled-task migration.

Examples::

    # Drain one queue's scheduled reservations from the old to the new Redis,
    # following stragglers until the old side stays empty:
    python -m tasktiger.migration.cli --old redis://old:6379/0 \\
        --new redis://new:6379/0 migrate inventory --follow

    # Seal the queue once submitters have been reconfigured:
    python -m tasktiger.migration.cli --old redis://old:6379/0 \\
        --new redis://new:6379/0 finalize inventory

    # Check whether the old Redis can be decommissioned:
    python -m tasktiger.migration.cli --old redis://old:6379/0 \\
        --new redis://new:6379/0 status

    # Customer-service operations by original task id:
    python -m tasktiger.migration.cli --old redis://old:6379/0 \\
        --new redis://new:6379/0 get inventory <task-id>
    python -m tasktiger.migration.cli --old redis://old:6379/0 \\
        --new redis://new:6379/0 reschedule inventory <task-id> 2026-12-20T08:00:00
    python -m tasktiger.migration.cli --old redis://old:6379/0 \\
        --new redis://new:6379/0 cancel inventory <task-id>
"""

import datetime
import json
from typing import Optional

import click
import redis as redis_lib

from ..tasktiger import TaskTiger
from .migrator import DEFAULT_KEY_PREFIX, QueueMigrator
from .router import ReservationRouter


def _tiger(url: str, redis_prefix: str) -> TaskTiger:
    return TaskTiger(
        connection=redis_lib.Redis.from_url(url, decode_responses=True),
        config={"REDIS_PREFIX": redis_prefix},
    )


def _migrator(ctx: click.Context) -> QueueMigrator:
    obj = ctx.obj
    return QueueMigrator(
        _tiger(obj["old_url"], obj["old_redis_prefix"]),
        _tiger(obj["new_url"], obj["new_redis_prefix"]),
        key_prefix=obj["key_prefix"],
        batch_size=obj["batch_size"],
    )


def _router(ctx: click.Context) -> ReservationRouter:
    obj = ctx.obj
    return ReservationRouter(
        _tiger(obj["old_url"], obj["old_redis_prefix"]),
        _tiger(obj["new_url"], obj["new_redis_prefix"]),
        key_prefix=obj["key_prefix"],
        old_required=not obj["old_down"],
    )


@click.group()
@click.option("--old", "old_url", required=True, help="URL of the old Redis.")
@click.option("--new", "new_url", required=True, help="URL of the new Redis.")
@click.option(
    "--key-prefix",
    default=DEFAULT_KEY_PREFIX,
    show_default=True,
    help="Key prefix of the migration metadata namespace.",
)
@click.option(
    "--old-redis-prefix",
    default="t",
    show_default=True,
    help="TaskTiger REDIS_PREFIX on the old Redis.",
)
@click.option(
    "--new-redis-prefix",
    default="t",
    show_default=True,
    help="TaskTiger REDIS_PREFIX on the new Redis.",
)
@click.option(
    "--batch-size", default=500, show_default=True, help="Tasks migrated per round."
)
@click.option(
    "--old-down",
    is_flag=True,
    help="Treat the old Redis as decommissioned (skip old lookups).",
)
@click.pass_context
def cli(
    ctx: click.Context,
    old_url: str,
    new_url: str,
    key_prefix: str,
    old_redis_prefix: str,
    new_redis_prefix: str,
    batch_size: int,
    old_down: bool,
) -> None:
    """Migrate scheduled TaskTiger reservations between two Redis instances."""
    ctx.obj = {
        "old_url": old_url,
        "new_url": new_url,
        "key_prefix": key_prefix,
        "old_redis_prefix": old_redis_prefix,
        "new_redis_prefix": new_redis_prefix,
        "batch_size": batch_size,
        "old_down": old_down,
    }


@cli.command()
@click.argument("queue")
@click.option(
    "--follow", is_flag=True, help="Keep draining until no new scheduled tasks appear."
)
@click.option(
    "--idle-rounds",
    default=3,
    show_default=True,
    help="Empty rounds before a --follow run stops.",
)
@click.option(
    "--idle-sleep",
    default=1.0,
    show_default=True,
    help="Seconds between empty --follow rounds.",
)
@click.option(
    "--limit", type=int, default=None, help="Migrate at most this many tasks."
)
@click.pass_context
def migrate(
    ctx: click.Context,
    queue: str,
    follow: bool,
    idle_rounds: int,
    idle_sleep: float,
    limit: Optional[int],
) -> None:
    """Migrate all scheduled tasks of QUEUE from the old to the new Redis."""
    stats = _migrator(ctx).migrate_queue(
        queue,
        follow=follow,
        idle_rounds=idle_rounds,
        idle_sleep=idle_sleep,
        limit=limit,
    )
    click.echo(json.dumps(stats.as_dict(), ensure_ascii=False, indent=2))


@cli.command()
@click.argument("queue")
@click.pass_context
def reconcile(ctx: click.Context, queue: str) -> None:
    """Finish or roll back interrupted in-flight migrations of QUEUE."""
    stats = _migrator(ctx).reconcile_pending(queue)
    click.echo(json.dumps(stats.as_dict(), ensure_ascii=False, indent=2))


@cli.command()
@click.argument("queue")
@click.pass_context
def finalize(ctx: click.Context, queue: str) -> None:
    """Seal QUEUE's migration once the old side stays empty."""
    sealed = _migrator(ctx).finalize_queue(queue)
    click.echo(json.dumps({"queue": queue, "sealed": sealed}))
    if not sealed:
        raise SystemExit(1)


@cli.command()
@click.argument("queues", nargs=-1)
@click.pass_context
def status(ctx: click.Context, queues: tuple) -> None:
    """
    Decommission report. When ``old_redis_decommissionable`` is true the old
    Redis can be shut down immediately -- every pending reservation already
    lives on the new Redis, so there is no need to wait for the latest
    reservation's scheduled time.
    """
    report = _migrator(ctx).status(list(queues) or None)
    click.echo(json.dumps(report, ensure_ascii=False, indent=2))


@cli.command()
@click.argument("queue")
@click.argument("task_id")
@click.pass_context
def get(ctx: click.Context, queue: str, task_id: str) -> None:
    """Look up a reservation by its original task id."""
    view = _router(ctx).get(queue, task_id)
    if view is None:
        click.echo(json.dumps({"status": "not_found", "task_id": task_id}))
        raise SystemExit(1)
    click.echo(json.dumps(view.as_dict(), ensure_ascii=False, indent=2))


@cli.command()
@click.argument("queue")
@click.argument("task_id")
@click.argument("when")
@click.pass_context
def reschedule(ctx: click.Context, queue: str, task_id: str, when: str) -> None:
    """
    Reschedule a reservation by its original task id. WHEN is a unix
    timestamp or an ISO datetime (UTC).
    """
    try:
        ts: object = float(when)
    except ValueError:
        parsed = datetime.datetime.fromisoformat(when)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        ts = parsed
    result = _router(ctx).reschedule(queue, task_id, ts)  # type: ignore[arg-type]
    click.echo(json.dumps(result.as_dict(), ensure_ascii=False, indent=2))
    if not result.ok:
        raise SystemExit(1)


@cli.command()
@click.argument("queue")
@click.argument("task_id")
@click.pass_context
def cancel(ctx: click.Context, queue: str, task_id: str) -> None:
    """Cancel a reservation by its original task id."""
    result = _router(ctx).cancel(queue, task_id)
    click.echo(json.dumps(result.as_dict(), ensure_ascii=False, indent=2))
    if not result.ok:
        raise SystemExit(1)


if __name__ == "__main__":
    cli()
