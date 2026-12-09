"""
Operator CLI for the cross-Redis capacity pool.

Example::

    python -m tasktiger.capacity.cli --coordinator redis://coord:6379 \\
        quota set line-a 40
    python -m tasktiger.capacity.cli --coordinator redis://coord:6379 \\
        backend add redis-b redis://redis-b:6380 inspection
    python -m tasktiger.capacity.cli --coordinator redis://coord:6379 \\
        backend remove redis-b
    python -m tasktiger.capacity.cli --coordinator redis://coord:6379 \\
        status line-a
"""

import json

import click
import redis as redis_lib

from .pool import CapacityPool
from .reconcile import Reconciler


def _pool(ctx: click.Context) -> CapacityPool:
    return CapacityPool(
        redis_lib.Redis.from_url(ctx.obj["coordinator_url"], decode_responses=True),
        key_prefix=ctx.obj["key_prefix"],
    )


@click.group()
@click.option(
    "--coordinator",
    "coordinator_url",
    default="redis://localhost:6379",
    envvar="CAPACITY_COORDINATOR_URL",
    help="Redis URL of the capacity coordinator.",
)
@click.option("--key-prefix", default="tcap", show_default=True)
@click.pass_context
def cli(ctx: click.Context, coordinator_url: str, key_prefix: str) -> None:
    """Manage cross-Redis inspection-line quotas."""
    ctx.obj = {"coordinator_url": coordinator_url, "key_prefix": key_prefix}


@cli.group()
def quota() -> None:
    """Inspection-line quotas."""


@quota.command("set")
@click.argument("line_id")
@click.argument("value", type=int)
@click.pass_context
def quota_set(ctx: click.Context, line_id: str, value: int) -> None:
    """Set the total quota for LINE_ID to VALUE."""
    pool = _pool(ctx)
    pool.set_quota(line_id, value)
    click.echo(json.dumps(pool.capacity(line_id).as_dict(), ensure_ascii=False))


@quota.command("get")
@click.argument("line_id")
@click.pass_context
def quota_get(ctx: click.Context, line_id: str) -> None:
    """Show quota/used/remaining for LINE_ID."""
    pool = _pool(ctx)
    click.echo(json.dumps(pool.capacity(line_id).as_dict(), ensure_ascii=False))


@cli.group()
def backend() -> None:
    """Task backends."""


@backend.command("add")
@click.argument("backend_id")
@click.argument("url")
@click.argument("queue")
@click.option("--drain", is_flag=True, help="Register without activating.")
@click.pass_context
def backend_add(
    ctx: click.Context, backend_id: str, url: str, queue: str, drain: bool
) -> None:
    """Add (or re-add) BACKEND_ID pointing at URL/QUEUE."""
    pool = _pool(ctx)
    record = pool.backends.register(
        backend_id, url, queue, activate=not drain
    )
    click.echo(json.dumps(record.__dict__, ensure_ascii=False))


@backend.command("activate")
@click.argument("backend_id")
@click.pass_context
def backend_activate(ctx: click.Context, backend_id: str) -> None:
    """Let BACKEND_ID accept new registrations again."""
    _pool(ctx).backends.activate(backend_id)
    click.echo(f"{backend_id}: active")


@backend.command("deactivate")
@click.argument("backend_id")
@click.pass_context
def backend_deactivate(ctx: click.Context, backend_id: str) -> None:
    """Stop sending new registrations to BACKEND_ID (existing tasks continue)."""
    _pool(ctx).backends.deactivate(backend_id)
    click.echo(f"{backend_id}: draining")


@backend.command("remove")
@click.argument("backend_id")
@click.option(
    "--grace-period",
    type=float,
    default=300.0,
    show_default=True,
    help="Seconds before force-reclaiming in-flight slots of the removed backend.",
)
@click.pass_context
def backend_remove(
    ctx: click.Context, backend_id: str, grace_period: float
) -> None:
    """
    Remove BACKEND_ID and reclaim its slots via the reconciler so no quota is
    left stranded.
    """
    pool = _pool(ctx)
    pool.backends.remove(backend_id)
    report = Reconciler(pool, grace_period=grace_period).reconcile()
    click.echo(
        json.dumps(
            {
                "removed": backend_id,
                "released": report.released,
                "skipped": report.skipped,
                "unreachable_backends": report.unreachable_backends,
            },
            ensure_ascii=False,
        )
    )


@backend.command("list")
@click.pass_context
def backend_list(ctx: click.Context) -> None:
    """List registered backends."""
    click.echo(
        json.dumps(
            [b.__dict__ for b in _pool(ctx).backends.list()],
            ensure_ascii=False,
            indent=2,
        )
    )


@cli.command()
@click.argument("line_id")
@click.pass_context
def status(ctx: click.Context, line_id: str) -> None:
    """Show the quota view and occupied slots of LINE_ID."""
    pool = _pool(ctx)
    click.echo(
        json.dumps(
            {
                "capacity": pool.capacity(line_id).as_dict(),
                "slots": pool.list_slots(line_id),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


@cli.command()
@click.option("--grace-period", type=float, default=300.0, show_default=True)
@click.pass_context
def reconcile(ctx: click.Context, grace_period: float) -> None:
    """Run one reconciliation pass over all lines."""
    report = Reconciler(_pool(ctx), grace_period=grace_period).reconcile()
    click.echo(
        json.dumps(
            {
                "released": report.released,
                "skipped": report.skipped,
                "unreachable_backends": report.unreachable_backends,
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    cli()
