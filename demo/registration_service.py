"""
Registration service (the "front-desk registrar" container).

It owns no workers. It only:
  * accepts material batches against the inspection line's global quota,
  * enqueues them onto whichever active backend currently has room,
  * returns an explicit response so the registrar can tell whether the batch
    was accepted.

Run directly for a small scripted demo, or import ``register_batch`` from an
HTTP/RPC layer.
"""

import sys

from shared import BACKENDS, make_coordinator_pool, make_tigers, inspection_task


def register_batch(line_id: str, batch_id: str):
    pool = make_coordinator_pool()
    tigers = make_tigers()
    result = pool.register(
        line_id,
        inspection_task,
        kwargs={"batch_id": batch_id},
        unique=True,
        tiger_by_backend=tigers,
    )
    return result, pool


def main():
    line_id = sys.argv[1] if len(sys.argv) > 1 else "line-a"
    batch_id = sys.argv[2] if len(sys.argv) > 2 else "BATCH-0001"

    result, pool = register_batch(line_id, batch_id)
    view = pool.capacity(line_id)

    if result.status == "accepted":
        verdict = "ACCEPTED"
    elif result.status == "duplicate":
        verdict = "ALREADY ACCEPTED (duplicate, no extra slot)"
    else:
        verdict = "REJECTED (quota exhausted)"

    print(
        f"batch={batch_id} line={line_id} -> {verdict}\n"
        f"  task_id={result.task_id}\n"
        f"  backend={result.backend_id}\n"
        f"  quota={view.quota} used={view.used} remaining={view.remaining}"
    )


if __name__ == "__main__":
    main()
