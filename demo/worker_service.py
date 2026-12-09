"""
Inspection worker container for one TaskTiger backend.

Usage:
    python worker_service.py redis-a
    python worker_service.py redis-b

It runs the (optionally capacity-aware) TaskTiger worker against a single
backend. An unmodified ``tasktiger.Worker`` works too; in that case the
reconciler reclaims slots instead of releasing them inline.
"""

import logging
import sys

import structlog
from tasktiger.capacity import CapacityWorker

from shared import COORDINATOR_URL, make_coordinator_pool, make_tiger


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ("redis-a", "redis-b"):
        print("usage: python worker_service.py {redis-a|redis-b}", file=sys.stderr)
        sys.exit(2)
    backend_id = sys.argv[1]

    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )
    logging.basicConfig(format="%(message)s", level=logging.INFO)

    tiger = make_tiger(backend_id)
    pool = make_coordinator_pool()
    print(f"starting capacity worker for backend {backend_id}")
    CapacityWorker(tiger, pool).run()


if __name__ == "__main__":
    main()
