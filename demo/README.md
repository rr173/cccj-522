# Cross-Redis capacity pool demo

This demo shows one inspection-line quota enforced across **two independent
TaskTiger Redis backends**, with separate registration and worker containers.

## Components

| Component        | Redis            | Role                                             |
| ---------------- | ---------------- | ------------------------------------------------ |
| `coordinator`    | `coordinator`    | Global quota bookkeeping only (no task data)     |
| `backend-a`/`-b` | `backend-a`/`-b` | Independent TaskTiger storage + execution        |
| `registrar`      | all              | Accepts batches against the global quota         |
| `worker-a`/`-b`  | one backend each | Runs `CapacityWorker`, releases finished slots    |

The backends never talk to each other. Only the coordinator knows the global
quota, so a 40-batch line stays a single limit of 40 instead of becoming two
independent 40-batch limits.

## Running locally (no Docker required)

Start three Redis instances:

```bash
redis-server --port 6381 --save "" --appendonly no   # coordinator
redis-server --port 6379 --save "" --appendonly no   # backend-a
redis-server --port 6380 --save "" --appendonly no   # backend-b
```

Register backends and set the line quota:

```bash
python -m tasktiger.capacity.cli --coordinator redis://localhost:6381 \
    backend add redis-a redis://localhost:6379 inspection
python -m tasktiger.capacity.cli --coordinator redis://localhost:6381 \
    backend add redis-b redis://localhost:6380 inspection
python -m tasktiger.capacity.cli --coordinator redis://localhost:6381 \
    quota set line-a 40
```

Register a material batch (the response says whether it was accepted):

```bash
python demo/registration_service.py line-a BATCH-0001
```

Run a worker on each backend (separate terminals / containers):

```bash
python demo/worker_service.py redis-a
python demo/worker_service.py redis-b
```

Inspect the line at any time:

```bash
python -m tasktiger.capacity.cli --coordinator redis://localhost:6381 \
    status line-a
```

## End-to-end checks

`e2e_demo.py` drives the real registration service and real workers in
separate processes and asserts every required behavior:

1. one global quota across both backends;
2. duplicate unique registration consumes no extra slot;
3. lowering the quota rejects new batches but keeps accepted ones running;
4. slots are released once tasks finish;
5. a same-named foreign line/identifiers do not affect the statistics;
6. racing registrars: exactly one wins the last slot;
7. removing a backend reclaims its slots, with nothing stranded.

```bash
python demo/e2e_demo.py
```
