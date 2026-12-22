# Sharing work between processes with `acquire()`

`shelve.acquire(key, value)` stores `value` only if `key` isn't there yet, and saves at once. It returns `True` for exactly one caller, even when several processes call it on the same file at the same moment. That makes it a simple way to split a list of jobs between workers: each worker claims a job before doing it, and skips any job another worker already claimed.

```python
from sqlite_shelve import Connection

# Two connections to one file, as two worker processes would have
with Connection("store.db") as a, Connection("store.db") as b:
    claims_a, claims_b = a.shelve("claims"), b.shelve("claims")

    print(claims_a.acquire("job-1", "worker A"))  # True: A claimed job-1, saved at once
    print(claims_b.acquire("job-1", "worker B"))  # False: already claimed, so B skips it
    print(claims_b["job-1"])                      # worker A: B sees A's claim at once

    del claims_a["job-1"]  # release the claim...
    a.flush()              # ...and save that, so the job can be claimed again
```

## Workers in separate processes

Four processes share 20 jobs. Each job is claimed by exactly one of them, and its result is saved before the worker moves on.

```python
from multiprocessing import Process

from sqlite_shelve import Connection

JOBS = [f"page-{i}" for i in range(20)]


def worker(name):
    with Connection("jobs.db") as conn:
        claims, results = conn.shelve("claims"), conn.shelve("results")
        for job in JOBS:
            if claims.acquire(job, name):  # True for exactly one worker per job
                results[job] = job.upper()  # do the work
                conn.flush()                # save the result before claiming the next job


if __name__ == "__main__":  # needed where processes start by "spawn", as on Windows and macOS
    workers = [Process(target=worker, args=(f"worker-{i}",)) for i in range(4)]
    for p in workers:
        p.start()
    for p in workers:
        p.join()

    with Connection("jobs.db") as conn:
        claims, results = conn.shelve("claims"), conn.shelve("results")
        print(len(claims), len(results))  # 20 20: every job claimed once and done once
        print(results["page-7"])          # PAGE-7
```

Run it again and it prints the same, without redoing anything: every job is already claimed, so every `acquire()` returns `False`.

## Things to watch

- **A claim is permanent until you delete it.** There's no expiry. If a worker crashes after claiming a job but before saving its result, that job stays claimed and no other worker picks it up. To free such jobs, first make sure no worker is running, because a job in progress looks the same. Then `del claims[job]` for each job in `set(claims) - set(results)`, and call `conn.flush()`. Until that's saved, other connections still see the claim, and their `acquire()` can fail with `database is locked`.
- **`acquire()` saves everything pending on that connection,** not only the claim, since it commits at once. That's what makes the claim visible to other processes straight away.
- **It's a claim, not a lock.** There's no release-on-exit or waiting for a lock to become free. For those, see [diskcache](https://github.com/grantjenks/python-diskcache)'s `Lock`.
- **It needs SQLite 3.24 or later** for `INSERT ... ON CONFLICT DO NOTHING`. Check with `python -c "import sqlite3; print(sqlite3.sqlite_version)"`.
- **Document shelves have it too:** `conn.documents("people").acquire(name, doc)` works the same way ([json.md](json.md)).
