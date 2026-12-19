# sqlite-store

![Tests](https://github.com/kfkelvinng/sqlite-store/actions/workflows/tests.yml/badge.svg)

**A Python dict that lives in a SQLite file.** Store any pickle-able object, pick up where you left off after a crash, and query JSON documents. One file, no dependencies.

```python
from sqlite_shelve import Connection

with Connection("results.db") as conn:
    results = conn.shelve()
    for name in names:
        if name not in results:                # finished before a crash? skip it
            results[name] = process(name)      # any pickle-able value
            conn.flush()                       # saved to disk now
```

- **A drop-in dict:** `[]`, `in`, `len`, `get`, `update`, iteration, and `SqliteShelve[T]` type hints.
- **Anything pickle can store:** NumPy arrays, dataclasses, datetimes, sets and bytes, gzip-compressed.
- **Crash-safe and resumable:** every `flush()` is on disk, so a rerun skips finished work.
- **Many shelves in one file:** several processes can share it, and `acquire()` lets exactly one of them claim a key.
- **JSON documents:** look values up by field with `find()`, with indexes when SQLite supports JSON.

## Install

```
pip install git+https://github.com/kfkelvinng/sqlite-store
```

Or drop `sqlite_shelve.py` into your project, or add this repo as a git submodule.

## Examples

### Resume after a crash

Segmentation labels: each image's filename maps to a greyscale label mask (a NumPy array, produced by your `segment()` model).

**Before:** nothing is saved until the final `pickle.dump()`, so a crash loses everything and the rerun starts over.

```python
import pickle
from pathlib import Path

images = sorted(Path("images").glob("*.png"))

labels = {path.name: segment(path) for path in images}  # filename -> label mask
with open("labels.pkl", "wb") as f:
    pickle.dump(labels, f)  # nothing is saved until this line
```

**After:** each mask is saved as soon as it's computed, so a rerun picks up where it left off.

```python
from pathlib import Path

import numpy as np

from sqlite_shelve import Connection, SqliteShelve

images = sorted(Path("images").glob("*.png"))

with Connection("labels.db") as conn:
    labels: SqliteShelve[np.ndarray] = conn.shelve("labels")  # filename -> label mask
    for path in images:
        if path.name in labels:
            continue  # done in an earlier run
        labels[path.name] = segment(path)  # an H x W uint8 array, one grey level per class
        conn.flush()  # saved now, so a crash after this line keeps it

    mask = labels[images[0].name]  # comes back as the same NumPy array
    print(mask.dtype, mask.shape, np.unique(mask))  # e.g. uint8 (4, 6) [0 1 2]
```

`flush()` per item is what survives a hard crash, like a killed process or a power cut. In very fast loops, flush every 100 items instead.

### Store any Python object

Web pages fetched with a [Selenium](https://www.selenium.dev/) driver: the HTML, a PNG screenshot, the set of links and a timestamp, stored as one dataclass. You don't need Selenium to use sqlite-store; `driver` is whatever WebDriver you already have.

```python
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlite_shelve import Connection, SqliteShelve


@dataclass
class Page:
    url: str
    title: str
    html: str
    screenshot: bytes
    links: set
    fetched_at: datetime


def crawl(driver, url: str) -> Page:
    """driver: a Selenium WebDriver you've already created, e.g. webdriver.Chrome()."""
    driver.get(url)
    return Page(
        url=driver.current_url,
        title=driver.title,
        html=driver.page_source,
        screenshot=driver.get_screenshot_as_png(),
        links={a.get_attribute("href") for a in driver.find_elements("tag name", "a")},
        fetched_at=datetime.now(timezone.utc),
    )


# Several crawler processes can share one file; wait up to 30 s for another writer
with Connection("crawl.db", timeout=30) as conn:
    pages: SqliteShelve[Page] = conn.shelve("pages")  # one table per shelve
    claims = conn.shelve("claims")

    url = "https://example.com/"
    # acquire() stores only if absent and saves at once: one process claims each URL
    if url not in pages and claims.acquire(url, "worker-1"):
        pages[url] = crawl(driver, url)
        conn.flush()  # save now, without closing

    page = pages[url]  # the same Page object back, set and datetime included
    print(page.title, type(page.links).__name__, page.fetched_at.tzinfo)  # Example Domain set UTC
    print(pages.get("https://missing.example/", "not crawled"))           # not crawled
    print(sorted(pages))                                                  # ['https://example.com/']

# Read-only, e.g. from a separate analysis job
with Connection("crawl.db", mode="r") as conn:
    for url, page in conn.shelve("pages", mode="r").items():
        print(url, page.title, len(page.screenshot), "bytes of PNG")
```

As with `pickle`, a stored class like `Page` must be importable wherever you read it back.

### Query JSON documents

Document shelves store values as JSON text, so you can find them by field. They use SQLite's JSON functions and indexes when available, and filter in Python when not.

```python
from sqlite_shelve import Connection, JsonUnavailableError

with Connection("store.db") as conn:
    people = conn.documents("people")  # values stored as JSON text
    people["alice"] = {"age": 30, "address": {"city": "HK"}}
    people["bob"] = {"age": 25, "address": {"city": "LDN"}}

    print([name for name, doc in people.find(age=30)])                 # ['alice']
    print(dict(people.find({"address.city": "LDN"})))                  # {'bob': {'age': 25, 'address': {'city': 'LDN'}}}

    print(conn.sql_json)  # True: this SQLite has JSON functions, so find() runs in SQL
    try:
        people.create_index("address.city")  # find() on this field now uses an index
    except JsonUnavailableError as e:
        print(e)  # no JSON in this SQLite: find() still works, without an index
```

More in [json.md](json.md): every supported operation, indexes, and how it works without JSON support.

## Comparison

<details>
<summary>How sqlite-store compares with Yelp's sqlite3dbm, Python's <code>dbm.sqlite3</code>, sqlitedict and diskcache</summary>

| Feature | sqlite-store | Yelp | stdlib `dbm.sqlite3` | sqlitedict | diskcache |
|---|---|---|---|---|---|
| Full dict API | ✅ | ✅ | ✅ (via `shelve`) | ✅ | ✅ |
| Typed values (`SqliteShelve[MyType]`) | ✅ | ❌ | ❌ | ❌ | ❌ |
| Several tables in one file | ✅ | ❌ | ❌ | ✅ | ❌ |
| Built-in compression | ✅ gzip | ❌ | ❌ | Do-it-yourself | ✅ (JSON + zlib option) |
| Pluggable serializer (JSON etc., not just pickle) | ❌ | ❌ | ❌ | ✅ | ✅ |
| Open modes `r` / `w` / `c` / `n` | Partial (`rw` or read-only) | ✅ | ✅ | ✅ | n/a |
| Choose per-write or batched commits | Batched only | Per-write only | Per-write only | ✅ either | Per-write, plus `transact()` |
| Safe with several threads | Shares one connection, no locking | ❌ | ❌ | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Atomic counters (`incr` / `decr`) | ❌ | ❌ | ❌ | ❌ | ✅ |
| Locks and semaphores across processes | Partial (`acquire()` commits at once, so it works as a one-shot claim) | ❌ | ❌ | ❌ | ✅ `Lock`, `RLock`, `BoundedSemaphore` |
| Expiry, size limits, LRU/LFU eviction | ❌ | ❌ | ❌ | ❌ | ✅ |
| Memoize decorator, queues, ordered index | ❌ | ❌ | ❌ | ❌ | ✅ |
| Batch get by many keys | ❌ | ✅ `get_many` | ❌ | ❌ | ❌ |
| Fast bulk `update` / `clear` | ❌ (one row at a time) | ✅ | ✅ | ✅ | ✅ |
| Query by value (document store) | ✅ `documents().find()`, in SQL or with a Python fallback ([json.md](json.md)) | ❌ | ❌ | ❌ | Tags only |
| Tests | 82 (pytest, CI on Linux and Windows) | 49 | CPython's tests | ✅ | Extensive |
| Package installs code | ✅ | ✅ | Built in | ✅ | ✅ |

</details>

[Read more in COMPARISON.md](COMPARISON.md): what each library is, a detailed side-by-side with Yelp's sqlite3dbm, fixed problems, known gaps and the roadmap.
