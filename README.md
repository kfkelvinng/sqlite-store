# sqlite-store

![Tests](https://github.com/kfkelvinng/sqlite-store/actions/workflows/tests.yml/badge.svg)

**A Python dict that lives in a compressed SQLite file.** Store any pickle-able object, pick up where you left off after a crash, and query JSON documents. One file, no dependencies. Comes with:
- **A drop-in dict:** `[]`, `in`, `len`, `get`, `update`, iteration, and `SqliteShelve[T]` type hints.
- **Compressed on disk:** every value is pickled, then gzip-compressed. In a test with segmentation masks and HTML pages, the file was 56x smaller than Python's `shelve`.
- **Anything pickle can store:** NumPy arrays, PyTorch tensors, dataclasses, datetimes, sets and bytes.
- **Crash-safe and resumable:** every `flush()` is on disk, so a rerun skips finished work.
- **Many shelves in one file:** several processes can share it, and `acquire()` lets exactly one of them claim a key.
- **JSON documents:** look values up by field with `find()`, with indexes when SQLite supports JSON.
- **Tables without a schema:** rows of columns queried NumPy-style, like `t[(t.x > t.y) & (t.x > 3)]`, run as SQL.

## Install

```
pip install git+https://github.com/kfkelvinng/sqlite-store
```

Or drop `sqlite_shelve.py` into your project, or add this repo as a git submodule.

## Usage

### Coming from Python's `shelve`

The [example from Python's `shelve` docs](https://docs.python.org/3/library/shelve.html#example), line for line. The API is the same; the difference is on disk.

```python
from sqlite_shelve import Connection

key, data = "report", {"rows": list(range(10_000))}

with Connection("store.db") as conn:  # open: one SQLite file, no suffixes added
    d = conn.shelve()

    d[key] = data              # store data at key, overwriting any old value;
                               # pickled, then gzip-compressed on disk
    data = d[key]              # retrieve a COPY of data at key (KeyError if no such key)
    del d[key]                 # delete data stored at key (KeyError if no such key)

    flag = key in d            # True if the key exists
    klist = list(d.keys())     # a list of all existing keys

    # Values are copies, as with shelve opened without writeback=True:
    d["xx"] = [0, 1, 2]        # this works as expected, but...
    d["xx"].append(3)          # *this doesn't!* d["xx"] is STILL [0, 1, 2]

    temp = d["xx"]             # extract the copy
    temp.append(5)             # mutate the copy
    d["xx"] = temp             # store it back to persist it
    print(d["xx"])             # [0, 1, 2, 5]

# Leaving the with block saves and closes the file (or call conn.flush() / conn.close())
```

**Smaller files.** Every value is gzip-compressed before it's written. The same data, saved with Python 3.11 on Windows:

| 100 segmentation masks (512×512 `uint8`) + 100 HTML pages | On disk |
|---|---|
| Python's `shelve` (`dbm.dumb` backend, 3 files) | 28.6 MB |
| sqlite-store (1 file) | 0.51 MB, **56x smaller** |

The test data is synthetic; real data usually compresses less, and data that's already compressed (JPEG, PNG bytes) barely shrinks. Python's `shelve` also has a `writeback=True` mode; sqlite-store doesn't, so reassign a value after changing it, as above.

### Cache preprocessing in a PyTorch `Dataset`

Decoding and transforming images in `__getitem__` repeats the same work every epoch. Instead, save each preprocessed tensor in a shelve the first time. Later epochs read it from the cache, all DataLoader workers share one file, and if training crashes, the rerun only preprocesses what's missing. PyTorch is only needed by this example, not by sqlite-store.

**Before:** every image is decoded and preprocessed again on every epoch.

```python
import csv

import torch
from torch.utils.data import Dataset
from torchvision.io import read_image
from torchvision.transforms import v2

transform = v2.Compose([v2.Resize((224, 224), antialias=True), v2.ToDtype(torch.float32, scale=True)])


class CustomImageDataset(Dataset):
    def __init__(self):
        with open("labels.csv", newline="") as f:
            self.img_labels = [(name, int(label)) for name, label in csv.reader(f)]

    def __len__(self):
        return len(self.img_labels)

    def __getitem__(self, idx):
        name, label = self.img_labels[idx]
        return transform(read_image(f"images/{name}")), label  # decode and preprocess, every epoch
```

**After:** each image is preprocessed once, then read from `preprocessed.db`.

```python
import csv

import torch
from torch.utils.data import DataLoader, Dataset
from torchvision.io import read_image
from torchvision.transforms import v2

from sqlite_shelve import Connection

transform = v2.Compose([v2.Resize((224, 224), antialias=True), v2.ToDtype(torch.float32, scale=True)])


class CustomImageDataset(Dataset):
    def __init__(self):
        with open("labels.csv", newline="") as f:
            self.img_labels = [(name, int(label)) for name, label in csv.reader(f)]
        self.conn = self.cache = None  # opened lazily, once in each DataLoader worker

    def __getstate__(self):  # workers get a copy without the open connection
        return {**self.__dict__, "conn": None, "cache": None}

    def __len__(self):
        return len(self.img_labels)

    def __getitem__(self, idx):
        name, label = self.img_labels[idx]
        if self.cache is None:
            self.conn = Connection("preprocessed.db", timeout=60)  # workers share one file
            self.cache = self.conn.shelve("images")
        if name not in self.cache:
            self.cache[name] = transform(read_image(f"images/{name}"))  # preprocess once
            self.conn.flush()  # saved now: survives a crash, visible to other workers
        return self.cache[name], label


if __name__ == "__main__":  # needed for DataLoader workers on Windows and macOS
    loader = DataLoader(CustomImageDataset(), batch_size=4, num_workers=2)
    for epoch in range(3):
        for images, labels in loader:  # epoch 1 preprocesses; later epochs, and reruns, read the cache
            pass                       # train here
    print(images.shape, images.dtype)  # torch.Size([4, 3, 224, 224]) torch.float32
```

The cache is keyed by file name, so delete `preprocessed.db` after changing the transform. Apply random augmentations after reading from the cache, or every epoch gets the same one.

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

### Query tables

Tables store rows of named columns, and you query them with NumPy-style expressions that run as SQL. There's no schema to declare: a column appears the first time a row uses it.

```python
from sqlite_shelve import Connection

with Connection("store.db") as conn:
    t = conn.table("points")  # no schema: a column appears the first time a row uses it
    t.extend([{"x": 5, "y": 2}, {"x": 1, "y": 9}, {"x": 7, "label": "a"}])

    print(list(t[(t.x > t.y) & (t.x > 3)]))        # [{'id': 1, 'x': 5, 'y': 2, 'label': None}]
    print(len(t[t.label.isnull()]))                # 2
    print([row["x"] for row in t[t.x.between(2, 8)]])  # [5, 7]

    t[t.x > 4] = {"checked": True}  # update the matching rows, adding a "checked" column
    del t[t.y > 8]                  # delete the matching rows
    t.create_index("x")             # queries on x no longer scan every row
    print(t.columns, len(t))        # ['x', 'y', 'label', 'checked'] 2
```

Wrap each comparison in parentheses and combine them with `&`, `|` and `~`, as in NumPy and pandas. More in [table.md](table.md): every operation, how missing values behave, and indexes.

## Comparison

How sqlite-store compares with Yelp's sqlite3dbm, Python's `dbm.sqlite3`, sqlitedict and diskcache:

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
| Query by value | ✅ `table()`: comparisons, `&` `\|` `~`, arithmetic, ranges ([table.md](table.md)); `documents().find()`: equality on JSON fields ([json.md](json.md)) | ❌ | ❌ | ❌ | Tags only |
| Tests | 137 (pytest, CI on Linux and Windows) | 49 | CPython's tests | ✅ | Extensive |
| Package installs code | ✅ | ✅ | Built in | ✅ | ✅ |

[Read more in COMPARISON.md](COMPARISON.md): what each library is, a detailed side-by-side with Yelp's sqlite3dbm, fixed problems, known gaps and the roadmap.
