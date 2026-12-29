# Which compression to choose

Shelves use gzip unless you say otherwise. It needs no other package and suits most data, so **change it only if you have a reason to**:

| Your situation | Use | Install |
|---|---|---|
| Not sure, or you want no other packages | `"gzip"`, the default | – |
| Many small, similar values (under about 2 KB) | `"gzip"` with [`build_dictionary()`](compression.md) | – |
| Storing or reading takes too long | `"zstd"` | `backports.zstd`, or nothing on Python 3.14 |
| Speed matters more than size | `"lz4"` | `lz4` |
| Written once, read often, and size matters | `"zstd"` with `compresslevel=19` | as above |
| Text or HTML, as small as possible, and storing can be very slow | `"brotli"` with `compresslevel=11` | `brotli` |
| Large values, as small as possible, with no other packages | `"xz"` | – |
| Already compressed, such as JPEG or MP4 | `"gzip"` with `compresslevel=0` | – |

- [How to use it](#how-to-use-it)
- [What each one is like](#what-each-one-is-like)
- [Measurements](#measurements)
- [Things to watch](#things-to-watch)

## How to use it

```python
from sqlite_shelve import Connection

with Connection("pages.db") as conn:
    pages = conn.shelve("pages", compression="xz")
    pages["/home"] = "<html>" + "<p>Hello</p>" * 1000

    print(len(conn.shelve("pages")["/home"]))  # 12006: reading needs no setting
```

**Reading works out the format by itself.** Each value says which one it is in, so one shelf can hold several, and you can change your mind at any time. New values use the new format, and older ones stay as they are until you store them again.

**The setting isn't saved in the file.** Pass `compression` each time you open the shelf to write, as with `compresslevel`.

For the ones that need a package, install it directly or with sqlite-store:

```
pip install "sqlite-store[zstd]"
```

The others are `[lz4]` and `[brotli]`. Without the package, opening the shelf raises an `ImportError` that says what to install.

## What each one is like

| `compression` | `compresslevel` | Normal level | Can use a dictionary | In short |
|---|---|---|---|---|
| `"gzip"` | 0–9 | 6 | ✅ (stored in zlib's format) | A good balance, and older versions of sqlite-store can read it |
| `"zlib"` | 0–9 | 6 | ✅ | The same compression as gzip in 12 fewer bytes. Only matters for tiny values |
| `"bz2"` | 1–9 | 9 | ❌ | Small for large text, but usually the slowest to read. zstd at 19 is usually a better choice |
| `"xz"` | 0–9 | 6 | ❌ | Small for large values. Takes about 8 ms to store even a tiny one |
| `"zstd"` | 1–22 | 3 | ✅ | About gzip's size, stored about 1.5 to 20 times faster |
| `"lz4"` | 0–12 | 0 | ❌ | The fastest, and the largest |
| `"brotli"` | 0–11 | 5 | ❌ | Good for text. Level 11 is the smallest for text and HTML without a dictionary, but very slow to store |

A ❌ means that the format, or its Python package, doesn't support one.

## Measurements

Size as a share of the pickled value (smaller is better), then microseconds to store and to read one value, for compression only:

| Compression | Small records, 130 B | Package records, 1 KB | Source files, 13 KB | HTML pages, 51 KB |
|---|---|---|---|---|
| gzip | 111% · 23 · 9 | 57% · 58 · 21 | 27% · 590 · 91 | 15% · 1,513 · 211 |
| **gzip, dictionary** | **28%** · 35 · 17 | **25%** · 75 · 30 | 25% · 783 · 97 | 13% · 1,655 · 192 |
| zlib | 102% · 21 · 2 | 56% · 56 · 13 | 27% · 581 · 93 | 15% · 1,466 · 264 |
| bz2 | 126% · 96 · 45 | 67% · 401 · 106 | 26% · 2,409 · 703 | 12% · 9,082 · 2,041 |
| xz | 146% · 8,053 · 48 | 63% · 7,559 · 93 | 26% · 11,879 · 405 | 11% · 23,826 · 695 |
| zstd | 109% · 14 · 13 | 59% · 23 · 18 | 29% · 119 · 46 | 14% · 271 · 90 |
| zstd, dictionary | 40% · 9 · 13 | 29% · 23 · 20 | 28% · 201 · 61 | 13% · 290 · 116 |
| zstd, level 19 | 105% · 37 · 16 | 58% · 292 · 19 | 26% · 6,980 · 46 | 11% · 35,541 · 83 |
| zstd, level 19, dictionary | 39% · 51 · 13 | **24%** · 435 · 19 | 24% · 4,490 · 60 | **10%** · 20,702 · 97 |
| lz4 | 120% · **3 · 5** | 73% · **4 · 5** | 44% · **49 · 19** | 23% · **111 · 46** |
| brotli | 94% · 338 · 6 | 54% · 816 · 16 | 26% · 1,253 · 78 | 12% · 1,973 · 123 |
| brotli, level 11 | 93% · 1,127 · 8 | 50% · 3,375 · 18 | **23%** · 31,605 · 76 | 11% · 93,450 · 122 |

Two kinds of NumPy array:

| Compression | Label images, 262 KB | Float arrays, 80 KB |
|---|---|---|
| gzip | 0.9% · 4,040 · 583 | 88% · 4,978 · 604 |
| bz2 | **0.3%** · 4,164 · 1,079 | 94% · 12,475 · 6,233 |
| xz | 0.4% · 30,203 · 754 | **75%** · 27,275 · 6,526 |
| zstd | 0.7% · 520 · 186 | 91% · 225 · 183 |
| zstd, level 19 | **0.3%** · 21,460 · 102 | 89% · 13,425 · 231 |
| lz4 | 2.3% · **110 · 109** | 100% · **53 · 30** |
| brotli | **0.3%** · 1,425 · 444 | 86% · 3,123 · 845 |

What stands out:

- **Below about 200 bytes, almost nothing helps without a dictionary.** Most formats make the value larger.
- **For values up to about 1 KB, a dictionary matters far more than the format.** It more than halved the package records, while changing only the format saved 7 points at most.
- **zstd is the best all-round upgrade from gzip.** It's about the same size and much faster, above all to store.
- **Random-looking numbers barely shrink.** For float arrays, use lz4 or zstd and save the time.

Measured on one Windows PC with Python 3.11, zlib 1.3.1, backports.zstd 1.9.0, lz4 4.4.5 and brotli 1.2.1. Each column uses 50 values or fewer: 7 HTML pages, 3 label images and 5 float arrays. The small records and the arrays are made up. Expect the order to hold but not the exact times, and try your own data before deciding.

## Things to watch

- **sqlite-store 0.6.0 and earlier read only gzip and bz2.** Update every program that uses the file before storing anything else.
- **Every program that reads the values needs the package too.** With zstd, lz4 or brotli, that includes read-only ones.
- **A shelf has one dictionary, shared by the formats that can use it.** gzip, zlib and zstd can all use the same one.
- **Documents and tables aren't compressed,** so that SQLite can query them.

Values are stored in each format's own standard form, so other tools can read them, with two exceptions. brotli has no mark of its own, so its values start with `BR`. zstd can return wrong data when given the wrong dictionary, so its values that use one start with `ZD` and the dictionary's 4-byte checksum.
