import re
from pathlib import Path

from setuptools import setup

HERE = Path(__file__).parent
REPO = "https://github.com/kfkelvinng/sqlite-store"
VERSION = re.search(r'^__version__ = "([^"]+)"',
                    (HERE / "sqlite_shelve" / "__init__.py").read_text(encoding="utf-8"), re.M).group(1)


def long_description() -> str:
    """The README, with links made absolute: PyPI can't follow links relative to the repo."""
    text = (HERE / "README.md").read_text(encoding="utf-8")
    raw = "https://raw.githubusercontent.com/kfkelvinng/sqlite-store/main/"
    text = re.sub(r"(!\[[^\]]*\]\()(?!https?://)([^)\s]+)\)", lambda m: f"{m[1]}{raw}{m[2]})", text)
    text = re.sub(r"(?<!!)(\[[^\]]*\]\()#", lambda m: f"{m[1]}{REPO}#", text)  # PyPI's headings have no anchors
    text = re.sub(r"(?<!!)(\[[^\]]*\]\()(?!https?://|mailto:)([^)\s]+)\)",
                  lambda m: f"{m[1]}{REPO}/blob/main/{m[2]})", text)
    return text


setup(
    name="sqlite-store",
    version=VERSION,
    description="Keep Python objects, JSON documents and queryable rows in one "
                "SQLite file, using only the standard library",
    long_description=long_description(),
    long_description_content_type="text/markdown",
    url=REPO,
    project_urls={
        "Source": REPO,
        "Issues": f"{REPO}/issues",
        "Comparison": f"{REPO}/blob/main/COMPARISON.md",
    },
    author="Kelvin Ng",
    license="Apache-2.0",
    # A package rather than a single module, so it can ship py.typed (PEP 561):
    # type checkers then use its hints when it is installed from PyPI.
    packages=["sqlite_shelve"],
    package_data={"sqlite_shelve": ["py.typed"]},
    python_requires=">=3.9",
    extras_require={  # only for shelves opened with these; everything else needs no other package
        "zstd": ['backports.zstd; python_version < "3.14"'],
        "lz4": ["lz4"],
        "brotli": ["brotli"],
    },
    keywords=["sqlite", "shelve", "dict", "cache", "pickle", "json", "document store"],
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3 :: Only",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "Programming Language :: Python :: 3.14",
        "Topic :: Database",
        "Typing :: Typed",
    ],
)
