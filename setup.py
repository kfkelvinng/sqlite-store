from setuptools import setup

setup(
    name="sqlite-store",
    version="0.1.0",
    description="Sqlite Store",
    long_description=open("README.md", encoding="utf-8").read(),
    long_description_content_type="text/markdown",
    url="https://github.com/kfkelvinng/sqlite-store",
    author="Kelvin Ng",
    py_modules=["sqlite_shelve"],
    python_requires=">=3.6",
)
