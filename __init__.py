try:
    from .sqlite_shelve import Connection, SqliteShelve
except ImportError:  # imported as a plain module, e.g. by pytest
    from sqlite_shelve import Connection, SqliteShelve
