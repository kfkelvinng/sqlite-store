try:
    from .sqlite_shelve import __version__, Connection, SqliteShelve, JsonShelve, JsonUnavailableError, TableNotFoundError, DictionaryNotFoundError, Table, Selection, Join, Statement, Trace
except ImportError:  # imported as a plain module, e.g. by pytest
    from sqlite_shelve import __version__, Connection, SqliteShelve, JsonShelve, JsonUnavailableError, TableNotFoundError, DictionaryNotFoundError, Table, Selection, Join, Statement, Trace
