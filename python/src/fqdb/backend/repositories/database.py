"""SQLite connection, schema and transaction lifetime for one data root."""

from contextlib import contextmanager
import sqlite3

from fqdb.layout import runtime_path
from fqdb.backend.spring import manage


class Database:
    def __init__(self, root, *, check_available=None):
        self.root = root
        self._check_available = check_available
        self.path = runtime_path(root, "state") / "index.sqlite3"
        if self._check_available is not None:
            self._check_available()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.db() as c:
            c.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT,
                day TEXT, version INTEGER, body TEXT NOT NULL,
                UNIQUE(dataset,frequency,day,version));
            CREATE TABLE IF NOT EXISTS active(dataset TEXT,frequency TEXT,day TEXT,hash TEXT,
                verified_at TEXT,mtime_ns INTEGER,size INTEGER,
                PRIMARY KEY(dataset,frequency,day));
            CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,body TEXT NOT NULL,status TEXT,
                reason TEXT,progress REAL DEFAULT 0,attempts INTEGER DEFAULT 0,
                updated_at TEXT,next_retry REAL DEFAULT 0,metrics TEXT DEFAULT '{}');
            CREATE TABLE IF NOT EXISTS hidden_task_history(id TEXT PRIMARY KEY);
            CREATE INDEX IF NOT EXISTS tasks_status_id ON tasks(status,id);
            CREATE TABLE IF NOT EXISTS reports(id INTEGER PRIMARY KEY,created_at TEXT,body TEXT);
            CREATE TABLE IF NOT EXISTS local_removals(id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS verified_versions(hash TEXT PRIMARY KEY,
                verified_at TEXT,mtime_ns INTEGER,size INTEGER);
            CREATE TABLE IF NOT EXISTS bt_verified_versions(hash TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS subscriptions(id TEXT PRIMARY KEY,body TEXT,next_run REAL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS subscription_packages(id TEXT PRIMARY KEY,body TEXT NOT NULL);
            """)

    @contextmanager
    def db(self):
        if self._check_available is not None:
            self._check_available()
        c = sqlite3.connect(self.path, timeout=30)
        c.row_factory = sqlite3.Row
        try:
            yield c
            c.commit()
        finally:
            c.close()

    def _storage(self, operation, **args):
        if self._check_available is not None:
            self._check_available()
        return manage(operation if "." in operation else "storage." + operation, {"path": str(self.path), **args})
