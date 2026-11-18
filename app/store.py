"""SQLite persistence for zone versions.

A publish is one transaction: insert version row + all record rows + move
the current_version pointer. Any failure rolls the whole thing back, so the
database never holds a half-written version and the previous version stays
current. A restart simply reloads whatever the pointer names."""

import sqlite3
from datetime import datetime, timezone

SCHEMA = """
CREATE TABLE IF NOT EXISTS versions (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at     TEXT NOT NULL,
    note           TEXT NOT NULL DEFAULT '',
    source_id      TEXT NOT NULL DEFAULT '',
    source_version INTEGER
);
CREATE TABLE IF NOT EXISTS records (
    version_id INTEGER NOT NULL REFERENCES versions(id),
    name       TEXT NOT NULL,
    rtype      TEXT NOT NULL CHECK (rtype IN ('A', 'CNAME')),
    value      TEXT NOT NULL,
    ttl        INTEGER NOT NULL,
    UNIQUE (version_id, name, rtype, value)
);
CREATE INDEX IF NOT EXISTS idx_records_version ON records(version_id);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class StaleVersionError(Exception):
    """A synced version arrived after a same-source newer version was applied.

    Raised inside the apply transaction, so the newer version stays current
    and the late/old transfer leaves no trace."""

    def __init__(self, current_source_id, current_source_version, incoming_version):
        self.current_source_id = current_source_id
        self.current_source_version = current_source_version
        self.incoming_version = incoming_version
        super().__init__(
            f"stale synced version v{incoming_version} "
            f"(already at v{current_source_version} from source {current_source_id})"
        )


class SourceMismatchError(Exception):
    """Synced version belongs to a different primary than the one on disk."""

    def __init__(self, incoming_source_id, local_source_id):
        self.incoming_source_id = incoming_source_id
        self.local_source_id = local_source_id
        super().__init__(
            f"version came from primary {incoming_source_id}, but this standby "
            f"holds versions from {local_source_id}"
        )


class VersionAlreadyCurrent(Exception):
    """The exact same upstream version is already applied; nothing to do."""

    def __init__(self, local_version_id, source_version):
        self.local_version_id = local_version_id
        self.source_version = source_version
        super().__init__(f"source version v{source_version} is already current")


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Store:
    def __init__(self, path):
        self.path = path

    def _connect(self):
        # autocommit mode; transactions are opened explicitly
        conn = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 15000")
        return conn

    def init(self):
        conn = self._connect()
        try:
            conn.executescript(SCHEMA)
            # migrate databases created before standby support existed
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(versions)")}
            if "source_id" not in cols:
                conn.execute(
                    "ALTER TABLE versions ADD COLUMN source_id TEXT NOT NULL DEFAULT ''"
                )
            if "source_version" not in cols:
                conn.execute("ALTER TABLE versions ADD COLUMN source_version INTEGER")
        finally:
            conn.close()

    def publish(self, rows, note="", source_id=None):
        """Atomically store a full version and make it current.

        rows: list of (name, rtype, value, ttl).
        Returns (new version id, created_at). Raises on any write failure;
        the previous current version is untouched.

        On a primary, source_id is this node's own id, so peers can tell
        which upstream version a transferred copy came from.
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            created = utcnow()
            cur = conn.execute(
                "INSERT INTO versions (created_at, note, source_id) VALUES (?, ?, ?)",
                (created, note, source_id or ""),
            )
            vid = cur.lastrowid
            conn.executemany(
                "INSERT INTO records (version_id, name, rtype, value, ttl)"
                " VALUES (?, ?, ?, ?, ?)",
                [(vid, n, t, v, ttl) for n, t, v, ttl in rows],
            )
            conn.execute(
                "UPDATE versions SET source_version = ? WHERE id = ?", (vid, vid)
            )
            conn.execute(
                "INSERT INTO meta (key, value) VALUES ('current_version', ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(vid),),
            )
            conn.execute("COMMIT")
            return vid, created
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

    def apply_synced(self, rows, source_id, source_version, created_at=None,
                     note=""):
        """Atomically install a full version transferred from a primary node.

        This is a standby-only operation: it never creates a locally
        authored version. Everything happens in one transaction:

          1. compare the incoming (source_id, source_version) with the
             version currently applied from the same source; an older
             version raises StaleVersionError so a late transfer can never
             overwrite a newer version that is already serving, and an
             identical one raises VersionAlreadyCurrent;
          2. insert the version + all its rows;
          3. move current_version.

        Any failure rolls the whole transaction back, leaving the previous
        complete version current. Returns (new local version id, created_at).
        """
        if not source_id or source_version is None:
            raise ValueError("synced version requires source_id and source_version")
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur_row = conn.execute(
                "SELECT v.id, v.source_id, v.source_version FROM meta m"
                " JOIN versions v ON v.id = CAST(m.value AS INTEGER)"
                " WHERE m.key = 'current_version'"
            ).fetchone()
            cur_src = cur_row["source_id"] if cur_row is not None else None
            cur_ver = (
                int(cur_row["source_version"])
                if cur_row is not None and cur_row["source_version"] is not None
                else None
            )
            # A standby's local versions all come from one primary. If the
            # database already holds versions from a different primary, do
            # not mix them: the operator must reset the standby's store.
            if cur_row is not None and cur_src and cur_src != source_id:
                raise SourceMismatchError(source_id, cur_src)
            if cur_row is not None and cur_src == source_id and cur_ver is not None:
                if int(source_version) == cur_ver:
                    raise VersionAlreadyCurrent(int(cur_row["id"]), cur_ver)
                if int(source_version) < cur_ver:
                    raise StaleVersionError(source_id, cur_ver, int(source_version))

            created = created_at or utcnow()
            cur = conn.execute(
                "INSERT INTO versions (created_at, note, source_id, source_version)"
                " VALUES (?, ?, ?, ?)",
                (created, note, source_id, int(source_version)),
            )
            vid = cur.lastrowid
            conn.executemany(
                "INSERT INTO records (version_id, name, rtype, value, ttl)"
                " VALUES (?, ?, ?, ?, ?)",
                [(vid, n, t, v, ttl) for n, t, v, ttl in rows],
            )
            conn.execute(
                "INSERT INTO meta (key, value) VALUES ('current_version', ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(vid),),
            )
            conn.execute("COMMIT")
            return vid, created
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

    def get_meta(self, key, default=None):
        conn = self._connect()
        try:
            row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default
        finally:
            conn.close()

    def set_meta(self, key, value):
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, str(value)),
            )
        finally:
            conn.close()

    def current_version_id(self):
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT value FROM meta WHERE key = 'current_version'"
            ).fetchone()
            return int(row["value"]) if row else None
        finally:
            conn.close()

    def load_version(self, vid):
        conn = self._connect()
        try:
            v = conn.execute(
                "SELECT id, created_at, note, source_id, source_version"
                " FROM versions WHERE id = ?", (vid,)
            ).fetchone()
            if v is None:
                return None
            rows = conn.execute(
                "SELECT name, rtype, value, ttl FROM records"
                " WHERE version_id = ? ORDER BY name, rtype, value",
                (vid,),
            ).fetchall()
            return {
                "id": v["id"],
                "created_at": v["created_at"],
                "note": v["note"],
                "source_id": v["source_id"] or None,
                "source_version": v["source_version"],
                "rows": [(r["name"], r["rtype"], r["value"], r["ttl"]) for r in rows],
            }
        finally:
            conn.close()

    def load_current(self):
        vid = self.current_version_id()
        return None if vid is None else self.load_version(vid)

    def list_versions(self, limit=50):
        conn = self._connect()
        try:
            current = self.current_version_id()
            rows = conn.execute(
                "SELECT v.id, v.created_at, v.note, v.source_id, v.source_version,"
                " COUNT(r.rowid) AS n_records"
                " FROM versions v LEFT JOIN records r ON r.version_id = v.id"
                " GROUP BY v.id ORDER BY v.id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [
                {
                    "id": r["id"],
                    "created_at": r["created_at"],
                    "note": r["note"],
                    "records": r["n_records"],
                    "source_id": r["source_id"] or None,
                    "source_version": r["source_version"],
                    "current": r["id"] == current,
                }
                for r in rows
            ]
        finally:
            conn.close()
