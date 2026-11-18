"""Standby-node synchronization: pull a full zone version from a primary.

The primary exposes one read-only JSON endpoint with its current complete
version (version identity + every A/CNAME row + a SHA-256 digest). The
standby fetches it over HTTP with a hard timeout, checks the transfer is
complete and internally consistent, then applies it in a single SQLite
transaction and swaps the in-memory snapshot.

Guarantees:
  * a partial / truncated / corrupt / timed-out transfer is never applied;
  * while a sync is in flight (or failing) queries keep answering from the
    last complete version held in memory;
  * the applied version is durable, so a restart resumes from it;
  * a late transfer of an older upstream version cannot overwrite a newer
    one already applied from the same primary (enforced transactionally).
"""

import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from .store import (
    SourceMismatchError,
    StaleVersionError,
    VersionAlreadyCurrent,
)
from .zone import (
    Snapshot,
    ZoneError,
    records_from_rows,
    rows_digest,
    snapshot_from_rows,
)


class SyncError(Exception):
    """A sync attempt failed; the previously applied version keeps serving."""


def _fetch_json(url, timeout):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", "replace")[:200]
        except Exception:
            pass
        raise SyncError(f"primary returned HTTP {exc.code} {detail}".strip()) from exc
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SyncError(f"primary response is not valid JSON: {exc}") from exc


class Syncer:
    """One-directional pull replicator (standby side)."""

    def __init__(self, runtime):
        self.runtime = runtime
        self.state_lock = threading.Lock()
        self.last = {
            "at": None,
            "ok": None,
            "message": "尚未同步",
            "source_version": None,
        }

    # ------------------------------------------------------------ state
    def _set_last(self, ok, message, source_version=None):
        with self.state_lock:
            self.last = {
                "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "ok": ok,
                "message": message,
                "source_version": source_version,
            }

    def last_result(self):
        with self.state_lock:
            return dict(self.last)

    # ------------------------------------------------------------ fetch
    def fetch(self):
        rt = self.runtime
        base = rt.primary_url.rstrip("/")
        timeout = rt.sync_timeout
        meta = _fetch_json(base + "/api/sync", timeout)
        if not isinstance(meta, dict):
            raise SyncError("primary /api/sync did not return an object")
        if meta.get("zone") not in (None, rt.zone):
            raise SyncError(f"primary serves zone {meta.get('zone')!r}, expected {rt.zone!r}")
        source_id = meta.get("node_id")
        version = meta.get("version")
        if not source_id:
            raise SyncError("primary response has no node identity")
        if version is None:
            raise SyncError("主节点尚未发布任何版本，无可同步内容")

        q = urllib.parse.urlencode({"source_id": source_id, "version": version})
        full = _fetch_json(f"{base}/api/sync/version?{q}", timeout)

        if full.get("node_id") != source_id or full.get("version") != version:
            raise SyncError("primary version changed while transferring (retry)")
        rows = full.get("records")
        if not isinstance(rows, list):
            raise SyncError("primary response missing records array")
        if len(rows) != full.get("record_count"):
            raise SyncError(
                f"incomplete transfer: {len(rows)} of {full.get('record_count')} records"
            )
        got = rows_digest([tuple(r) for r in rows])
        if got != full.get("digest"):
            raise SyncError("transfer digest mismatch (corrupt or truncated)")

        # Same whole-version rules as a local publish; reject wholesale.
        try:
            parsed = records_from_rows([tuple(r) for r in rows])
        except (ZoneError, TypeError, ValueError) as exc:
            raise SyncError(f"transferred version failed validation: {exc}") from exc
        if rows_digest(
            [(n, t, v, ttl) for n, t, v, ttl in _flatten(parsed)]
        ) != got:
            raise SyncError("transfer digest mismatch after validation")
        return {
            "source_id": source_id,
            "source_version": int(version),
            "created_at": full.get("created_at"),
            "rows": [tuple(r) for r in rows],
            "parsed": parsed,
        }


def _flatten(parsed):
    out = []
    for name in sorted(parsed):
        rec = parsed[name]
        for ip in rec["A"]:
            out.append((name, "A", ip, rec["ttl"]))
        if rec["CNAME"]:
            out.append((name, "CNAME", rec["CNAME"], rec["ttl"]))
    return out


class SyncManager(Syncer):
    """Syncer plus the manual trigger used by the standby web UI.

    Concurrent attempts are allowed: each fetches independently and the
    apply transaction has the final say, so if two syncs overlap the older
    source version is discarded and the newer one wins regardless of which
    HTTP transfer finishes first.
    """

    def sync_once(self):
        """Fetch and atomically apply the primary's current version.

        Returns a result dict. Expected failures are reported, never raised;
        the currently serving snapshot is only replaced after the DB
        transaction commits the complete new version.
        """
        try:
            data = self.fetch()
        except urllib.error.URLError as exc:
            msg = f"主节点不可达或传输中断：{exc.reason}"
            self._set_last(False, msg)
            return {"ok": False, "message": msg, "reason": "unreachable"}
        except (SyncError, OSError, ValueError) as exc:
            msg = str(exc) or exc.__class__.__name__
            self._set_last(False, msg)
            return {"ok": False, "message": msg, "reason": "transfer"}

        rt = self.runtime
        with rt.apply_lock:
            try:
                vid, created = rt.store.apply_synced(
                    data["rows"],
                    data["source_id"],
                    data["source_version"],
                    created_at=data["created_at"],
                    note=f"synced from {data['source_id']} v{data['source_version']}",
                )
            except VersionAlreadyCurrent as exc:
                msg = f"主节点版本 v{exc.source_version} 已是最新，无需同步"
                self._set_last(True, msg, exc.source_version)
                return {"ok": True, "message": msg, "noop": True,
                        "source_version": exc.source_version}
            except StaleVersionError as exc:
                msg = (f"忽略迟到的旧版本 v{exc.incoming_version}；"
                       f"已生效的是 v{exc.current_source_version}")
                self._set_last(False, msg, exc.current_source_version)
                return {"ok": False, "message": msg, "reason": "stale",
                        "source_version": exc.current_source_version}
            except SourceMismatchError as exc:
                msg = (f"本地版本来自主节点 {str(exc.local_source_id)[:8]}，"
                       f"与当前 PRIMARY_URL 指向的 {str(exc.incoming_source_id)[:8]} 不同；"
                       "请清空备用节点数据卷后再同步")
                self._set_last(False, msg)
                return {"ok": False, "message": msg, "reason": "source"}
            except Exception as exc:  # DB write failure: keep old version
                msg = f"落库失败（{type(exc).__name__}: {exc}），保留上一完整版本"
                self._set_last(False, msg)
                return {"ok": False, "message": msg, "reason": "store"}
            # committed: swap snapshot only now, atomic reference change
            rt.holder.set(
                Snapshot(vid, created, data["parsed"],
                         data["source_id"], data["source_version"])
            )
        msg = f"已同步主节点 {data['source_id']} 版本 v{data['source_version']}（本地 v{vid}）"
        self._set_last(True, msg, data["source_version"])
        return {"ok": True, "message": msg, "local_version": vid,
                "source_version": data["source_version"]}

    def adopt_existing(self):
        """After a standby restart, report the synced version already held."""
        cur = self.runtime.store.load_current()
        if cur is not None and cur.get("source_id"):
            self._set_last(
                True,
                f"本地已保存同步版本 v{cur['source_version']}（同步源 {cur['source_id']}）",
                cur["source_version"],
            )


def load_current_into_runtime(runtime, log=print):
    """Reload the committed version after a restart (shared by both roles)."""
    current = runtime.store.load_current()
    if current is None:
        log("no published version in database yet")
        return
    runtime.holder.set(
        snapshot_from_rows(
            current["id"],
            current["created_at"],
            current["rows"],
            current.get("source_id"),
            current.get("source_version"),
        )
    )
    log(f"loaded current version v{current['id']} "
        f"({len(current['rows'])} records) from database")
