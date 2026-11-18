"""Entrypoint: wire up storage, snapshot, DNS server, and web UI.

Two roles, same code:
  * primary  (default) - publishes full versions, serves DNS.
  * standby  (NODE_ROLE=standby) - never publishes; an operator presses
    "sync" in its web UI to pull the primary's current complete version,
    which is then applied atomically and served by local DNS.

Run:  python -m app.main
Env:  NODE_ROLE (primary|standby), ZONE_DB (default ./data/zone.db),
      PRIMARY_URL (standby: e.g. http://zonedns:8000),
      SYNC_TIMEOUT (10.0s), DNS_BIND (0.0.0.0), DNS_PORT (5353),
      WEB_HOST (0.0.0.0), WEB_PORT (8000), REFRESH_INTERVAL (2.0 seconds)
"""

import os
import sys
import threading
import time
import uuid

import uvicorn

from .deps import runtime
from .dns_server import start_dns_server
from .store import Store
from .sync import SyncManager, load_current_into_runtime


def log(msg):
    print(f"[zonedns] {msg}", file=sys.stderr, flush=True)


def load_current_into_holder():
    load_current_into_runtime(runtime, log=log)


def init_node_identity():
    """A stable per-database node id, so peers can tell which node authored
    a version it holds (and therefore which one is newer)."""
    node_id = runtime.store.get_meta("node_id")
    if not node_id:
        node_id = uuid.uuid4().hex
        runtime.store.set_meta("node_id", node_id)
    runtime.node_id = node_id


def refresh_loop():
    """Safety net: re-sync the in-memory snapshot with the DB pointer.

    Normal publishes/syncs swap the snapshot immediately; this only matters
    if the DB changed out-of-band. Reads never block queries."""
    while True:
        time.sleep(runtime.refresh_interval)
        try:
            vid = runtime.store.current_version_id()
            snap = runtime.holder.get()
            if vid is not None and (snap is None or snap.version_id != vid):
                log(f"refresh: DB current version is v{vid}, reloading snapshot")
                load_current_into_holder()
        except Exception as exc:  # keep serving the in-memory snapshot
            log(f"refresh: {exc!r}")


def main():
    db_path = os.environ.get("ZONE_DB", os.path.join("data", "zone.db"))
    dns_bind = os.environ.get("DNS_BIND", "0.0.0.0")
    dns_port = int(os.environ.get("DNS_PORT", "5353"))
    web_host = os.environ.get("WEB_HOST", "0.0.0.0")
    web_port = int(os.environ.get("WEB_PORT", "8000"))
    runtime.refresh_interval = float(os.environ.get("REFRESH_INTERVAL", "2.0"))

    role = os.environ.get("NODE_ROLE", "primary").strip().lower()
    if role in ("secondary", "replica", "backup"):
        role = "standby"
    if role not in ("primary", "standby"):
        log(f"invalid NODE_ROLE={role!r}; expected primary|standby")
        raise SystemExit(2)
    runtime.role = role
    runtime.primary_url = os.environ.get("PRIMARY_URL", "").strip()
    runtime.sync_timeout = float(os.environ.get("SYNC_TIMEOUT", "10.0"))
    if role == "standby" and not runtime.primary_url:
        log("NODE_ROLE=standby requires PRIMARY_URL")
        raise SystemExit(2)

    db_dir = os.path.dirname(os.path.abspath(db_path))
    os.makedirs(db_dir, exist_ok=True)

    runtime.store = Store(db_path)
    runtime.store.init()
    init_node_identity()
    runtime.dns_query_host = os.environ.get("DNS_QUERY_HOST", "127.0.0.1")
    runtime.dns_query_port = dns_port
    runtime.syncer = SyncManager(runtime)

    load_current_into_holder()  # restart: resume exactly the committed version
    if role == "standby":
        runtime.syncer.adopt_existing()

    start_dns_server(runtime.holder.get, dns_bind, dns_port)
    log(f"{role} node {runtime.node_id[:8]}: authoritative UDP DNS for "
        f"svc.test. on {dns_bind}:{dns_port}")

    threading.Thread(target=refresh_loop, daemon=True).start()

    log(f"web UI on http://{web_host}:{web_port} (role={role})")
    uvicorn.run("app.web:app", host=web_host, port=web_port, log_level="info")


if __name__ == "__main__":
    main()
