"""Shared runtime state, wired up once in main and used by web + DNS."""

import threading
import uuid

from .zone import SnapshotHolder, ZONE


class Runtime:
    def __init__(self):
        self.store = None
        self.holder = SnapshotHolder()
        # serializes publish+swap so snapshot order matches commit order
        self.publish_lock = threading.Lock()
        # serializes synced applies so one stale transfer can't land between
        # another transfer's commit and its snapshot swap
        self.apply_lock = threading.Lock()
        self.zone = ZONE
        self.dns_query_host = "127.0.0.1"  # where the web UI sends real queries
        self.dns_query_port = 5353
        self.refresh_interval = 2.0  # seconds; DB re-sync safety net

        # node role: "primary" publishes; "standby" only pulls + serves
        self.role = "primary"
        self.node_id = uuid.uuid4().hex  # stable id of the versions we author
        self.primary_url = ""            # standby: base URL of the primary
        self.sync_timeout = 10.0         # seconds, per HTTP request
        self.syncer = None               # standby only


runtime = Runtime()
