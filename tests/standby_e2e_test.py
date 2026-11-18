#!/usr/bin/env python3
"""End-to-end verification for the read-only standby node.

Two real app processes run side by side (distinct DBs, web ports, DNS ports),
the second configured as NODE_ROLE=standby pulling from the first.

Covers:
  1. standby is read-only: no publish path, current version stays empty,
     DNS SERVFAIL until a sync happens
  2. manual sync from the standby web page applies the primary's whole version
  3. standby serves real DNS answers for the synced version
  4. deletions propagate: primary drops records in v2, sync removes them
  5. primary unreachable -> standby keeps serving the last synced version
  6. truncated/corrupt transfer -> not applied, old version keeps serving
  7. DB write failure during apply -> old version keeps serving
  8. restart -> synced version is reloaded from disk
  9. interleaved syncs: a late older transfer cannot overwrite the newer one
 10. primary publish + query unaffected by the standby

Run:  /tmp/testvenv/bin/python tests/standby_e2e_test.py
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import dnslib
import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

WEB = "http://127.0.0.1:18000"
SWEB = "http://127.0.0.1:18001"
DNS_PORT = 15353
SDNS_PORT = 15354
LOG = "/tmp/zonedns-standby-e2e.log"

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    line = f"[{'PASS' if cond else 'FAIL'}] {name}"
    if detail and not cond:
        line += f"  -- {detail}"
    print(line, flush=True)


def dns_query(name, qtype="A", port=DNS_PORT, timeout=3):
    pkt = dnslib.DNSRecord.question(name, qtype).send("127.0.0.1", port, timeout=timeout)
    return dnslib.DNSRecord.parse(pkt)


def answers_of(resp):
    return sorted(
        (str(rr.rname), dnslib.QTYPE[rr.rtype], str(rr.rdata)) for rr in resp.rr
    )


def publish(text, note=""):
    return httpx.post(WEB + "/publish", data={"zone_text": text, "note": note}, timeout=10)


def ssync():
    return httpx.post(SWEB + "/sync", timeout=30)


def sync_msg(resp):
    """Redirect target of a successful sync, decoded for message checks."""
    from urllib.parse import unquote

    loc = resp.headers.get("location", "")
    return unquote(loc)


def followed(resp):
    """Fetch the page a successful sync redirects to."""
    return httpx.get(SWEB + resp.headers.get("location", "/"), timeout=10)


def wait_http(url, proc, timeout=25):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"app exited early with {proc.returncode}; see {LOG}")
        try:
            if httpx.get(url, timeout=2).status_code < 500:
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError("app did not become ready; see " + LOG)


def start_app(dbpath, role, port, dns_port, primary_url=""):
    env = dict(
        os.environ,
        ZONE_DB=dbpath,
        NODE_ROLE=role,
        PRIMARY_URL=primary_url,
        SYNC_TIMEOUT="3",
        DNS_BIND="127.0.0.1",
        DNS_PORT=str(dns_port),
        WEB_HOST="127.0.0.1",
        WEB_PORT=str(port),
        REFRESH_INTERVAL="0.5",
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "app.main"],
        cwd=ROOT,
        env=env,
        stdout=open(LOG, "ab"),
        stderr=subprocess.STDOUT,
    )
    wait_http(f"http://127.0.0.1:{port}/api/current", proc)
    # DNS socket must answer too
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            dns_query("svc.test.", "A", port=dns_port)
            break
        except Exception:
            time.sleep(0.2)
    return proc


def stop_app(proc):
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def sync_page_has(text):
    return text in ssync().text


class FakePrimary:
    """Small local HTTP server that serves canned sync payloads.

    Used to inject a truncated/corrupt transfer, to hold one fetch open
    while another sync completes (deterministic interleaving), and to replay
    an old version after a newer one has been applied.
    """

    def __init__(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        self.meta = {}
        self.versions = {}        # upstream version -> full payload
        self.version_status = 200
        self.gates = {}           # version -> (entered Event, release Event)
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                from urllib.parse import parse_qs, urlsplit
                split = urlsplit(self.path)
                if split.path.startswith("/api/sync/version"):
                    q = parse_qs(split.query)
                    ver = int(q.get("version", ["0"])[0])
                    gate = outer.gates.get(ver)
                    if gate is not None:
                        gate[0].set()
                        gate[1].wait(timeout=20)
                    body = outer.versions.get(ver, {"error": "unknown version"})
                    status = outer.version_status
                elif split.path.startswith("/api/sync"):
                    body, status = outer.meta, 200
                else:
                    body, status = {"error": "nope"}, 404
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def publish(self, version, records):
        from app.zone import rows_digest
        payload = {
            "node_id": self.meta.get("node_id"),
            "version": version,
            "created_at": f"2026-01-{version:02d}T00:00:00+00:00",
            "records": [list(r) for r in records],
            "record_count": len(records),
            "digest": rows_digest([tuple(r) for r in records]),
        }
        self.versions[version] = payload
        self.meta = {
            "node_id": self.meta.get("node_id"),
            "role": "primary",
            "zone": "svc.test.",
            "version": version,
            "record_count": len(records),
            "digest": payload["digest"],
        }
        return payload

    def close(self):
        for _, release in self.gates.values():
            release.set()
        self.httpd.shutdown()
        self.httpd.server_close()


def main():
    tmp = tempfile.mkdtemp(prefix="zonedns-standby-e2e-")
    pdb = os.path.join(tmp, "primary.db")
    sdb = os.path.join(tmp, "standby.db")
    open(LOG, "w").close()

    primary = start_app(pdb, "primary", 18000, DNS_PORT)
    standby = start_app(sdb, "standby", 18001, SDNS_PORT, primary_url=WEB)
    try:
        # 1. standby starts empty and read-only
        cur = httpx.get(SWEB + "/api/current", timeout=5).json()
        check("standby: starts with no version", cur["version"] is None)
        resp = dns_query("web.svc.test.", "A", port=SDNS_PORT)
        check("standby: no version -> SERVFAIL",
              dnslib.RCODE[resp.header.rcode] == "SERVFAIL")
        r = httpx.post(SWEB + "/publish", data={"zone_text": "x A 10.9.9.9"}, timeout=5)
        check("standby: publish endpoint is read-only (405)", r.status_code == 405,
              f"got {r.status_code}")
        page = httpx.get(SWEB + "/", timeout=5).text
        check("standby: UI has no publish form",
              "/publish" not in page and "立即从主节点同步" in page)

        # sync with nothing published on the primary is a clean no-op error
        r = ssync()
        check("standby: sync before primary has a version reports error",
              r.status_code == 502 and "尚未发布" in r.text)

        # 2. primary publishes v1
        v1 = ("web A 10.0.0.10 60\nweb A 10.0.0.11 60\napi CNAME web\n"
              "app CNAME api\ndb A 10.0.1.5 120\n")
        r = publish(v1, note="v1")
        check("primary: publish v1 -> 303", r.status_code == 303)

        # 3. manual sync from the standby page
        r = ssync()
        check("standby: sync -> 303", r.status_code == 303, f"{r.status_code} {r.text[:200]}")
        check("standby: sync redirect names primary version", "版本 v1" in sync_msg(r))
        check("standby: sync banner rendered on index", "版本 v1" in followed(r).text)
        cur = httpx.get(SWEB + "/api/current", timeout=5).json()
        check("standby: synced whole version (5 records)",
              len(cur["records"]) == 5, str(cur)[:220])
        want = sorted([
            ("app.svc.test.", "CNAME", "api.svc.test."),
            ("api.svc.test.", "CNAME", "web.svc.test."),
            ("web.svc.test.", "A", "10.0.0.10"),
            ("web.svc.test.", "A", "10.0.0.11"),
        ])
        resp = dns_query("app.svc.test.", "A", port=SDNS_PORT)
        check("standby: DNS answers chain from synced version",
              dnslib.RCODE[resp.header.rcode] == "NOERROR"
              and answers_of(resp) == want, str(answers_of(resp)))
        check("standby: authoritative bit set", resp.header.aa == 1)
        resp = dns_query("nope.svc.test.", "A", port=SDNS_PORT)
        check("standby: NXDOMAIN for dropped name",
              dnslib.RCODE[resp.header.rcode] == "NXDOMAIN")
        resp = dns_query("other.com.", "A", port=SDNS_PORT)
        check("standby: out-of-zone REFUSED",
              dnslib.RCODE[resp.header.rcode] == "REFUSED")

        # standby web page issues a real query against its own DNS
        r = httpx.get(SWEB + "/query", params={"name": "app", "qtype": "A"}, timeout=5)
        check("standby: web query page issues real query",
              r.status_code == 200 and "10.0.0.10" in r.text)

        # 4. primary deletes records and publishes v2; sync must delete them
        v2 = "web2 A 10.0.0.20 60\napp CNAME web2\n"
        r = publish(v2, note="v2")
        check("primary: publish v2 -> 303", r.status_code == 303)
        # before sync the standby still answers the complete v1
        resp = dns_query("web.svc.test.", "A", port=SDNS_PORT)
        check("standby: still serves previous v1 before sync",
              answers_of(resp) == [("web.svc.test.", "A", "10.0.0.10"),
                                   ("web.svc.test.", "A", "10.0.0.11")],
              str(answers_of(resp)))
        r = ssync()
        check("standby: second sync -> 303", r.status_code == 303)
        resp = dns_query("web.svc.test.", "A", port=SDNS_PORT)
        check("standby: deleted records are gone after sync",
              dnslib.RCODE[resp.header.rcode] == "NXDOMAIN",
              str(answers_of(resp)))
        resp = dns_query("app.svc.test.", "A", port=SDNS_PORT)
        check("standby: new v2 records serve after sync",
              answers_of(resp) == [("app.svc.test.", "CNAME", "web2.svc.test."),
                                   ("web2.svc.test.", "A", "10.0.0.20")],
              str(answers_of(resp)))
        check("standby: history shows source primary version",
              any(v.get("source_version") == 2
                  for v in httpx.get(SWEB + "/api/versions", timeout=5).json()))

        # idempotent re-sync of the same version
        r = ssync()
        check("standby: re-sync same version is a no-op",
              r.status_code == 303 and "已是最新" in sync_msg(r)
              and "已是最新" in followed(r).text)

        # consistent transfer under concurrent publishes: every fetched
        # payload is a complete single version (digest matches its rows)
        from app.zone import rows_digest as _digest

        def fetch_sync(web):
            info = httpx.get(web + "/api/sync", timeout=5).json()
            if info.get("version") is None:
                return None
            q = {"source_id": info["node_id"], "version": info["version"]}
            r = httpx.get(web + "/api/sync/version", params=q, timeout=5)
            if r.status_code != 200:
                return None
            body = r.json()
            assert _digest([tuple(x) for x in body["records"]]) == body["digest"]
            assert len(body["records"]) == body["record_count"]
            return body["version"]

        stop_pub = threading.Event()
        seen, bad = [], []

        def publisher():
            i = 0
            while not stop_pub.is_set():
                text = (f"w A 10.7.0.{i % 250 + 1} 30\nx CNAME w\n"
                        f"y A 10.8.0.{i % 250 + 1} 30\n")
                if publish(text, note=f"race{i}").status_code != 303:
                    bad.append("publish")
                i += 1
                time.sleep(0.05)

        def reader():
            while not stop_pub.is_set():
                try:
                    v = fetch_sync(WEB)
                    if v is not None:
                        seen.append(v)
                except AssertionError:
                    bad.append("mixed")
                except Exception as exc:  # noqa: BLE001
                    bad.append(repr(exc))
                time.sleep(0.002)

        pubs = [threading.Thread(target=publisher)]
        reads = [threading.Thread(target=reader) for _ in range(5)]
        for t in pubs + reads:
            t.start()
        time.sleep(2.0)
        stop_pub.set()
        for t in pubs + reads:
            t.join(timeout=10)
        check("transfer: concurrent publishes never yield a mixed payload",
              not bad and len(seen) >= 5,
              f"bad={bad[:3]} n={len(seen)} vers={sorted(set(seen))[-5:]}")

        # restore the known v2 content the following checks assume
        r = publish("web2 A 10.0.0.20 60\napp CNAME web2\n", note="v2 again")
        check("primary: republish known version after race", r.status_code == 303)
        r = ssync()
        check("standby: resync known version after race", r.status_code == 303)

        # 5. primary unreachable: standby keeps the last complete version
        stop_app(primary)
        r = ssync()
        check("standby: sync with primary down -> 502", r.status_code == 502)
        check("standby: failure page says primary unreachable",
              "不可达" in r.text or "传输中断" in r.text, r.text[:300])
        resp = dns_query("app.svc.test.", "A", port=SDNS_PORT)
        check("standby: DNS still serves last version while primary is down",
              answers_of(resp) == [("app.svc.test.", "CNAME", "web2.svc.test."),
                                   ("web2.svc.test.", "A", "10.0.0.20")],
              str(answers_of(resp)))

        # 8. restart the standby: synced version reloads from disk
        stop_app(standby)
        standby = start_app(sdb, "standby", 18001, SDNS_PORT, primary_url=WEB)
        cur = httpx.get(SWEB + "/api/current", timeout=5).json()
        check("standby: restart reloads synced version",
              len(cur["records"]) == 2, str(cur)[:200])
        resp = dns_query("web2.svc.test.", "A", port=SDNS_PORT)
        check("standby: restart resumes DNS resolution",
              answers_of(resp) == [("web2.svc.test.", "A", "10.0.0.20")],
              str(answers_of(resp)))

        # primary comes back with v2 intact: its publish + query still work
        primary = start_app(pdb, "primary", 18000, DNS_PORT)
        resp = dns_query("app.svc.test.", "A", port=DNS_PORT)
        check("primary: publishing and queries unaffected",
              answers_of(resp) == [("app.svc.test.", "CNAME", "web2.svc.test."),
                                   ("web2.svc.test.", "A", "10.0.0.20")],
              str(answers_of(resp)))
        r = publish("web3 A 10.0.0.30\napp CNAME web3\n", note="v3")
        check("primary: still publishes after standby syncs", r.status_code == 303)
        check("primary: query answers v3",
              answers_of(dns_query("app.svc.test.", "A", port=DNS_PORT))
              == [("app.svc.test.", "CNAME", "web3.svc.test."),
                  ("web3.svc.test.", "A", "10.0.0.30")])

        # 6/7/9 use a fake primary pointed at by a fresh standby process
        fake = FakePrimary()
        node = "fakeprimary0001"
        fdb = os.path.join(tmp, "fake.db")
        fake.meta = {"node_id": node}
        fake.versions = dict(fake.versions)
        fake.publish(1, [["other.svc.test.", "A", "10.9.0.1", 60]])  # other primary
        other_payload = fake.versions[1]
        fake.publish(11, [["new.svc.test.", "A", "10.2.0.2", 60]])
        fake.publish(10, [["old.svc.test.", "A", "10.1.0.1", 60]])
        fake.meta = dict(fake.versions[11], records=None)
        fake.meta = {k: v for k, v in fake.meta.items() if k != "records"}
        fake.meta["version"] = 11
        fstandby = start_app(fdb, "standby", 18002, 15355, primary_url=fake.url)

        def fsync():
            return httpx.post("http://127.0.0.1:18002/sync", timeout=30)

        def fsync_msg(r):
            from urllib.parse import unquote
            return unquote(r.headers.get("location", ""))

        def fdns(name):
            return dns_query(name, "A", port=15355)

        try:
            r = fsync()
            check("fake primary: v11 applied", r.status_code == 303)
            # a standby must not mix versions from two different primaries
            fake.meta = {k: v for k, v in other_payload.items() if k != "records"}
            fake.meta["node_id"] = "anotherprimary99"
            fake.versions[1]["node_id"] = "anotherprimary99"
            r = fsync()
            check("standby: version from a different primary is refused",
                  r.status_code == 502 and "不同" in r.text, r.text[:300])
            check("standby: still serving the original primary's version",
                  answers_of(fdns("new.svc.test."))
                  == [("new.svc.test.", "A", "10.2.0.2")])
            check("standby: different primary added no version row",
                  all(v.get("source_version") != 1 for v in httpx.get(
                      "http://127.0.0.1:18002/api/versions", timeout=5).json()))
            fake.meta = {k: v for k, v in fake.versions[11].items() if k != "records"}
            fake.meta["node_id"] = node
            fake.meta["version"] = 11
            check("fake primary: DNS serves v11",
                  answers_of(fdns("new.svc.test."))
                  == [("new.svc.test.", "A", "10.2.0.2")])
            r = fsync()
            check("fake primary: re-sync v11 no-op",
                  r.status_code == 303 and "已是最新" in fsync_msg(r))

            # 9. deterministic interleaving: hold the v12 transfer open, let a
            #    v13 sync complete first, then release v12. The late v12 must
            #    not overwrite v13.
            fake.publish(12, [["v12.svc.test.", "A", "10.1.2.12", 60]])
            fake.publish(13, [["v13.svc.test.", "A", "10.1.3.13", 60]])
            entered = threading.Event()
            release = threading.Event()
            fake.gates[12] = (entered, release)
            fake.meta = {k: v for k, v in fake.versions[12].items() if k != "records"}
            fake.meta["version"] = 12
            slow = {}

            def slow_sync():
                slow["resp"] = fsync()

            t = threading.Thread(target=slow_sync)
            t.start()
            check("interleave: v12 transfer is held open", entered.wait(timeout=10))
            fake.meta = {k: v for k, v in fake.versions[13].items() if k != "records"}
            fake.meta["version"] = 13
            r13 = fsync()
            check("interleave: v13 applied while v12 still transferring",
                  r13.status_code == 303 and "版本 v13" in fsync_msg(r13),
                  f"{r13.status_code} {fsync_msg(r13)}")
            check("interleave: DNS serves v13 before v12 lands",
                  answers_of(fdns("v13.svc.test."))
                  == [("v13.svc.test.", "A", "10.1.3.13")])
            release.set()
            t.join(timeout=25)
            r12 = slow.get("resp")
            check("interleave: late old v12 is rejected",
                  r12 is not None and r12.status_code == 502
                  and "旧版本" in r12.text,
                  f"{getattr(r12, 'status_code', None)} "
                  f"{r12.text[:300] if r12 is not None else ''}")
            check("interleave: v13 still current after late v12",
                  answers_of(fdns("v13.svc.test."))
                  == [("v13.svc.test.", "A", "10.1.3.13")])
            check("interleave: v12 never served",
                  dnslib.RCODE[fdns("v12.svc.test.").header.rcode] == "NXDOMAIN")
            check("interleave: no v12 version row committed",
                  all(v.get("source_version") != 12 for v in httpx.get(
                      "http://127.0.0.1:18002/api/versions", timeout=5).json()))

            # during a slow transfer DNS keeps answering the committed version
            fake.publish(14, [["v14.svc.test.", "A", "10.1.4.14", 60]])
            fake.publish(15, [["v15.svc.test.", "A", "10.1.5.15", 60]])
            entered2 = threading.Event()
            release2 = threading.Event()
            fake.gates[14] = (entered2, release2)
            fake.meta = {k: v for k, v in fake.versions[14].items() if k != "records"}
            fake.meta["version"] = 14
            fake.gates.pop(12, None)
            t2 = threading.Thread(target=lambda: fsync())
            t2.start()
            entered2.wait(timeout=10)
            held_ok = []
            for _ in range(10):
                resp = fdns("v13.svc.test.")
                held_ok.append(answers_of(resp)
                               == [("v13.svc.test.", "A", "10.1.3.13")])
                time.sleep(0.1)
            check("during sync: DNS keeps answering previous version",
                  all(held_ok))
            release2.set()
            t2.join(timeout=25)
            check("during sync: transfer then applies",
                  answers_of(fdns("v14.svc.test."))
                  == [("v14.svc.test.", "A", "10.1.4.14")])
            fake.gates.pop(14, None)

            # concurrent syncs of the same new version: exactly one applies
            fake.publish(19, [["v19.svc.test.", "A", "10.1.9.19", 60]])
            fake.meta = {k: v for k, v in fake.versions[19].items() if k != "records"}
            fake.meta["version"] = 19
            results = []
            rthreads = [threading.Thread(target=lambda: results.append(fsync()))
                        for _ in range(6)]
            for rt in rthreads:
                rt.start()
            for rt in rthreads:
                rt.join(timeout=30)
            check("concurrent: all syncs succeed or report already-current",
                  all(r.status_code == 303 for r in results),
                  str([r.status_code for r in results]))
            check("concurrent: exactly one applied, rest no-op",
                  sum("已是最新" in fsync_msg(r) for r in results) == 5,
                  str([fsync_msg(r) for r in results]))
            check("concurrent: v19 served",
                  answers_of(fdns("v19.svc.test."))
                  == [("v19.svc.test.", "A", "10.1.9.19")])
            versions = httpx.get("http://127.0.0.1:18002/api/versions", timeout=5).json()
            check("concurrent: only one v19 version row",
                  sum(v.get("source_version") == 19 for v in versions) == 1,
                  str(versions)[:300])


            # 6. corrupt / truncated transfer never applies
            before_corrupt = httpx.get(
                "http://127.0.0.1:18002/api/current", timeout=5).json()["version"]
            fake.meta = {k: v for k, v in fake.versions[14].items() if k != "records"}
            fake.meta["version"] = 16
            fake.versions[16] = dict(fake.versions[14], version=16, records=[],
                                     record_count=1)
            r = fsync()
            check("corrupt: truncated transfer -> 502 not applied",
                  r.status_code == 502, f"got {r.status_code}")
            fake.versions[16] = dict(
                fake.versions[14], version=16,
                records=[["x.svc.test.", "A", "1.2.3.4", 60]],
                record_count=1, digest="0" * 64)
            fake.meta = {k: v for k, v in fake.versions[16].items() if k != "records"}
            r = fsync()
            check("corrupt: digest mismatch -> 502 not applied", r.status_code == 502)
            fake.publish(16, [["bad.svc.test.", "CNAME", "missing.svc.test.", 60]])
            r = fsync()
            check("corrupt: invalid zone data -> 502 not applied",
                  r.status_code == 502 and "validation" in r.text, r.text[:300])
            check("corrupt: still serving v19",
                  answers_of(fdns("v19.svc.test."))
                  == [("v19.svc.test.", "A", "10.1.9.19")])
            check("corrupt: current version unchanged after rejected transfers",
                  httpx.get("http://127.0.0.1:18002/api/current", timeout=5)
                  .json()["version"] == before_corrupt)

            # 7. DB write failure during apply keeps the old version
            os.rename(fdb, fdb + ".real")
            os.mkdir(fdb)
            try:
                fake.publish(17, [["good.svc.test.", "A", "10.3.0.3", 60]])
                r = fsync()
                check("store failure: sync -> 502", r.status_code == 502,
                      f"got {r.status_code}")
                check("store failure: page says old version kept",
                      "保留上一完整版本" in r.text or "落库失败" in r.text)
                check("store failure: DNS still serves v19",
                      answers_of(fdns("v19.svc.test."))
                      == [("v19.svc.test.", "A", "10.1.9.19")])
            finally:
                os.rmdir(fdb)
                os.rename(fdb + ".real", fdb)
            time.sleep(1.2)
            fake.publish(20, [["good.svc.test.", "A", "10.3.0.3", 60]])
            r = fsync()
            check("recovery: sync works again -> 303", r.status_code == 303,
                  f"{r.status_code} {r.text[:300]}")
            check("recovery: DNS serves v20",
                  answers_of(fdns("good.svc.test."))
                  == [("good.svc.test.", "A", "10.3.0.3")])
            check("recovery: history has no failed-apply rows",
                  all(v.get("source_version") not in (12, 16, 17, 18)
                      for v in httpx.get(
                          "http://127.0.0.1:18002/api/versions", timeout=5).json()))
        finally:
            stop_app(fstandby)
            fake.close()
    finally:
        for p in (primary, standby):
            if p is not None and p.poll() is None:
                stop_app(p)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed checks:")
        for name in FAIL:
            print("  -", name)
    shutil.rmtree(tmp, ignore_errors=True)
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
