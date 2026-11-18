"""FastAPI operations UI.

Primary role: publish full zone versions, view the current version, issue
real DNS queries, and expose read-only sync endpoints for standby nodes.

Standby role: view the version last synced from the primary, trigger one
manual sync, and issue real DNS queries against its own authoritative
server. It has no publish path at all.
"""

import html
import sys

import dnslib
from fastapi import FastAPI, Form
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

from .deps import runtime
from .zone import (
    Snapshot,
    ZoneError,
    flatten_records,
    fqdn,
    parse_zone_text,
    rows_digest,
)

app = FastAPI(title="svc.test. zone publisher", docs_url=None, redoc_url=None)

PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><title>{title}</title>
<style>
 body {{ font-family: system-ui, sans-serif; margin: 2rem auto; max-width: 960px; color: #222; }}
 h1 {{ font-size: 1.4rem; }} h2 {{ font-size: 1.1rem; margin-top: 2rem; }}
 table {{ border-collapse: collapse; }} td, th {{ border: 1px solid #ccc; padding: 4px 10px; }}
 textarea {{ width: 100%; font-family: ui-monospace, monospace; }}
 input[type=text] {{ width: 24rem; }}
 .ok {{ background: #e6f7e6; border: 1px solid #8c8; padding: .6rem; }}
 .err {{ background: #fde8e8; border: 1px solid #c88; padding: .6rem; white-space: pre-wrap; }}
 .muted {{ color: #777; font-size: .9rem; }}
 .tag {{ background: #eef; border: 1px solid #99c; padding: 0 6px; border-radius: 3px; }}
 code {{ background: #f2f2f2; padding: 0 4px; }}
</style></head><body>
<h1>svc.test. 区域发布 <span class="muted">zone publisher</span></h1>
{body}
</body></html>"""


def esc(s):
    return html.escape(str(s), quote=True)


def page(body, title="svc.test. zone publisher", status_code=200):
    return HTMLResponse(PAGE.format(title=esc(title), body=body), status_code=status_code)


def is_standby():
    return runtime.role == "standby"


def current_snapshot():
    return runtime.holder.get()


def versions_table():
    try:
        versions = runtime.store.list_versions()
    except Exception as exc:  # e.g. store unavailable; page still renders
        return f"<p class='err'>版本历史读取失败：{esc(type(exc).__name__)}: {esc(exc)}</p>"
    rows = []
    for v in versions:
        mark = " ✅ current" if v["current"] else ""
        src = ""
        if v.get("source_version") is not None:
            src = (f"<span class='muted'>源 {esc((v.get('source_id') or '')[:8])}"
                   f" v{v['source_version']}</span>")
        rows.append(
            f"<tr><td>{v['id']}</td><td>{esc(v['created_at'])}</td>"
            f"<td>{v['records']}</td><td>{esc(v['note'])}{mark}</td><td>{src}</td></tr>"
        )
    if not rows:
        return "<p class='muted'>尚未发布任何版本。</p>"
    return ("<table><tr><th>版本</th><th>发布时间 (UTC)</th><th>记录数</th>"
            "<th>备注</th><th>来源</th></tr>" + "".join(rows) + "</table>")


def version_line(snap):
    if snap is None:
        return "<p><b>当前版本:</b> 无（DNS 对区域内查询返回 SERVFAIL）</p>"
    src = ""
    if snap.source_id:
        src = (f" <span class='tag'>同步自主节点 {esc(snap.source_id[:8])}"
               f" v{snap.source_version}</span>")
    return (f"<p><b>当前版本:</b> v{snap.version_id}{src} "
            f"<span class='muted'>发布于 {esc(snap.created_at)}</span></p>")


def records_table(snap):
    if snap is None:
        return "<p class='muted'>当前没有已发布版本。</p>"
    rows = []
    for name in sorted(snap.records):
        rec = snap.records[name]
        for ip in rec["A"]:
            rows.append(f"<tr><td>{esc(name)}</td><td>A</td><td>{esc(ip)}</td><td>{rec['ttl']}</td></tr>")
        if rec["CNAME"]:
            rows.append(
                f"<tr><td>{esc(name)}</td><td>CNAME</td><td>{esc(rec['CNAME'])}</td><td>{rec['ttl']}</td></tr>"
            )
    body = "".join(rows) or "<tr><td colspan=4 class='muted'>(空区域)</td></tr>"
    return ("<table><tr><th>名称</th><th>类型</th><th>值</th><th>TTL</th></tr>" + body + "</table>")


def query_form():
    return """
<h2>发起真实查询（UDP → 本机权威 DNS）</h2>
<form method="get" action="/query">
  <input type="text" name="name" placeholder="web 或 web.svc.test." required>
  <select name="qtype">
    <option>A</option><option>CNAME</option><option>ANY</option>
  </select>
  <button type="submit">查询</button>
</form>
"""


def primary_index_body(msg="", err=""):
    snap = current_snapshot()
    banner = ""
    if msg:
        banner += f"<div class='ok'>{esc(msg)}</div>"
    if err:
        banner += f"<div class='err'>{esc(err)}</div>"
    prefill = snap.zone_text() if snap is not None else "web A 10.0.0.1 60\napp CNAME web\n"
    return f"""
{banner}
<p class="muted">角色: <b>主节点 primary</b> · 节点 ID <code>{esc(runtime.node_id[:8])}</code></p>
<h2>当前版本记录</h2>
{version_line(snap)}
{records_table(snap)}
{query_form()}
<h2>发布新版（整版提交，校验/写入任一失败则整版拒绝）</h2>
<form method="post" action="/publish">
  <p class="muted">每行一条：<code>名称 A|CNAME 值 [TTL]</code>，# 为注释。
  CNAME 只能指向本区域内已定义的名称，循环或悬空将整版拒绝。</p>
  <textarea name="zone_text" rows="12">{esc(prefill)}</textarea>
  <p><input type="text" name="note" placeholder="备注（可选）"></p>
  <button type="submit">校验并发布</button>
</form>

<h2>版本历史</h2>
{versions_table()}
"""


def standby_index_body(msg="", err=""):
    snap = current_snapshot()
    banner = ""
    if msg:
        banner += f"<div class='ok'>{esc(msg)}</div>"
    if err:
        banner += f"<div class='err'>{esc(err)}</div>"
    last = runtime.syncer.last_result() if runtime.syncer else {}
    last_ok = last.get("ok")
    last_cls = "ok" if last_ok else ("err" if last_ok is False else "muted")
    last_txt = last.get("message") or "尚未同步"
    last_at = last.get("at") or "-"
    return f"""
{banner}
<p class="muted">角色: <b>备用节点 standby（只读）</b> · 节点 ID
<code>{esc(runtime.node_id[:8])}</code> · 主节点
<code>{esc(runtime.primary_url)}</code></p>
<p class="muted">备用节点不能发布区域；只能查看已同步版本、手动同步、发起真实查询。</p>

<h2>已同步的主节点版本</h2>
{version_line(snap)}
{records_table(snap)}

<h2>同步</h2>
<p class="muted">从主节点拉取整版 A/CNAME 记录；传输中断、校验失败或落库失败时
保留上一完整版本继续解析。同步只在整版完整落库后才切换应答。</p>
<form method="post" action="/sync">
  <button type="submit">立即从主节点同步</button>
</form>
<p>最近一次同步：<span class="{last_cls}">{esc(last_txt)}</span>
<span class="muted">（{esc(last_at)}）</span></p>

{query_form()}

<h2>版本历史（本地已应用）</h2>
{versions_table()}
"""


def index_body(msg="", err=""):
    if is_standby():
        return standby_index_body(msg=msg, err=err)
    return primary_index_body(msg=msg, err=err)


@app.get("/", response_class=HTMLResponse)
def index(msg: str = ""):
    return page(index_body(msg=msg))


@app.post("/publish", response_class=HTMLResponse)
def publish(zone_text: str = Form(...), note: str = Form("")):
    if is_standby():
        # a standby never authors versions; the primary remains the only writer
        body = ("<div class='err'>备用节点为只读：不能发布区域。"
                "请在主节点发布后回到本页执行“立即从主节点同步”。</div>"
                "<p><a href='/'>返回</a></p>")
        return page(body, title="只读备用节点", status_code=405)

    # 1) validate the whole candidate version; reject entirely on any problem
    try:
        parsed = parse_zone_text(zone_text)
    except ZoneError as exc:
        body = ("<div class='err'>校验失败，整版已拒绝，当前版本不受影响：\n"
                + esc("\n".join(exc.errors)) + "</div>"
                + "<p><a href='/'>返回</a></p>")
        return page(body, title="校验失败", status_code=400)

    rows = flatten_records(parsed)
    # 2) single atomic transaction; on write failure the old version stays current
    with runtime.publish_lock:
        try:
            vid, created = runtime.store.publish(
                rows, note=note.strip(), source_id=runtime.node_id
            )
        except Exception as exc:  # sqlite3.Error or IO failure
            print(f"publish write failed: {exc!r}", file=sys.stderr)
            body = (f"<div class='err'>写入失败（{esc(type(exc).__name__)}: {esc(exc)}），\n"
                    "整版未提交，当前版本继续生效。</div>"
                    "<p><a href='/'>返回</a></p>")
            return page(body, title="写入失败", status_code=500)
        # 3) commit succeeded: swap the in-memory snapshot for new queries
        runtime.holder.set(
            Snapshot(vid, created, parsed, runtime.node_id, vid)
        )
    return RedirectResponse(url=f"/?msg=已发布版本+v{vid}", status_code=303)


@app.post("/sync", response_class=HTMLResponse)
def sync():
    """Manual sync trigger on a standby: pull the primary's whole version."""
    if not is_standby():
        body = ("<div class='err'>本节点为主节点，无需同步；同步入口在备用节点。</div>"
                "<p><a href='/'>返回</a></p>")
        return page(body, title="主节点", status_code=400)
    result = runtime.syncer.sync_once()
    if result.get("ok"):
        return RedirectResponse(
            url="/?msg=" + html.escape(result["message"]), status_code=303
        )
    return page(index_body(err=result["message"]), title="同步未生效", status_code=502)


@app.get("/query", response_class=HTMLResponse)
def query(name: str = "", qtype: str = "A"):
    qtype = qtype.upper()
    if qtype not in ("A", "CNAME", "ANY"):
        return page("<div class='err'>仅支持 A / CNAME / ANY 查询</div><p><a href='/'>返回</a></p>",
                    status_code=400)
    try:
        qname = fqdn(name)
    except ValueError:
        qname = name.strip().lower().rstrip(".") + "."  # let the server REFUSE it
    try:
        pkt = dnslib.DNSRecord.question(qname, qtype).send(
            runtime.dns_query_host, runtime.dns_query_port, timeout=3
        )
        resp = dnslib.DNSRecord.parse(pkt)
    except Exception as exc:
        body = f"<div class='err'>查询失败: {esc(exc)}</div><p><a href='/'>返回</a></p>"
        return page(body, title="查询失败", status_code=502)

    rcode = dnslib.RCODE[resp.header.rcode]
    lines = [f";; ->>HEADER<<- rcode: {rcode}, aa: {resp.header.aa}"]
    for rr in resp.rr:
        lines.append(f"{rr.rname} {rr.ttl} IN {dnslib.QTYPE[rr.rtype]} {rr.rdata}")
    if not resp.rr:
        lines.append(";; (no answer records)")
    body = (f"<h2>查询 {esc(qname)} {qtype}</h2><pre>{esc(chr(10).join(lines))}</pre>"
            "<p><a href='/'>返回</a></p>")
    return page(body, title=f"query {qname}")


@app.get("/api/current")
def api_current():
    snap = current_snapshot()
    if snap is None:
        return {"version": None, "records": []}
    records = []
    for name in sorted(snap.records):
        rec = snap.records[name]
        for ip in rec["A"]:
            records.append({"name": name, "type": "A", "value": ip, "ttl": rec["ttl"]})
        if rec["CNAME"]:
            records.append({"name": name, "type": "CNAME", "value": rec["CNAME"], "ttl": rec["ttl"]})
    return {"version": snap.version_id, "created_at": snap.created_at, "records": records}


@app.get("/api/versions")
def api_versions():
    return runtime.store.list_versions()


# ---------------------------------------------------------------- sync (primary)
# Read-only endpoints a standby polls by hand. They never mutate anything on
# this node; publishing and local queries are untouched by their presence.
@app.get("/api/sync")
def api_sync_info():
    snap = current_snapshot()
    return {
        "node_id": runtime.node_id,
        "role": runtime.role,
        "zone": runtime.zone,
        "version": None if snap is None else snap.version_id,
        "record_count": None if snap is None else _record_count(snap),
        "digest": None if snap is None else _snapshot_digest(snap),
    }


@app.get("/api/sync/version")
def api_sync_version(source_id: str = "", version: int = -1):
    """Return one complete version as rows plus a digest.

    A standby asks for the exact (source_id, version) it saw in /api/sync;
    if the primary has since published a newer version this 409s, so the
    standby never applies a half-old view by accident.
    """
    snap = current_snapshot()
    if snap is None:
        return JSONResponse({"error": "no version published"}, status_code=404)
    if source_id != runtime.node_id or version != snap.version_id:
        return JSONResponse(
            {"error": "version moved", "node_id": runtime.node_id,
             "version": snap.version_id},
            status_code=409,
        )
    # The answer must describe exactly one version. If a publish lands while
    # we are reading, retry against the new snapshot instead of returning
    # rows that mix two versions (a standby could not detect that mix).
    for _ in range(5):
        snap = current_snapshot()
        if snap is None or snap.version_id != version:
            return JSONResponse(
                {"error": "version moved", "node_id": runtime.node_id,
                 "version": None if snap is None else snap.version_id},
                status_code=409,
            )
        rows = [list(r) for r in _snapshot_rows(snap)]
        after = current_snapshot()
        if after is snap:
            return {
                "node_id": runtime.node_id,
                "version": snap.version_id,
                "created_at": snap.created_at,
                "records": rows,
                "record_count": len(rows),
                "digest": rows_digest(rows),
            }
    return JSONResponse({"error": "publishing too fast, retry"}, status_code=409)


def _snapshot_rows(snap):
    for name in sorted(snap.records):
        rec = snap.records[name]
        for ip in rec["A"]:
            yield (name, "A", ip, rec["ttl"])
        if rec["CNAME"]:
            yield (name, "CNAME", rec["CNAME"], rec["ttl"])


def _record_count(snap):
    return sum(1 for _ in _snapshot_rows(snap))


def _snapshot_digest(snap):
    return rows_digest(_snapshot_rows(snap))
