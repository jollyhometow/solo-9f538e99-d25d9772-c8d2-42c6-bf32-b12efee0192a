# svc.test. 区域发布系统

面向运维的内网 `svc.test.` 区域发布平台：FastAPI 操作网页 + dnslib UDP 权威 DNS + SQLite 版本存储。
网页整版提交 A/CNAME 记录、查看当前版本、发起真实 UDP 查询；发布原子生效，查询永不被发布打断。

## 快速开始

```bash
docker compose up --build
# 网页:  http://localhost:8000
# DNS:   dig @127.0.0.1 -p 5353 app.svc.test. A
```

`docker compose` 起两个节点，同一镜像、不同角色：

| 服务 | 角色 | 网页 | DNS | 数据卷 |
| --- | --- | --- | --- | --- |
| `primary` | 主节点：唯一可发布 | http://localhost:8000 | `127.0.0.1:5353/udp` | `zone-data` |
| `standby` | 备用节点：只读 + 手动同步 | http://localhost:8001 | `127.0.0.1:5354/udp` | `zone-standby-data` |

每个容器同时运行网页（8000/tcp）与权威 DNS（5353/udp），SQLite 各自落在命名卷里，重启不丢版本。

本地直跑（Python 3.11+）：

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
ZONE_DB=data/zone.db DNS_BIND=127.0.0.1 DNS_PORT=5353 WEB_PORT=8000 .venv/bin/python -m app.main
```

备用节点（另一个终端）：

```bash
NODE_ROLE=standby PRIMARY_URL=http://127.0.0.1:8000 \
ZONE_DB=data/standby.db DNS_BIND=127.0.0.1 DNS_PORT=5354 WEB_PORT=8001 \
.venv/bin/python -m app.main
```

## 区域文本格式

每行一条记录，`#` 起为注释，名称可写相对名或 FQDN：

```
web A 10.0.0.10 60
web A 10.0.0.11 60        # 同名多 A 轮询
api CNAME web             # 别名只能指向本区域已定义的名称
app CNAME api             # 允许多级链，必须终结于 A 记录
```

每次提交即一个**完整新版本**（不是增量）。规则：

- CNAME 目标必须是本版本内已定义的 `svc.test.` 区域内名称；悬空、循环（含自环）、指向区域外，整版拒绝；
- 同一名称不能同时有 A 与 CNAME；A 值必须是合法 IPv4；
- 校验或写入任一失败，整版不生效，当前版本继续服务。

## 一致性与原子性设计

- **整版原子发布**：版本行 + 全部记录行 + `current_version` 指针在同一个 SQLite 事务
  （`BEGIN IMMEDIATE … COMMIT`）中落库；任何写入失败整体回滚，库中不会留下半版，
  重启后按指针恢复的只会是完整版本。
- **发布期间照常解析**：DNS 线程只读内存中的不可变 `Snapshot`；发布提交成功后一次性
  原子换引用，查询不等待、不阻塞。
- **单次查询同一版本**：每个查询在开始时捕获一次快照引用，整条 CNAME 链与最终 A
  地址都来自这同一个版本，绝不跨版本拼接。
- **重启恢复**：启动时从 SQLite 读取 `current_version` 指向的版本重建快照；另有每
  2 秒（`REFRESH_INTERVAL`）的对账线程兜底，DB 指针与内存快照不一致时以库为准。

## 只读备用节点（standby）

备用节点用同一镜像、`NODE_ROLE=standby` 启动，指向主节点的 `PRIMARY_URL`。
它**不能发布区域**（`POST /publish` 返回 405，页面上也没有发布表单），只做三件事：
查看已同步的主节点版本、手动同步、从本页发起真实 DNS 查询。

同步流程（网页上的“立即从主节点同步”）：

1. 读取主节点当前版本标识，再拉取该版本的**整版 A/CNAME 记录**（只读接口）；
2. 校验传输完整性：记录数一致 + SHA-256 摘要一致，并重新跑一遍整版校验规则；
3. 在一个 SQLite 事务里写入版本、全部记录并移动 `current_version` 指针；
4. 事务提交后才一次性切换内存快照，DNS 从此应答新版本。

由此保证：

- **取得整版后才切换应答**：传输/校验期间仍回答上一完整版本；主节点不可达、传输中断、
  摘要不符或落库失败时保留该版本，继续解析；
- **删除同样被同步**：同步是整版替换，主节点新版删掉的记录在备用节点同步后一并消失；
- **重启可继续解析**：同步版本已落库，重启按指针恢复；
- **迟到的旧版不会覆盖新版**：版本带主节点身份与序号，应用事务内比较，若已生效的是
  同源更新的版本，旧传输整体丢弃（两个同步交错时最终生效的一定是较新的源版本）；
- **主节点照常**：同步接口只读，主节点的发布与查询不受影响。

## 网页与 API

| 入口 | 说明 |
| --- | --- |
| `GET /` | 当前版本记录、查询表单、版本历史；主节点另有发布表单，备用节点另有同步按钮 |
| `POST /publish` | 表单 `zone_text` + `note`；校验失败 400、写入失败 500、成功 303 |
| `GET /query?name=&qtype=` | 网页发起真实 UDP 查询（A/CNAME/ANY） |
| `POST /sync` | 仅备用节点：手动从主节点同步整版；成功 303、失败 502（保留旧版） |
| `GET /api/current` | 当前版本 JSON |
| `GET /api/versions` | 版本历史 JSON |
| `GET /api/sync` | 主节点只读：节点 ID、当前版本号、记录数、摘要 |
| `GET /api/sync/version?source_id=&version=` | 主节点只读：指定版本的整版记录 + 摘要；版本已变化返回 409 |

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `NODE_ROLE` | `primary` | `primary` 发布；`standby` 只读同步 |
| `PRIMARY_URL` | 空 | 备用节点必填，如 `http://primary:8000` |
| `SYNC_TIMEOUT` | `10.0` | 备用节点单次同步 HTTP 超时（秒） |
| `ZONE_DB` | `./data/zone.db`（镜像内 `/data/zone.db`） | SQLite 路径 |
| `DNS_BIND` / `DNS_PORT` | `0.0.0.0` / `5353` | UDP 权威 DNS 监听 |
| `WEB_HOST` / `WEB_PORT` | `0.0.0.0` / `8000` | 网页监听 |
| `DNS_QUERY_HOST` | `127.0.0.1` | 网页发起查询的目标地址 |
| `REFRESH_INTERVAL` | `2.0` | 内存快照与 DB 对账周期（秒） |

## 验证

```bash
.venv/bin/python tests/e2e_test.py          # 主节点：发布 / 校验 / 原子性 / 重启
.venv/bin/python tests/standby_e2e_test.py  # 备用节点：同步 / 删除传播 / 故障 / 交错
```

覆盖：事务原子性（唯一约束触发半途失败 → 无半版）、整版校验拒绝（悬空/循环/外部目标/
类型冲突/非法地址/区域外名称）、链式解析与 NXDOMAIN/REFUSED/NODATA、发布期间并发查询的
单版本一致性、写入失败（DB 路径被替换为目录 → 500、旧版照常应答、恢复后可继续发布）、
重启后版本与记录完整恢复。

备用节点套件覆盖：只读（无发布入口、405）、手动同步整版、真实 DNS 应答、主节点删除记录后
同步即删除旧记录、同步前与同步期间继续回答上一完整版本、主节点不可达 / 传输截断 / 摘要不符 /
落库失败均保留旧版、重启恢复、并发与交错同步（迟到的旧版被拒绝、不留下版本行）、
以及主节点发布与查询不受影响。
