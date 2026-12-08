# 联展展签发布系统（三档案馆 + 联展平台）与图录订单装订后端

纯 Python 标准库 + SQLite 的 HTTP 后端。三家档案馆各自独立启动，发布单调递增的
底稿版本与逐段公开决定；联展平台单独运行，负责组合引文、版本包、跨版本迁移、
授权撤回执行与编辑审定。图录订单与装订作业由独立的 `catalog_server.py` 提供，
**版式登记引用平台已生成的展签包号**，覆盖版式登记、批号入库、订单受理与整单
保住、发料独占、结单三去向对账、批次永久隔离、重制、一次交付与召回追溯。

## 组件

| 文件 | 说明 |
|---|---|
| `archive_server.py` | 档案馆服务：底稿版本（严格单调递增）、区间对应更正、逐段公开决定（馆内单调 seq） |
| `platform_server.py` | 联展平台：同步、展签、版本包、迁移、撤回执行、编辑审定（SQLite 持久化，可重启） |
| `verify_package.py` | 版本包离线校验器：不访问任何服务器，还原发布时证据 |
| `demo.py` | 展签系统可重跑演示（每次重建工作目录、动态端口、含进程重启） |
| `catalog_server.py` | 图录订单与装订作业：版式（引用展签包号）、规格、批号入库、整单贪心保住、发料独占、结单三去向对账、批次永久隔离、重制/交付/召回、幂等与并发串行化 |
| `catalog_demo.py` | 图录系统可重跑演示：自动拉起档案馆+平台+图录后端，覆盖争用改排、发料后隔离结单、交付后按批号召回、部分发料、幂等/并发/重启 |
| `common.py` | 规范化 JSON / SHA-256 / HTTP 微框架 |

运行展签演示：

```bash
python3 demo.py --dir /tmp/exhibition-demo
```

运行图录演示（自动启动一个档案馆与联展平台、产出真实展签包号，再启动图录后端；
12 个步骤全部带断言，结尾打印 `CATALOG DEMO PASS`）：

```bash
python3 catalog_demo.py --dir /tmp/catalog-demo
```

单独启动图录后端（`--platform-db` 以只读方式核验展签包号；也可用
`--platform-url http://127.0.0.1:9200` 经 HTTP 核验；两者都不给则接受包号但标注未核验）：

```bash
python3 catalog_server.py --port 9300 --db /data/catalog.sqlite \
    --platform-db /data/platform.sqlite
```

单独启动（展签系统演示会自动做这些）：

```bash
python3 archive_server.py  --id a1 --port 9101 --db /data/a1.sqlite
python3 platform_server.py --port 9200 --db /data/platform.sqlite \
    --archive a1=http://127.0.0.1:9101   # 重启时可省略，档案源已入库
python3 verify_package.py  pkg.json
```

## 数据模型要点

- **引用定位**：展签 = 段落列表；段落 = 切片列表；切片 =
  `(档案源, 底稿版, 段号, 字符起, 字符止, role)`。字符区间按 Unicode 码位
  （Python `str` 切片语义）。`role=display` 的切片按序连成段落展示文字；
  `role=attribution` 的切片只进版本包清单做署名核验，不在公开视图展示。
- **区间对应（更正）**：`{"old": {segment,start,end}, "new": [目标...]}`，
  一变多（拆段）、多变一（并段）都按此表达；`alternatives` 表达多义候选。
- **授权**：按 `(档案源, 段号)` 生效；公开决定带馆内单调 seq，平台按 seq 顺序应用，
  迟报旧决定（seq ≤ 已应用）一律跳过——旧版公开决定不会覆盖更新的授权/撤回；
  平台侧已知最新版号同样只增不减。

## 迁移规则（平台自动执行）

1. 只沿**唯一对应**迁移：旧区间重叠或含 `alternatives` → 编辑审定。
2. 对应条目两侧文字必须一致（平台用段全文核验）；一致则字符偏移对齐，
   重新排版（拆/并段）的切片**直接迁移**，可一片变多片。
3. 未触及更正的段按恒等对应迁移（同名段文字逐字相同）。
4. **正文改写**（对应两侧文字不一致）或文字/顺序不能保持 → 编辑审定；
   展签迁移是展签级原子的，任一切片失败则整条保持旧版引用（仍可公开服务）。
5. 编辑审定：`stay`（维持旧版）/ `suppress`（下架）/
   `accept_new`（接受新文字；改写须整条替换，多义须指定 `alternative` 序号）。

## 版本包与离线校验

`POST /labels/{id}/packages` 按定位生成版本包，清单含：段落明细（各切片定位、
文字、哈希）、**引用的精确版次** `exact_versions`、来源段全文（自包含）、
**发布时授权依据** `authorization_basis`（决定原文 + 决定哈希）。
`manifest_hash = sha256(规范化JSON(manifest))`；已下载的包用
`verify_package.py` 离线重算全部哈希并还原发布时证据——即使该展签后来被撤回。

## 撤回执行

- 每个公共端点（公开索引 `/public/labels`、展签详情、包目录
  `/public/labels/{id}/packages`、包文件 `/packages/{pid}[/file]`）在服务前
  先应用当前已获授权/撤回决定，因此撤回**立即**生效，无需显式同步。
- 展签任一切片被撤 → 整条展签及其全部版本包停止公开服务：索引移除、
  旧链接一律 `410 Gone`；不含被撤段的展签独立可下。
- 已下载的包不受影响（证据不可回收）；编辑端 `GET /admin/packages/{pid}`
  可查看证据，但响应中 `public` 字段标明当前不视为公开。

## 主要端点

档案馆：`POST /versions` `POST /corrections` `POST /disclosures`
`GET /versions/{v}` `GET /corrections/{from}/{to}` `GET /disclosures?since=N` `GET /state`

平台：`POST /labels` `POST /labels/{id}/packages` `POST /admin/sync[?full=1]`
`GET /public/labels[/{id}[/packages]]` `GET /packages/{pid}[/file]`
`GET /admin/labels` `GET /admin/review` `POST /admin/review/{rid}/resolve`
`GET /admin/packages/{pid}` `GET /admin/auth`

## 演示覆盖（`demo.py` 十个步骤）

三馆独立启动与同步 → 跨馆组合引文（含署名核验切片）→ 版本包生成与离线校验 →
a1 拆段（一变多）/ a2 并段（多变一）重新排版直接迁移 → a1 正文改写与 a3 多义
对应进编辑审定（accept_new / stay）→ a3 撤回 note：索引/包目录/文件端点的
缓存旧链接立即 410、仍授权展签独立可下 → 迟报旧版不覆盖新版授权
（版本号 409 + seq 守卫跳过 13 条旧决定）→ 平台进程重启后状态保持 →
已撤回展签的历史包离线校验仍通过、编辑端可查看但 `public=false`。

---

# 图录订单与装订作业（`catalog_server.py`）

面向联展各馆的纸质图录交付：印厂可能在散页已发装订台、甚至成书已交付后才发现
某批印件有瑕疵。本后端让馆员随时知道**哪些订单还能按量交付、哪些书需要重制或
召回**。它复用 `common.py` 的 JSON 微框架与 SQLite（WAL），所有写操作在进程内
全局锁 + 单个 SQLite 事务中完成。

## 领域模型

- **印件规格 `spec`**：如封面、专属插页、正文印张（`POST /specs`）。
- **图录版式 `layout`**：登记时必须引用一个**已存在的展签包号** `package_id`
  （平台 `packages.package_id`，用 `--platform-db` 只读查库或 `--platform-url`
  调 `GET /packages/{pid}` 核验），并登记每本需要的规格清单——**每种各一张**
  （`cat_layout_specs.qty` 保留每本用量，演示均为 1）。不同版式可共用同一规格
  （如甲/乙版式共用通用封面）。
- **批号 `batch` + 流水 `ledger`**：印件按 `(batch_id, spec_id)` 与张数入库；
  批号是隔离与追溯的最小单位。流水 `+入库 / -发料 / +退料`，批号当前自由库存
  = 流水代数和；批次状态 `good / quarantined`，隔离**永久**。
- **订单 `order`**：申报 `copies`（本数）与 `layout_ids`（可接受版式），整单
  只能用一个当前版式 `current_layout_id`（默认取列表第一个，也可在创建时指定）。
  `seq` 即接单先后（受理顺序）。首张料发出时写入 `locked_layout_id`，此后版式固定。
- **工单 `job`**：一单同时至多一张 `open` 工单（数据库部分唯一索引 + 代码双重
  保证）。发料明细 `cat_job_issues` 按批号/规格/张数落账并记负流水，发出的料
  由该工单独占（从自由库存扣除，规划时只服务本单）。
- **成书 `book`**：结单时登记全局唯一书号 `serial` 与每本各规格实际使用的批号
  （`cat_book_materials`）。书状态机：`good`（合格在库）→ 交付后 `delivered`；
  所用批号被隔离时，未交付的 `good → bad`（瑕疵不可交付），已交付的
  `delivered → recall`（召回清单）；`bad/recall` 不因再次隔离而回退。
- **去向与交付**：结单同时报 `returns`（剩料退回，记正流水）与 `waste`（废料）；
  `cat_deliveries` 保留一次交付记录与全部书号。

## 配齐规划与“保住整单”规则（核心）

`GET /orders`、`GET /orders/{id}`、`GET /state` 中的 `plan` 由 `plan_all()`
实时计算，是所有受理/发料闸门的唯一依据：

1. 已交付订单不再占用资源。
2. 对每张未交付订单，欠本数 `r = copies − 状态为 good 的成书数`（`bad` 不计）。
3. 若有未结工单，先汇总其**所持良品**（隔离批次内的料不算良品），按规格计算
   能完整装成的本数 `k = min_s floor(held_good[spec] / 每本用量)`，并截断到 `r`；
   **还需从库里配的本数 = max(0, r − k)**。
4. 按当前版式把所需张数（`还需本数 × 每本用量`）在该规格的良品批号中按
   `(入库时间, 批号)` 确定性贪心取料，产出 `arrangement`（配料安排）与
   `shortfalls`（缺口）。
5. 订单按 `seq` 先后处理，前序订单的虚拟配料从资源池扣减——**按接单先后保住
   能够同时配齐的整单**；保不住的订单 `phase=waiting`（待补）并保留。同一状态
   有多解时本实现给出确定性的一套，调用方也可通过改排选择其他可接受版式。

由此派生的硬规则：

- **受理**：`POST /orders` 插入后跑规划；新单（seq 最大）自身 `securable` 才
  返回 201，否则 409 且订单**不落库**（事务回滚），响应体带 `shortfalls`。
  因为旧单先于新单规划，“保住当前可配齐旧单”由贪心顺序天然保证，代码仍显式
  校验配齐集不缩小。
- **改排**：`POST /orders/{oid}/layout` 只能在申报的可接受版式内改；
  `locked_layout_id` 已置位（首张料发出）后一律 409。
- **发料**：`POST /orders/{oid}/jobs`（开工即发料，可带多行明细）与
  `POST /jobs/{jid}/issue`（对未结工单补发）。校验：批号存在且属于该规格、
  批次未隔离、库存够、累计发料不超过“尚欠本数 × 每本用量”（允许一次发全部
  或一部分）。落账后重新规划，若发料使**发料前已可配齐的任一订单**掉出
  配齐集，整体 409 回滚（错误列出受影响订单）——即“发料必须保得住当前可配齐
  的整单”。
- **结单**：`POST /jobs/{jid}/close`。每本书的规格集合必须与工单版式完全一致
  （每种各一张/约定用量），书号全局唯一；所有用料/退料/废料批号必须属于本工单
  发料。强制逐 `(规格,批号)` 对账：
  `发出数 = 成书用掉数 + 退回数 + 废料数`，不平则 409 且整笔回滚。
  产量可以低于计划（少成书、多退/废），如实记录；结单时按当时批号隔离状态
  判定每本书 `good/bad`。隔离后仍允许结单并留下实物去向。
- **隔离**：`POST /batches/{bid}/quarantine` 永久生效（重复调用返回同一影响
  快照）。未用该批料立即退出良品口径（自由库存、工单所持、已退回均然）；
  已装订成书按 `cat_book_materials` 实际用料逐本改状态并写事件，返回
  `recall_serials` / `defective_serials` / 工单内受影响料。
- **交付**：`POST /orders/{oid}/deliver` 要求该单 `good` 书数恰等于申报本数
  （少了 409 并报缺几本；多了 409 核对书号），一次交付全部合格书并写交付记录；
  交付后再被隔离的书进入召回清单，**不**回改交付、不产生重制义务。

## HTTP 端点

所有请求/响应均为 `application/json`，时间为 UTC ISO-8601。写接口支持幂等键
`idem_key`（放在请求体，或 `X-Idempotency-Key` 头）。

| 方法与路径 | 说明 / 关键请求体 |
|---|---|
| `GET /health` | 健康检查与平台核验来源 |
| `POST /specs` | `{spec_id?, name, note?}` 登记印件规格 |
| `GET /specs` | 规格列表（含该规格当前良品自由张数） |
| `POST /layouts` | `{layout_id?, name, package_id, specs:[{spec_id,qty?}], note?}`；引用并核验展签包号 |
| `GET /layouts` / `GET /layouts/{lid}` | 版式与每本规格清单 |
| `POST /batches`（别名 `POST /stock-in`） | `{batch_id?, spec_id, qty}` 按批号入库；同批号同规格可追加，隔离批不可再入 |
| `GET /batches` / `GET /batches/{bid}` | 批号库存、流水余额、隔离状态、用书追溯、工单占用、隔离影响 |
| `POST /batches/{bid}/quarantine` | `{reason?}` 永久隔离整批，返回受影响书号与工单料 |
| `POST /orders` | `{order_id?, title?, copies, layout_ids:[...], layout_id?}`；不可配齐 → 409（不落库） |
| `GET /orders` / `GET /orders/{oid}` | 订单 + 当前版式 + `plan`（配料安排/缺口/阶段）+ 工单/成书/交付 |
| `POST /orders/{oid}/layout` | `{layout_id}` 首料发出前改排 |
| `POST /orders/{oid}/jobs` | `{items:[{spec_id,batch_id,qty}]}` 开工建单并发料（一单一张未结工单） |
| `POST /jobs/{jid}/issue` | 同上，向未结工单补发（部分发料） |
| `GET /jobs/{jid}` | 工单：发料、退料、废料、成书、对账明细 |
| `POST /jobs/{jid}/close` | `{books:[{serial,materials:[{spec_id,batch_id,qty?}]}], returns:[{spec_id,batch_id,qty}], waste:[...]}` |
| `POST /orders/{oid}/deliver` | `{note?}` 凑齐整单合格书后一次交付 |
| `GET /books/{serial}` | 书号追溯：实际用料（批号+批次状态）、状态、事件链、所属订单与交付单 |
| `GET /recalls?batch_id=&order_id=` | 召回清单（已交付后受隔离影响的书），可按批号/订单过滤 |
| `GET /inventory` | 按批号的入库/自由良品/工单占用/用掉/退回/废料总览 |
| `GET /state` | 全局计数与全部订单规划 |

错误约定：`400` 参数/校验错误；`404` 不存在（含展签包号核验失败）；
`409` 规则冲突（库存/配齐/锁定/对账/重复书号/同号异内容等）；`503/502`
平台来源不可用。错误体统一为 `{"error": "..."}`。

## HTTP 用法示例（curl）

```bash
CAT=http://127.0.0.1:9300
PLAT=http://127.0.0.1:9200

# 0) 版式引用平台已有展签包号（先在平台 POST /labels 与 /labels/{id}/packages 得到 P-xxxx）
curl -s $CAT/specs -X POST -H 'Content-Type: application/json' \
  -d '{"spec_id":"S_C","name":"通用封面"}'
curl -s $CAT/layouts -X POST -H 'Content-Type: application/json' \
  -d '{"layout_id":"LAY_A","name":"甲版式","package_id":"P-xxxx",
       "specs":[{"spec_id":"S_C"},{"spec_id":"S_A"}]}'

# 1) 按批号+规格+张数入库
curl -s $CAT/batches -X POST -H 'Content-Type: application/json' \
  -d '{"batch_id":"B_C1","spec_id":"S_C","qty":20}'

# 2) 申报订单（可接受版式列表；当前版式默认第一个）
curl -s $CAT/orders -X POST -H 'Content-Type: application/json' \
  -d '{"order_id":"ORD-001","copies":10,"layout_ids":["LAY_A","LAY_B"]}'
curl -s $CAT/orders/ORD-001 | python3 -m json.tool      # 看 plan.current_layout_id / arrangement

# 3) 争用时后单被拒；首张发料前改排旧单，再受理后单
curl -s -o /dev/null -w '%{http_code}\n' $CAT/orders -X POST -H 'Content-Type: application/json' \
  -d '{"order_id":"ORD-002","copies":10,"layout_ids":["LAY_A"]}'   # 409 + shortfalls
curl -s $CAT/orders/ORD-001/layout -X POST -H 'Content-Type: application/json' \
  -d '{"layout_id":"LAY_B"}'
curl -s $CAT/orders -X POST -H 'Content-Type: application/json' \
  -d '{"order_id":"ORD-002","copies":10,"layout_ids":["LAY_A"]}'   # 201

# 4) 开工发料（按批次；可只发一部分，之后 POST /jobs/{jid}/issue 补发）
JOB=$(curl -s $CAT/orders/ORD-003/jobs -X POST -H 'Content-Type: application/json' \
  -d '{"idem_key":"issue-o3-1",
       "items":[{"spec_id":"S_P2","batch_id":"B_P2_BAD","qty":5}]}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')

# 5) 发现批次瑕疵 → 永久隔离（工单内未用料立即不算良品）
curl -s $CAT/batches/B_P2_BAD/quarantine -X POST -H 'Content-Type: application/json' \
  -d '{"reason":"套印瑕疵"}'

# 6) 隔离后仍按实结单：3 本成书用 3 张、退 1、废 1（5=3+1+1）
curl -s $CAT/jobs/$JOB/close -X POST -H 'Content-Type: application/json' \
  -d '{"idem_key":"close-o3-1",
       "books":[{"serial":"BOOK-O3-01","materials":[{"spec_id":"S_P2","batch_id":"B_P2_BAD"}]},
                {"serial":"BOOK-O3-02","materials":[{"spec_id":"S_P2","batch_id":"B_P2_BAD"}]},
                {"serial":"BOOK-O3-03","materials":[{"spec_id":"S_P2","batch_id":"B_P2_BAD"}]}],
       "returns":[{"spec_id":"S_P2","batch_id":"B_P2_BAD","qty":1}],
       "waste": [{"spec_id":"S_P2","batch_id":"B_P2_BAD","qty":1}]}'
# → 3 本书 status=bad；订单缺本回单。新批入库后重新发料/结 5 本合格书，再交付：
curl -s $CAT/orders/ORD-003/deliver -X POST -H 'Content-Type: application/json' -d '{}'

# 7) 交付后才隔离：按批号召回书号、按书号查用料与状态
curl -s $CAT/batches/B_P3/quarantine -X POST -H 'Content-Type: application/json' -d '{}'
curl -s "$CAT/recalls?batch_id=B_P3"
curl -s $CAT/books/BOOK-O4-02 | python3 -m json.tool

# 8) 幂等重送：同一 idem_key + 同一请求体重复提交只生效一次；改内容 → 409
curl -s $CAT/batches -X POST -H 'Content-Type: application/json' \
  -d '{"idem_key":"K-1","batch_id":"B-X","spec_id":"S_C","qty":3}'
curl -s $CAT/batches -X POST -H 'Content-Type: application/json' \
  -d '{"idem_key":"K-1","batch_id":"B-X","spec_id":"S_C","qty":3}'   # 原响应重放
```

## 并发、幂等与重启语义

- 服务为 `ThreadingHTTPServer`；每个写请求在进程级 `threading.RLock` 内、
  一个 SQLite 事务中完成“幂等检查 → 业务校验/落账 → 幂等记录”，因此任意
  并发办理都等价于某个逐笔顺序（演示用 30 个并发受理 + 25 个并发发料验证
  库存精确结清、无超发）。
- 幂等表 `cat_idem` 以 `idem_key` 为主键并保存 `(method,path,规范化请求体)`
  的哈希与原响应：同编号同内容重放返回首次响应（状态码与体一致），
  同编号异内容返回 `409`；幂等记录与业务数据同一事务提交。
- 全部状态在 `catalog.sqlite`（WAL）；杀掉并重启 `catalog_server.py`
  （同一 `--db`，`--platform-db` 可再传）后订单、工单、书号、交付、召回、
  幂等记录均可继续办理（演示在重启后重放幂等键并结清重启前发出的工单）。

## 图录演示覆盖（`catalog_demo.py` 十二个步骤）

1. 启动档案馆 + 平台 + 图录后端；2. 平台发布展签并生成 4 个真实展签包，
   图录后端经平台库核验包号（坏包号 404）；3. 登记 9 个规格、7 个版式与
   9 个批号入库（后续步骤另增部分发料等规格/批号）；4. **场景 A 两版式争用
   B_A1，仅用 LAY_A 的 ORD-002 受理 409（带缺口），首料前把 ORD-001 改排
   LAY_B 让出甲插页，ORD-002 随后受理，两单同时配齐；5. **场景 B 发料后
   隔离并结单**：ORD-003 发 5 张 → 隔离 B_P2_BAD（工单内料失去良品资格、
   订单转待补）→ 结单如实产出 3 本（用 3、退 1、废 1，对账守恒）且 3 书
   判瑕疵 → 对账不平被 409 回滚（独立测试单）→ 新批 B_P2_GOOD 入库恢复
   能力 → 重制 5 本合格书整单交付；6. **场景 C 交付后按批号召回**：ORD-004
   3 本交付后隔离 B_P3，召回清单按批号定位 3 个书号，书号追溯实际用料、
   recall 状态、交付单与事件链，交付记录保留；7. 幂等：同号同内容一次生效、
   同号异内容 409、10 线程并发同号只入库一次、结单/交付重放不重复；
   8. 并发等价逐笔：30 单各 2 本争 50 张，并发受理恰 25 成 5 拒，25 单
   并发发料后 B_CONC 自由 0/占用 50；9. 发料保住旧单闸门：隔离 B_G1 后
   旧单 GR-E 改配 B_G2，后单 GR-L 抢发 B_G2 触发配齐集收缩被回滚，GR-E
   正常发料、GR-L 提前交付被拒；10. 部分发料公式：6 本需求跨 B_PART1/2
   各 3，先发 3 张后 `held=3、还需库配 3`，补发后归零并跨批结 6 本交付；
   11. 重启 catalog 进程：召回/交付/幂等/库存保持，旧幂等键重放成功，
   重启前未结的 GR-E 工单重启后结单交付；12. 直连 SQLite 复核全部已结
   工单 `发出=用掉+退回+废料` 守恒。
