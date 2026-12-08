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
| `custody_server.py` | **借展原件保管**：一个脚本两种角色——`--role museum` 各馆独立持库（中心初始登记下发、新箱新封签、箱可套装、仅保管馆拆最外层、发出凭单与指定馆整批签收、馆端位置/可办动作查询、op_id 幂等）；`--role center` 中心登记 + 乱序/迟到/重送记录固定点对账（缺前因留存待核对、前因到齐级联推进、逐件去向与封/拆/发/签追溯、同号异内容拒绝） |
| `custody_demo.py` | 借展保管可重跑演示：自动拉起中心+三馆，覆盖三馆离线 HTTP 转交、接收后拆箱分送、下游签收先报中心而前序后补的级联对账、旧凭单/旧记录重送不回移、16 线程争用与 8 路并发、M2/中心/M1 三次重启续办、SQLite 终检 |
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

运行借展原件保管演示（自动拉起 1 个中心 + 3 个馆端、动态端口、三次进程重启，
21 个步骤 140+ 断言，结尾打印 `CUSTODY DEMO PASS`；凭单信封落盘在
`--dir/relay/`，可直接用 curl 重放）：

```bash
python3 custody_demo.py --dir /tmp/custody-demo
```

单独启动借展保管的中心与三馆（各馆独立 SQLite、可断网办理；中心 `--museum`
配置起始馆地址后，登记时会联网把初始保管记录下发该馆）：

```bash
# 中心
python3 custody_server.py --role center --port 9500 --db /data/custody-center.sqlite \
    --museum M1=http://127.0.0.1:9401
# 三家馆端（各自独立持库；--center-url 仅供 POST /sync 服务端上传）
python3 custody_server.py --role museum --museum-id M1 --port 9401 --db /data/m1.sqlite \
    --center-url http://127.0.0.1:9500
python3 custody_server.py --role museum --museum-id M2 --port 9402 --db /data/m2.sqlite \
    --center-url http://127.0.0.1:9500
python3 custody_server.py --role museum --museum-id M3 --port 9403 --db /data/m3.sqlite \
    --center-url http://127.0.0.1:9500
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

---

# 借展原件保管（`custody_server.py` / `custody_demo.py`）

联展借来的原件要装箱在几个馆之间周转：馆员在库房断网时也要能交接，接收馆
签收后可以拆箱，再把其中一部分送往下一馆；中心收到迟交、乱序、重送的记录
后仍要查清逐件去向。本模块在同一套 `common.py` JSON 微框架 + SQLite(WAL)
上实现，**一个脚本两种角色**：馆端各馆独立进程、独立持库；中心单独运行做
登记与跨馆对账。不接物流设备——凭单与记录由可信馆员/服务经 HTTP 人工转交。

## 角色与数据流

```
中心 center.sqlite                馆端 m1/m2/m3.sqlite（各自独立，断网可办）
POST /items 登记原件 ──register 信封──▶ POST /records/ingest（起始馆落为散件）
   │                                      封箱 / 拆箱 / 发出（生成凭单+dispatch 记录）
   │                                        │ GET /waybills/{id} 取凭单信封
   │                                        ▼ 人工 HTTP 转交（curl/脚本/可信服务）
   │                              接收馆 POST /waybills/import → POST /waybills/{id}/sign
   │                                        签收后立即拆箱/再发出（无需中心）
   ◀── POST /records（单条或 {records:[...]}，可乱序/迟到/重送）── 各馆 /ops 或 /sync
```

- **办理记录信封**：`{op_id(办理编号), op_type, museum_id, seq, actor, payload,
  created_at, record_hash}`，`record_hash = sha256(规范化 JSON(除哈希外字段))`。
  `op_type ∈ register / seal / open / dispatch / sign`。
- **凭单 waybill**：发出时生成，`waybill_id` + 唯一 `handover_id`（本次交接
  身份）+ 经办 `actor` + `carrier`（可信馆员人工转交模拟）+ `target`（一件
  未装箱原件或一只最外层封箱）+ `manifest`（实际随行箱件**闭包**：根箱/根件
  及其全部嵌套箱、件，每条带 `seal_no/parent_id/box_id/name`）+
  `manifest_hash` + 内嵌完整 `dispatch_record`。`GET /waybills/{id}` 的返回
  就是可直接 `POST /waybills/import`（或 `curl -d @file`）的信封。

## 馆端业务规则（硬闸门）

1. **登记与初始下发**：原件按唯一 `item_id` 在中心登记，指定一处起始馆；
   中心登记后若配置了 `--museum M1=url` 则同步 POST register 信封到该馆
   `/records/ingest`（失败不回滚登记，可用 `POST /items/{id}/push` 重发）。
   馆端把原件落为 `loose` 散件；各馆库互不可见。
2. **封箱 `POST /seals`**：把本馆当前可处置的**散件**（`item.status=loose`）
   和**已封好的最外层箱**（`box.status=sealed 且无 parent`）装入一个**新箱**
   `box_id`（可省略自动生成），每次必须用**新封签号** `seal_no`（库内唯一）。
   封箱后：散件 → `packed`（指向新箱）；入箱内箱 → `packed`（父箱=新箱），
   内箱封签保留。箱可任意套装；封箱后内件只能随整箱移动，对箱内原件/被套装
   内箱的直接办理动作返回空。
3. **拆箱 `POST /boxes/{bid}/open`**：只有**当前保管馆**（`box.museum_id`
   == 本馆）能拆，且只能拆**最外层**（`parent_box_id IS NULL`、单元态
   `sealed`）。拆开后外层箱置 `opened`（留痕不可再拆）；直接散件释放为
   `loose`；直接内箱释放为新的最外层 `sealed`（父指针清空），更深层关系不变。
4. **发出 `POST /dispatch`**：目标只能是一件 `loose` 原件或一只最外层
   `sealed` 箱，接收馆 `to_museum` 必须不同于本馆。成功后凭单落库（发出馆
   状态 `issued`），闭包内全部单元立即置 `transit` 并记 `waybill_id`——
   **发出馆立即停止处置整批随行物**：再拆、再发、把内件另封一律 409，
   即使凭单送达延迟。系统**没有取消端点**；只能 `GET /waybills/{id}` 重取
   原凭单。
5. **人工转交与签收**：`POST /waybills/import` 校验清单哈希与 dispatch
   记录哈希，且**仅凭单 `to_museum` 等于本馆编号**才入库（其他馆 409；
   同凭单同内容重复导入幂等返回既有状态，异内容 409）。`POST
   /waybills/{wid}/sign` 由指定接收馆整批签收：按凭单 manifest 把全部
   箱/件投影到本馆（根件 `loose`、根箱 `sealed`，嵌套保持 packed），凭单
   置 `signed`。**签收即刻生效**，随后可立刻拆箱或继续转运，无需等待中心。
   一张凭单只能签一次；新办理号重复签收 409。
6. **馆端查询**：`GET /disposable` 给当前可封箱/可发出的散件与最外层箱；
   `GET /items/{id}` 给原件在箱路径（外→内 `[{box_id,seal_no}]`）、当前
   状态与 `actions`（散件 `["seal","dispatch"]`；最外层箱
   `["open","dispatch"]`；箱内/在途/已拆为空）与本馆事件链；
   `GET /boxes/{id}` 给装箱树；`GET /waybills[/{id}]` 与 `GET /ops`。

## 中心对账规则（乱序、迟到、重送的核心）

- `POST /records` 接受单条信封或 `{"records":[...]}` 分批；每条按 `op_id`
  主键去重，校验 `record_hash` 与内容哈希：**同 op_id 同内容重送返回首次
  处理结果**（`replayed:true`），**同 op_id 异内容 409**；批量中一条异内容
  整批拒绝。
- 新记录先落 `cen_records(apply_state=pending)` 并抽取引用单元到
  `cen_op_units`，随后 `reconcile()` 做**固定点重放**：按到达序反复扫描
  pending，用与馆端同构的因果状态机尝试投影（register/seal/open/dispatch/
  sign）。缺前因（如 sign 先到而 dispatch 未到、seal 外层先到而内箱 seal
  未到）返回原因，记录保持 `pending` 并写 `blocked_reason`，**绝不更改
  `cen_item_state` 保管状态**；单条记录对账异常被捕获，不卡住无关箱件。
- 每轮有记录应用就继续下一轮；**前因到齐后的同一次上传内会级联推进整条
  因果链**（演示中最后一条 `SEAL-BXB` 触发 7 条记录按
  封内箱→封外箱→发出 WB1→签收 WB1→拆外箱→发出 WB3→签收 WB3 全部应用），
  馆员无需重送。中心启动时也跑一次 reconcile，重启后可继续对账。
- 投影表 `cen_units/cen_boxes/cen_waybills/cen_item_state` 与馆端同构；
  每条应用的记录向涉及的**全部原件闭包**追加 `cen_item_events`
  （`UNIQUE(item_id,op_id,op_type)` 防重）。`GET /items/{id}` 返回
  `custody`（`phase=held` 时给 `museum_id` 与箱路径；`phase=in_transit`
  时给 `waybill_id/from/to`，即“最后确认的保管馆或在途交接”）、完整
  `events`（封箱/拆箱/发出/签收历史）与 `pending_records`（引用该件的
  待核对记录）；`GET /pending` 列全部待核对与原因；`GET /verify` 做哈希、
  投影一致性等自检。
- **旧记录/旧凭单重送不回移**：同 op_id 永不重复投影；状态机只沿因果链
  前进——对已推进到下游的单元，旧动作（如已拆箱后的旧发出）在重放校验中
  也无法把状态改回。馆端旧凭单重导入/旧签收重放同样只查回首次结果。

## 并发、幂等与重启

- 馆端所有写请求在进程级 `threading.RLock` + 单个 SQLite 事务内完成
  “幂等检查 → 业务校验/投影/落记录 → 幂等行”；幂等表 `cus_idem` 以办理
  编号为键（`body.op_id`，也认 `X-Op-Id` / `idem_key`），保存请求体哈希与
  首次响应。任意并发办理等价于某个完整逐笔顺序。演示用 16 线程同发一件
  散件验证恰 1 成 15 拒、只生成 1 张凭单；8 路互不相交封箱+发出全部成功。
- 中心 `POST /records` 同样在全局锁 + 单事务内去重与对账；记录与投影同
  事务提交。
- 全部状态在各 `*.sqlite`（WAL）。演示中依次重启 M2（签收后）、中心
  （6 条 pending 时）、M1（并发之后）：幂等记录、箱件、凭单、pending 队列
  均保持，旧 op_id 重放返回原响应，重启前未办完的链可继续。

## HTTP 用法（curl 可复跑片段）

```bash
C=http://127.0.0.1:9500; M1=http://127.0.0.1:9401
M2=http://127.0.0.1:9402; M3=http://127.0.0.1:9403

# 0) 中心登记原件并指定起始馆 M1（配置了 --museum M1=... 会自动下发）
curl -s $C/items -X POST -H 'Content-Type: application/json' -d '{
  "item_id":"ART-01","name":"山水图轴","initial_museum_id":"M1",
  "register_op_id":"OP-REG-ART-01"}'

# 1) M1 封箱：散件 + 已封内箱装入新箱，新封签号
curl -s $M1/seals -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"OP-M1-SEAL-OUT","box_id":"BX-OUT","seal_no":"SEAL-OUT-1",
  "contents":[{"kind":"item","id":"ART-04"},{"kind":"box","id":"BX-B"}],
  "actor":{"actor_id":"LIB-WANG","actor_name":"王馆员"}}'

# 2) M1 发出最外层箱 BX-OUT → M2，生成凭单 WB-1（交接身份 HD-1）
curl -s $M1/dispatch -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"OP-M1-DISP-WB1","waybill_id":"WB-1","handover_id":"HD-2026-0001",
  "target":{"kind":"box","id":"BX-OUT"},"to_museum":"M2",
  "actor":{"actor_id":"LIB-WANG"}}' | python3 -m json.tool

# 3) 断网人工转交：把系统凭单原样导出，再 POST 给接收馆（等价可信馆员转交）
curl -s $M1/waybills/WB-1 > WB-1.json
curl -s $M2/waybills/import -X POST -H 'Content-Type: application/json' -d @WB-1.json

# 4) 指定接收馆 M2 整批签收，随后拆最外层箱
curl -s $M2/waybills/WB-1/sign -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"OP-M2-SIGN-WB1","actor":{"actor_id":"LIB-CHEN","actor_name":"陈馆员"}}'
curl -s $M2/boxes/BX-OUT/open -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"OP-M2-OPEN-OUT","actor":{"actor_id":"LIB-CHEN"}}'

# 5) 拆箱分送：散件 ART-04 与内箱 BX-B 分别发 M3（重复步骤 2-4 的转交+签收）
curl -s $M2/disposable | python3 -m json.tool     # 看当前可处置散件/最外层箱
curl -s $M2/items/ART-03 | python3 -m json.tool   # 查原件在哪个箱、能办什么

# 6) 各馆记录分次、乱序上传中心（可先只传下游签收，制造缺前因）
curl -s $M3/ops > m3-ops.json                     # 本馆全部 local 办理信封
curl -s $C/records -X POST -H 'Content-Type: application/json' \
  -d '{"records":[ <OP-M3-SIGN-WB3 信封> ]}'       # → state=pending + blocked_reason
curl -s $C/pending | python3 -m json.tool
curl -s $C/items/ART-03 | python3 -m json.tool     # custody 仍是最后确认状态 + events
# 前因（dispatch/open/sign/seal…）补齐后再次 POST 任意包含最后一条前因的批次，
# reconcile 自动级联；也可让馆端直接推送本馆全部记录：
curl -s $M3/sync -X POST -H 'Content-Type: application/json' \
  -d '{"center_url":"http://127.0.0.1:9500"}'

# 7) 重送与核对
curl -s $M1/waybills/WB-1 > WB-1-again.json
curl -s $M2/waybills/import -X POST -H 'Content-Type: application/json' -d @WB-1-again.json
curl -s $C/records -X POST -H 'Content-Type: application/json' -d @m3-ops.json  # 重送全量
curl -s $C/items/ART-03/trace | python3 -m json.tool
curl -s $C/verify && curl -s $M1/verify && curl -s $M2/verify && curl -s $M3/verify
```

错误约定：`400` 参数/哈希/信封错误；`404` 单元/凭单/记录不存在；`409`
规则冲突（非接收馆签收、已在途/已拆/已签、重复封签号/箱号、同 op_id 异内容、
同编号重复办理等）；`502` 馆端 `/sync` 连不上中心。错误体统一 `{"error": "..."}`。

## 端点一览

馆端（`custody_server.py --role museum --museum-id Mx`）：

| 方法与路径 | 说明 |
|---|---|
| `GET /health` `GET /state` `GET /verify` | 健康、计数、内部不变量自检 |
| `POST /records/ingest` | 接收中心 register 初始保管信封（单条或 `{records:[...]}`，op_id 幂等） |
| `POST /seals` | `{op_id?, box_id?, seal_no?, contents:[{kind,id}], actor?}` 新箱封箱 |
| `POST /boxes/{bid}/open` | 保管馆拆最外层封箱 `{op_id?, actor?}` |
| `POST /dispatch` | 发出一件散件/一只最外层箱 `{op_id?, waybill_id?, handover_id?, target, to_museum, actor?, carrier?}` |
| `POST /waybills/import` | 人工 HTTP 转交系统凭单信封（或 `{ticket|waybill: ...}`） |
| `GET /waybills` / `GET /waybills/{wid}` | 凭单列表 / 可转交的完整凭单信封 |
| `POST /waybills/{wid}/sign` | 指定接收馆整批签收 `{op_id?, actor?}` |
| `GET /disposable` | 本馆当前可处置散件与最外层封箱 |
| `GET /items` | 本馆已知全部原件（含当前 custody 与 actions） |
| `GET /items/{iid}` / `GET /items/{iid}/history` | 原件位置/可办动作/事件链 |
| `GET /boxes` / `GET /boxes/{bid}` | 箱列表 / 装箱树与动作 |
| `GET /ops?type=&all=1` | 本馆办理记录信封（默认仅 local，供上传中心） |
| `POST /sync` | `{center_url?}` 服务端把本馆 local 记录推中心并记上传跟踪 |

中心（`--role center`）：

| 方法与路径 | 说明 |
|---|---|
| `GET /health` `GET /state` `GET /verify` `GET /museums` | 健康/计数/对账自检/已配置馆地址 |
| `POST /items` | 登记原件 `{item_id?, name, initial_museum_id, register_op_id?, note?}`，并尝试下发起始馆 |
| `POST /items/{iid}/push` | 重发初始保管记录到起始馆 |
| `GET /items` / `GET /items/{iid}` / `GET /items/{iid}/trace` | 全部/单件最后确认保管 + 事件链 + 待核对记录 |
| `POST /records` | 上传办理记录（单条信封或 `{records:[...]}`），去重+固定点对账，返回每条状态与本次级联应用列表 |
| `GET /records` / `GET /records/{op_id}` | 记录列表（`?state=pending|applied`）/ 单条 |
| `GET /pending` | 缺前因留存待核对记录（含原因与引用单元） |
| `GET /waybills/{wid}` | 中心所见凭单（dispatch 到达后） |

## `custody_demo.py` 覆盖（21 步，`CUSTODY DEMO PASS`）

1. 拉起中心+三馆（动态端口、独立库）；2. 中心登记 6 件原件并自动下发 M1，
   重复登记/异内容登记幂等与 409；3. M1 三级封箱（BX-A 散件、BX-B 单件、
   BX-OUT 套装 BX-B+ART-04），可处置集与箱路径断言、重复封签/重复装箱/
   未知单元/同号重放/异内容全部闸门；4. WB-0001 发出 BX-OUT→M2，凭单身份
   与闭包清单哈希、发出后拆/发/封全 409、无取消端点；5. 凭单 HTTP 转交
   M2（落盘 relay/*.json）、M3 导入被拒、重复转交幂等、M2 整批签收；
   6. **重启 M2** 后旧签收重放成功并继续；7. M2 拆 BX-OUT 取出 ART-04 与
   BX-B；8. 拆箱分送 WB-0002（ART-04）/WB-0003（BX-B）→M3；9. M3 转交
   并签收两单，三馆离线闭环；10. **中心先收 M3 签收 WB-0003** → pending
   待核对且 ART-03 仍确认在 M1；11. 乱序补 5 条前因；12. **重启中心**
   pending 持久；13. 最后封箱前因到齐 → 7 条因果链一次级联，ART-03 事件链
   顺序精确断言、终态 M3/BX-B；14. 补齐 WB-0002 与 BX-A 链；15. 旧凭单
   WB-0001/WB-0002 重送返回已签、10 条旧记录整批重送全 replayed 且事件链
   长度不变、同号篡改 409、原件不回移；16. 迟到 M3 拆 BX-B 记录推进 +
   M3 `/sync`；17. 16 线程争用同一散件恰 1 成 15 拒、8 路并发封箱+发出全成
   并逐馆签收；18. 并发 26 条链整包上中心全部对账、逐件位置正确；
   19. **重启 M1** 后旧封箱重放 + ART-05/06 新箱 BX-RESTART 发 M3 并对账；
   20. 四服务 `/verify` 全过 + 只读 SQLite 复核（中心 55 条记录全 applied、
   15 件原件、ART-03 九事件/ART-04 七事件/争用件三事件、各馆封签唯一与
   套装关系无悬空、幂等行数）与中心逐件去向总览。
