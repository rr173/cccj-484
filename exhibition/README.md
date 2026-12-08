# 联展展签发布系统（三档案馆 + 联展平台）

纯 Python 标准库 + SQLite 的 HTTP 后端。三家档案馆各自独立启动，发布单调递增的
底稿版本与逐段公开决定；联展平台单独运行，负责组合引文、版本包、跨版本迁移、
授权撤回执行与编辑审定。

## 组件

| 文件 | 说明 |
|---|---|
| `archive_server.py` | 档案馆服务：底稿版本（严格单调递增）、区间对应更正、逐段公开决定（馆内单调 seq） |
| `platform_server.py` | 联展平台：同步、展签、版本包、迁移、撤回执行、编辑审定（SQLite 持久化，可重启） |
| `verify_package.py` | 版本包离线校验器：不访问任何服务器，还原发布时证据 |
| `demo.py` | 可重跑演示（每次重建工作目录、动态端口、含进程重启） |
| `common.py` | 规范化 JSON / SHA-256 / HTTP 微框架 |

运行演示：

```bash
python3 demo.py --dir /tmp/exhibition-demo
```

单独启动（演示会自动做这些）：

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
