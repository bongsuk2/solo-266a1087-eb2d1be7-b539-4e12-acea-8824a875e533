# 录像归档联调 Demo

回放端凭**摄像头编号 + 片号**取回归档原片。Flask 联调页可选区上传录像片段，
两个本地文件模拟**只能从末尾追加**的区；写盘回执由网页**逐笔投递 / 延迟 / 丢弃**，
用来对联登记、乱序、丢回执、重启恢复等行为。

## 架构

```
data/                     # 数据卷（容器内 /data）
├── zone0.dat             # 区0：只追加
├── zone1.dat             # 区1：只追加
├── journal.jsonl         # 写前日志：每笔追加一条 write 事件 + 回执处置事件
└── registry.db           # SQLite 登记簿：(摄像头,片号) -> (区号,偏移,长度,哈希,状态)
```

- 上传 = 算 SHA-256 → 去重/冲突检查 → **追加落盘**（记下真实偏移+长度）→ 写日志 → 生成待处置回执。
- **投递**回执 → 按写入时记录的真实盘位登记（回执乱序不影响盘位）。
- **延迟**回执 → 到秒数后由后台线程自动投递。
- **丢弃**回执 / 重启时在途回执丢失 → 数据已在盘上但无法确认 → 状态**待核实**，不可下载。
- 用原数据卷重启后**原样重传**：按内容哈希找回原盘位并**补登记**，不重复写盘。
- 同一摄像头同号片段：同内容（含并发、重试）**只写一次**；不同内容 → **409 冲突**。
- 两区各自独立加锁：等一区的回执时，另一区照常写入和下载。

## 启动恢复与日志损坏处置

`journal.jsonl` 是只追加的写前日志；末条记录可能在写入中断时只剩半行（JSON 不闭合）。
启动时逐行核对，**任何坏行都不再拖垮进程**，并按损坏形态分两种处置（状态见
`GET /api/state` 的 `journal` 字段，联调页顶部同步显示横幅）：

1. **只有末条记录残缺**（末尾无换行的半行，且仅此一条坏行）→ 自动修复（`journal.state=repaired`）：
   - 抢救残缺前缀里的 `write_id/zone/offset/length` 等字段，并用 `zoneN.dat` 对应盘位的
     实算 SHA-256 校验/补全哈希，**按原日志规则重建一条完整记录**，原地替换残缺尾行；
   - 残缺原文件备份为 `journal.jsonl.torn.bak`；
   - 重建的 write 按原规则对账：没有已投递回执的片段标 **待核实**，可原样重传补登记
     （若截断把摄像头/片号也切掉，会先以 `__journal_repair_*` 占位键登记，
     原样重传时按“同区+同哈希”迁移到真实键，不重复写盘）；
   - 修复后日志恢复可安全续写（`journal.writable=true`）。此后**新登记的录像在下次
     重启后仍可下载**（已由 `tests/test_journal_recovery.py` 覆盖深/浅截断与残缺回执三种变体）。
2. **坏行后面还有完整记录**（或中部坏行、多条坏行、带换行的坏行）→ 只读降级
   （`journal.state=degraded`，`writable=false`）：
   - **`journal.jsonl` 字节原样保留**，启动核对与所有失败请求都不改写日志/区文件；
   - 两个区里**已登记的原片照常下载**（登记簿与区文件不受影响），联调页登记簿的下载按钮可用；
   - **上传与回执处置一律暂停**：`POST /api/upload`、回执 deliver/drop/delay 返回
     `503 {"error":"journal_unsafe", ...}`，网页禁用上传表单与回执按钮并说明原因；
   - 运维人工核对/修复日志后，点网页横幅里的“重新检查日志”（`POST /api/journal/recheck`）
     或重启服务：核对通过即恢复写入。

健康卷启动为 `journal.state=healthy`。`GET /api/journal/health` 只返回日志健康快照。

故障演练（两种损坏情形的自动化自测）：

```bash
python -m pytest tests/test_journal_recovery.py -q   # 5 项：末条深/浅残缺、残缺回执、中部坏行只读、健康回归
```

手工构造：把 `data/journal.jsonl` 最后一行按字节截断一半（情形 1），或把第 3 行替换成
半截 JSON 但保留其后所有完整行（情形 2），再 `docker compose restart`（或重启 `python -m app.main`）。

## 启动

```bash
docker compose up --build
# 打开 http://127.0.0.1:8000
```

本地直跑（无 Docker 时）：

```bash
pip install -r requirements.txt
python -m app.main          # 数据目录默认 ./data，可用 DATA_DIR 覆盖
```

## 网页演示流程

1. **上传**：选 zone0，摄像头 `cam01`、片号 1，选文件 → 提示“已落盘，等待回执”。
2. **乱序回执**：再传片号 2、3（同区），在“待处置回执”里按 3→1→2 顺序点**投递**；
   登记簿中三片的偏移/长度仍按写入先后排列（0, len1, len1+len2）。
3. **丢回执**：传一片到 zone1，点**丢弃** → 登记簿显示**待核实**，下载返回 409。
4. **区间独立**：zone0 回执压着不处置，zone1 照常上传、投递、下载。
5. **重启重传**：`docker compose restart`（数据卷保留）→ 待核实仍在；
   用**同一文件**原样重传该片 → 提示“找回原盘位并补登记”，区文件不变长，随后可下载。
6. **幂等与冲突**：同号同内容再传 → “已登记，幂等返回”；换个内容传同号 → 409 冲突。
7. **取回**：用“按号取回”或登记簿里的下载按钮，凭摄像头编号+片号下载原片。

命令行对照演示：`./scripts/demo.sh`（需服务已启动，中途会提示重启服务）。

## 自测

```bash
python -m pytest          # 14 项：原 9 项（乱序回执/丢回执/重启重传/并发去重/冲突/区间独立/延迟投递）
                          # + 5 项日志恢复（末条深截断重建/浅截断保身份/残缺回执/中部坏行只读/健康回归）
```

## API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 联调页（含日志健康横幅与只读闸门） |
| GET | `/api/state` | 区状态 + 待处置回执 + 登记簿 + `journal` 日志健康 |
| GET | `/api/journal/health` | 日志核对状态：`healthy` / `repaired` / `degraded` |
| POST | `/api/journal/recheck` | 人工修复日志后重新核对；末条残缺会自动重建，中部坏行不改写 |
| POST | `/api/upload` | multipart：`camera_id, segment_no, zone, file`；日志只读降级时 503 |
| POST | `/api/receipts/<write_id>/deliver` | 投递回执 → 登记；日志只读降级时 503 |
| POST | `/api/receipts/<write_id>/delay` | JSON `{"seconds": N}`，延迟后自动投递；日志只读降级时 503 |
| POST | `/api/receipts/<write_id>/drop` | 丢弃回执 → 待核实；日志只读降级时 503 |
| GET | `/download?camera_id=&segment_no=` | 取回原片；404 未登记 / 409 待核实或回执在途 |

日志健康字段 `journal` 示例：`{"state":"degraded","writable":false,"message":"…","bad_lines":[…],"repair":null}`；
末条自动修复后为 `{"state":"repaired","writable":true,"repair":{"kind":"tail_record_restored","backup":"journal.jsonl.torn.bak",…}}`。

上传响应：`202 written`（已落盘等回执）/ `202 inflight`（并发同内容合并）/
`200 exists`（幂等）/ `200 recovered`（找回原盘位补登记）/ `409 conflict`（同号不同内容）。
