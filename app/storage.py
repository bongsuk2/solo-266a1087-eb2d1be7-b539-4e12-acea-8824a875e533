"""归档存储引擎。

- 两个只能从末尾追加的区（zone0.dat / zone1.dat），模拟落盘。
- 写前日志 journal.jsonl：每笔追加都先落一条 write 事件，回执处置再落 receipt 事件。
- SQLite 登记簿 registry.db：(摄像头编号, 片号) -> (区号, 偏移, 长度, 内容哈希, 状态)。
- 回执（写盘回执）由联调页逐笔处置：投递 / 延迟 / 丢弃。
  回执乱序不影响登记——登记用的是写入时记录的真实盘位（偏移+长度）。
- 已落盘但回执丢失（被丢弃，或重启时仍在途中）-> 状态“待核实”。
  用原数据卷重启后，原样重传可按内容哈希找回原盘位并补登记。

启动恢复对 journal.jsonl 的损坏分两种情形处置：
- 仅末条记录残缺（写入中断留下半行）：按原日志规则用残缺前缀 + 区文件实盘校验
  重建完整记录，原地替换残缺尾行（先备份 .torn.bak），随后按原规则对账；
  已落盘但回执未投递的片段标“待核实”，日志随即重新开放续写。
- 坏行之后仍有完整记录（或存在多条坏行）：保留日志原样，进入只读降级模式——
  已登记原片照常下载；上传与回执处置被闸门拒绝（JournalUnsafeError / HTTP 503），
  网页明示原因；人工修好日志后可“重新检查”或重启恢复写入。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

STATUS_REGISTERED = "registered"          # 已登记
STATUS_PENDING_VERIFY = "pending_verify"  # 待核实（已落盘但回执丢失）

RECEIPT_DELIVERED = "delivered"
RECEIPT_DROPPED = "dropped"

# 日志健康状态
JOURNAL_HEALTHY = "healthy"    # 全部记录完整可解析
JOURNAL_TAIL_TORN = "tail_torn"  # 仅末条残缺，待自动修复
JOURNAL_REPAIRED = "repaired"   # 末条残缺已自动重建，可续写
JOURNAL_DEGRADED = "degraded"   # 中部/多处坏行：日志原样保留，只读


class ConflictError(Exception):
    """同一摄像头同号片段内容不同。"""

    def __init__(self, existing: "Segment"):
        super().__init__("segment conflict: same camera/segment_no, different content")
        self.existing = existing


class JournalUnsafeError(RuntimeError):
    """日志处于不可安全续写状态（中部损坏且按约定保留原样），写入/回执处置被拒绝。"""

    def __init__(self, health: dict):
        self.health = health
        super().__init__(health.get("message") or "journal is not safely writable")


@dataclass
class Segment:
    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    status: str
    write_id: str
    updated_at: float

    def as_dict(self) -> dict:
        return {
            "camera_id": self.camera_id,
            "segment_no": self.segment_no,
            "zone": self.zone,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
            "status": self.status,
            "write_id": self.write_id,
            "updated_at": self.updated_at,
        }


@dataclass
class Receipt:
    """一笔待处置的写盘回执。"""

    write_id: str
    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    created_at: float
    deliver_after: Optional[float] = None  # None = 等待人工处置

    def as_dict(self, now: Optional[float] = None) -> dict:
        now = time.time() if now is None else now
        return {
            "write_id": self.write_id,
            "camera_id": self.camera_id,
            "segment_no": self.segment_no,
            "zone": self.zone,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
            "age_sec": round(now - self.created_at, 1),
            "deliver_in_sec": (
                round(self.deliver_after - now, 1) if self.deliver_after is not None else None
            ),
        }


@dataclass
class IngestResult:
    kind: str  # written | inflight | exists | recovered
    segment: Optional[Segment] = None
    receipt: Optional[Receipt] = None
    write_id: Optional[str] = None


@dataclass
class BadJournalLine:
    """一条无法解析的日志记录。"""

    ordinal: int        # 从 1 开始的记录序号（按非空行计）
    offset: int         # 在 journal.jsonl 中的字节偏移（行首）
    length: int         # 行内容字节数（不含换行符）
    terminated: bool     # 行后是否有换行（False => 文件末尾的半行）
    error: str
    preview: str

    def as_dict(self) -> dict:
        return {
            "ordinal": self.ordinal,
            "offset": self.offset,
            "length": self.length,
            "terminated": self.terminated,
            "error": self.error,
            "preview": self.preview,
        }


@dataclass
class JournalReport:
    """journal.jsonl 的核对结果。"""

    path: str
    exists: bool = True
    state: str = JOURNAL_HEALTHY
    message: str = ""
    record_count: int = 0
    events: list[dict] = field(default_factory=list)
    bad_lines: list[BadJournalLine] = field(default_factory=list)
    repair: Optional[dict] = None

    @property
    def writable(self) -> bool:
        """日志是否可以安全追加：健康或末条已自动修复。"""
        return self.state in (JOURNAL_HEALTHY, JOURNAL_REPAIRED)

    def as_dict(self) -> dict:
        return {
            "state": self.state,
            "writable": self.writable,
            "message": self.message,
            "record_count": self.record_count,
            "bad_lines": [b.as_dict() for b in self.bad_lines],
            "repair": self.repair,
            "path": self.path,
        }


# 从残缺 JSON 前缀里捞字段：同时识别“已闭合字符串”和“截断到一半的字符串/数字”。
_FIELD_RE = re.compile(
    r'"(?P<key>[A-Za-z_][A-Za-z0-9_]*)"\s*:\s*'
    r'(?:"(?P<sval>(?:\\.|[^"\\])*)"?'   # 字符串值（收尾引号可有可无；sval 为引号内原文）
    r'|(?P<nval>-?\d+(?:\.\d+)?))'       # 数字值
)


def _lenient_unescape(inner: str) -> str:
    """尽力解码残缺字符串里的 JSON 转义；末尾落在转义中间时去掉残缺反斜杠。"""
    try:
        return json.loads('"' + inner + '"')
    except (json.JSONDecodeError, ValueError):
        return inner.replace('\\"', '"').replace("\\\\", "\\")


def salvage_json_prefix(text: str) -> dict[str, dict[str, Any]]:
    """从半截 JSON 行中抢救已知字段。

    返回 {字段名: {"value": ..., "complete": bool}}；complete=False 表示该值
    本身也被截断（例如半个 sha256 / 半个摄像头名），只能当线索不能当权威值。
    """
    out: dict[str, dict[str, Any]] = {}
    for m in _FIELD_RE.finditer(text):
        key = m.group("key")
        nval = m.group("nval")
        if nval is not None:
            out[key] = {
                "value": float(nval) if "." in nval else int(nval),
                "complete": True,
            }
            continue
        inner = m.group("sval")
        if inner is None:
            continue
        # 取冒号右侧原文判断收尾引号是否存在（截断行末尾的字符串没有闭合引号）
        rhs = m.group(0).split(":", 1)[1].lstrip()
        closed = rhs.endswith('"') and len(rhs) >= 2
        value = json.loads('"' + inner + '"') if closed else _lenient_unescape(inner)
        out[key] = {"value": value, "complete": closed}
    return out


def inspect_journal(path: str) -> JournalReport:
    """逐行核对 journal.jsonl，绝不因坏行抛异常。

    分类：
    - 无坏行 -> healthy；
    - 恰好一条坏行且它是文件末尾无换行的半行 -> tail_torn（可自动修复）；
    - 其余（中部坏行、坏行后还有完整记录、多条坏行、带换行的坏行）-> degraded。
    """
    report = JournalReport(path=path)
    if not os.path.exists(path):
        report.exists = False
        report.message = "日志文件尚不存在，首次写入时创建。"
        return report

    with open(path, "rb") as fh:
        raw = fh.read()
    if not raw:
        report.message = "日志为空，尚无记录。"
        return report

    pos = 0
    ordinal = 0
    total = len(raw)
    while pos < total:
        nl = raw.find(b"\n", pos)
        if nl == -1:
            chunk, start, terminated = raw[pos:], pos, False
            pos = total
        else:
            chunk, start, terminated = raw[pos:nl], pos, True
            pos = nl + 1
        if not chunk:
            continue  # 空行（含文件末尾换行产生的空段）
        ordinal += 1
        try:
            text = chunk.decode("utf-8")
        except UnicodeDecodeError as exc:
            report.bad_lines.append(BadJournalLine(
                ordinal, start, len(chunk), terminated,
                f"UTF-8 解码失败：{exc}",
                chunk[:160].decode("utf-8", errors="replace"),
            ))
            continue
        try:
            event = json.loads(text)
        except json.JSONDecodeError as exc:
            report.bad_lines.append(BadJournalLine(
                ordinal, start, len(chunk), terminated,
                f"JSON 解析失败：{exc.msg}（字符位置 {exc.pos}）",
                text[:200],
            ))
            continue
        if not isinstance(event, dict) or "type" not in event:
            report.bad_lines.append(BadJournalLine(
                ordinal, start, len(chunk), terminated,
                "记录不是带 type 的 JSON 对象", text[:200],
            ))
            continue
        report.events.append(event)
        report.record_count += 1

    if not report.bad_lines:
        report.state = JOURNAL_HEALTHY
        report.message = f"日志完整：{report.record_count} 条记录全部可解析，可安全续写。"
        return report

    last_bad = report.bad_lines[-1]
    only_tail_torn = (
        len(report.bad_lines) == 1
        and last_bad.ordinal == ordinal
        and not last_bad.terminated
    )
    if only_tail_torn:
        report.state = JOURNAL_TAIL_TORN
        report.message = (
            f"末条记录（第 {last_bad.ordinal} 条）只写入了一半：{last_bad.error}。"
            "可按原日志规则重建该完整记录并继续恢复。"
        )
    else:
        where = "、".join(f"第{b.ordinal}条" for b in report.bad_lines)
        report.state = JOURNAL_DEGRADED
        report.message = (
            f"日志在 {where} 存在损坏记录，且损坏位置之后仍有完整记录（或存在多处坏行）。"
            "按恢复规程保留 journal.jsonl 原样：系统仅开放已登记录像下载，"
            "上传与回执处置暂停，待日志可安全续写（人工核对修复后重新检查或重启）。"
        )
    return report


class ArchiveStorage:
    def __init__(self, data_dir: str, zone_count: int = 2):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.zone_paths = [os.path.join(data_dir, f"zone{i}.dat") for i in range(zone_count)]
        for path in self.zone_paths:
            open(path, "ab").close()
        self.journal_path = os.path.join(data_dir, "journal.jsonl")
        self._lock = threading.RLock()          # 登记簿 / 日志 / 回执表
        self._zone_locks = [threading.Lock() for _ in range(zone_count)]  # 每个区独立追加锁
        self._db = sqlite3.connect(
            os.path.join(data_dir, "registry.db"), check_same_thread=False
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS segments (
                camera_id  TEXT NOT NULL,
                segment_no INTEGER NOT NULL,
                zone       INTEGER NOT NULL,
                offset     INTEGER NOT NULL,
                length     INTEGER NOT NULL,
                sha256     TEXT NOT NULL,
                status     TEXT NOT NULL,
                write_id   TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (camera_id, segment_no)
            )
            """
        )
        self._db.commit()
        self._receipts: dict[str, Receipt] = {}            # 待处置回执（内存态）
        # (摄像头,片号) -> (write_id, 内容哈希)：追加落盘前先占位，保证同键并发只写一次
        self._inflight: dict[tuple[str, int], tuple[str, str]] = {}
        self._closed = False
        # 日志核对快照；_recover() 会完成“核对 -> 末条修复 -> 对账”并刷新它
        self.journal_report: JournalReport = JournalReport(self.journal_path)
        self.journal_status: dict = self.journal_report.as_dict()
        self._recover()

    # ------------------------------------------------------------------ 恢复
    def journal_health(self) -> dict:
        """供 API/网页使用的日志健康快照。"""
        with self._lock:
            return dict(self.journal_status)

    def _ensure_journal_writable(self) -> None:
        if not self.journal_status.get("writable", True):
            raise JournalUnsafeError(self.journal_status)

    def recheck_journal(self) -> dict:
        """重新核对日志（网页“重新检查”按钮）。

        人工在卷上修好中部坏行后调用：若日志已可完整解析，恢复写入；
        若仍是末条残缺，则按末条规则自动重建。不会修改中部损坏的日志。
        """
        with self._lock:
            report = inspect_journal(self.journal_path)
            if report.state == JOURNAL_TAIL_TORN:
                report = self._repair_tail_record(report)
                self._reconcile_events(report.events)
            elif report.state == JOURNAL_HEALTHY and self.journal_report.state == JOURNAL_DEGRADED:
                # 操作员已把坏行修好/移除：用完整事件补一轮对账，再开放写入
                self._reconcile_events(report.events)
                report.message = "日志重新核对通过：全部记录可解析，上传与回执处置已恢复。"
            self.journal_report = report
            self.journal_status = report.as_dict()
            return dict(self.journal_status)

    def _recover(self) -> None:
        """用原数据卷启动：核对日志 -> 必要时修复末条 -> 按原规则对账登记。

        任何情况下都不让坏日志拖垮启动：已提交的登记簿与区文件始终可用于下载。
        """
        report = inspect_journal(self.journal_path)
        if report.state == JOURNAL_TAIL_TORN:
            report = self._repair_tail_record(report)
        self.journal_report = report
        self.journal_status = report.as_dict()
        self._reconcile_events(report.events)

    def _reconcile_events(self, events: list[dict]) -> None:
        """按原恢复规则把日志事件对账进登记簿。"""
        writes: dict[str, dict] = {}
        receipts: dict[str, str] = {}
        for ev in events:
            if ev.get("type") == "write":
                writes[ev["write_id"]] = ev
            elif ev.get("type") == "receipt":
                receipts[ev["write_id"]] = ev.get("result")
        for write_id, w in writes.items():
            if self._get(w["camera_id"], w["segment_no"]) is not None:
                continue
            # 同一 write_id 已登记到别的规范键（如深损占位孤儿经原样重传迁移）时，
            # 不再按日志里的占位键重复建行。
            if self._db.execute(
                "SELECT 1 FROM segments WHERE write_id = ? LIMIT 1", (write_id,)
            ).fetchone() is not None:
                continue
            # 重启后在途回执一律视为丢失；已投递但登记缺失的补登记。
            status = (
                STATUS_REGISTERED
                if receipts.get(write_id) == RECEIPT_DELIVERED
                else STATUS_PENDING_VERIFY
            )
            self._upsert(
                w["camera_id"], w["segment_no"], w["zone"], w["offset"],
                w["length"], w["sha256"], status, write_id,
            )

    # ------------------------------------------------- 末条残缺自动修复
    def _repair_tail_record(self, report: JournalReport) -> JournalReport:
        """仅末条半行时：抢救前缀字段 + 实盘校验，重建一条完整记录并原地替换。

        替换前把原日志备份为 journal.jsonl.torn.bak。重建后的事件与正常 write/
        receipt 事件同构，随后走同一套对账规则。
        """
        bad = report.bad_lines[0]
        with open(self.journal_path, "rb") as fh:
            raw = fh.read()
        chunk = raw[bad.offset:bad.offset + bad.length]
        text = chunk.decode("utf-8", errors="replace")
        fields = salvage_json_prefix(text)
        event_type = fields.get("type", {}).get("value")

        backup_path = self.journal_path + ".torn.bak"
        try:
            with open(backup_path, "wb") as fh:
                fh.write(raw)
            backup_name = os.path.basename(backup_path)
        except OSError:
            backup_name = None

        repair_info: dict[str, Any] = {
            "kind": "tail_record_restored",
            "ordinal": bad.ordinal,
            "torn_bytes": bad.length,
            "event_type": event_type,
            "backup": backup_name,
        }

        restored: Optional[dict] = None
        if event_type == "write":
            restored = self._build_restored_write(fields, repair_info)
        elif event_type == "receipt":
            restored = self._build_restored_receipt(fields, report, repair_info)

        if restored is None:
            # 极端情况：关键字段无法重建。只截去残缺尾行，保留此前所有完整记录，
            # 绝不猜测盘位；启动仍成功、已登记片段仍可下载。
            with open(self.journal_path, "r+b") as fh:
                fh.seek(bad.offset)
                fh.truncate()
                fh.flush()
                os.fsync(fh.fileno())
            repair_info["restored"] = False
            repair_info["action"] = "torn_tail_discarded"
            message = (
                f"末条记录（第 {bad.ordinal} 条）残缺且关键字段无法重建，"
                "已截去该半行并保留此前全部完整记录；已登记录像下载不受影响。"
            )
        else:
            line = json.dumps(restored, ensure_ascii=False) + "\n"
            payload = line.encode("utf-8")
            with open(self.journal_path, "r+b") as fh:
                fh.seek(bad.offset)
                fh.truncate()
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            repair_info["restored"] = True
            repair_info["write_id"] = restored.get("write_id")
            backup_note = f"，残缺原文件已备份为 {backup_name}" if backup_name else ""
            if event_type == "write":
                message = (
                    f"检测到 journal.jsonl 末条记录（第 {bad.ordinal} 条）只写入了一半"
                    f"（残缺 {bad.length} 字节{backup_note}）：已按原日志规则结合区文件实盘"
                    "校验重建为完整 write 记录；该笔已落盘但回执未投递的片段已标为“待核实”，"
                    "可用原片原样重传补登记，日志续写已恢复。"
                )
            else:
                message = (
                    f"检测到 journal.jsonl 末条回执记录（第 {bad.ordinal} 条）只写入了一半"
                    f"（残缺 {bad.length} 字节{backup_note}）：已按登记簿与前文重建完整回执记录，"
                    "登记状态以 SQLite 登记簿为准，日志续写已恢复。"
                )

        fresh = inspect_journal(self.journal_path)
        fresh.state = JOURNAL_REPAIRED
        fresh.repair = repair_info
        fresh.message = message
        return fresh

    def _build_restored_write(self, fields: dict[str, dict], repair_info: dict) -> Optional[dict]:
        """用残缺前缀 + 区文件实盘内容重建 write 事件。"""
        def value(key: str) -> Any:
            item = fields.get(key)
            return item["value"] if item else None

        def complete(key: str) -> bool:
            return bool(fields.get(key, {}).get("complete"))

        write_id = value("write_id")
        zone = value("zone")
        offset = value("offset")
        length = value("length")
        sha_salvaged = value("sha256")
        camera_id = value("camera_id") if complete("camera_id") else None
        segment_no = value("segment_no") if complete("segment_no") else None

        sha: Optional[str] = None
        extent_verified = False
        if (
            isinstance(zone, int) and isinstance(offset, int) and isinstance(length, int)
            and zone >= 0 and zone < len(self.zone_paths) and offset >= 0 and length >= 0
        ):
            try:
                with open(self.zone_paths[zone], "rb") as fh:
                    fh.seek(offset)
                    blob = fh.read(length)
                if len(blob) == length:
                    extent_verified = True
                    sha = hashlib.sha256(blob).hexdigest()
                    if isinstance(sha_salvaged, str) and len(sha_salvaged) == 64 and sha_salvaged != sha:
                        repair_info["hash_note"] = "残缺记录哈希与盘上数据不一致，已以盘上实算哈希为准"
                    elif (isinstance(sha_salvaged, str) and sha_salvaged
                          and not sha.startswith(sha_salvaged)):
                        repair_info["hash_note"] = "残缺哈希前缀与盘上数据不匹配，已以盘上实算哈希为准"
            except OSError:
                pass
        repair_info["extent_verified"] = extent_verified

        identity_source = "torn_record"
        if camera_id is None or segment_no is None:
            row = self._find_segment_by_extent(zone if isinstance(zone, int) else None,
                                               offset if isinstance(offset, int) else None,
                                               length if isinstance(length, int) else None, sha)
            if row is not None:
                camera_id, segment_no = row.camera_id, row.segment_no
                identity_source = "registry_extent"
        if camera_id is None:
            # 截断点把摄像头/片号整段切掉时的兜底占位键；
            # ingest 支持同内容原样重传时把该孤儿行迁移到真实键补登记。
            camera_id = f"__journal_repair_{(write_id or uuid.uuid4().hex)[:8]}"
            segment_no = 0
            identity_source = "synthetic_placeholder"
            repair_info["identity_note"] = (
                "残缺行未保留摄像头编号/片号，暂以修复占位键登记为待核实；"
                "用原片原样重传即可按内容哈希找回真实键并补登记"
            )
        if segment_no is None:
            segment_no = 0
        repair_info["identity_source"] = identity_source

        if write_id is None or not isinstance(write_id, str):
            write_id = uuid.uuid4().hex
        return {
            "type": "write",
            "write_id": write_id,
            "zone": zone if isinstance(zone, int) else 0,
            "offset": offset if isinstance(offset, int) else -1,
            "length": length if isinstance(length, int) else -1,
            "sha256": sha or (sha_salvaged if isinstance(sha_salvaged, str)
                              and len(sha_salvaged) == 64 else ""),
            "camera_id": camera_id,
            "segment_no": segment_no,
            "ts": time.time(),
        }

    def _build_restored_receipt(self, fields: dict[str, dict], report: JournalReport,
                                repair_info: dict) -> Optional[dict]:
        """重建残缺的 receipt 事件：write_id 前缀关联前文 write，结果以登记簿为准。"""
        def value(key: str) -> Any:
            item = fields.get(key)
            return item["value"] if item else None

        write_id_hint = value("write_id")
        result = value("result") if fields.get("result", {}).get("complete") else None

        write_events = [e for e in report.events if e.get("type") == "write"]
        linked: Optional[dict] = None
        if isinstance(write_id_hint, str) and write_id_hint:
            exact = [e for e in write_events if e.get("write_id") == write_id_hint]
            prefix = ([e for e in write_events
                       if str(e.get("write_id", "")).startswith(write_id_hint)]
                      if len(write_id_hint) >= 8 else [])
            candidates = exact or prefix
            if candidates:
                linked = candidates[0]
        if linked is None and write_events:
            linked = write_events[-1]  # 末条回执通常对应最后一笔 write

        write_id = linked["write_id"] if linked is not None else (
            write_id_hint if isinstance(write_id_hint, str) and write_id_hint else uuid.uuid4().hex
        )
        if result not in (RECEIPT_DELIVERED, RECEIPT_DROPPED):
            row = None
            if linked is not None:
                row = self._get(linked["camera_id"], linked["segment_no"])
            result = RECEIPT_DELIVERED if (row is not None and row.status == STATUS_REGISTERED) \
                else RECEIPT_DROPPED
            repair_info["result_inferred_from_registry"] = True
        return {"type": "receipt", "write_id": write_id, "result": result, "ts": time.time()}

    def _find_segment_by_extent(self, zone: Optional[int], offset: Optional[int],
                                length: Optional[int], sha: Optional[str]) -> Optional[Segment]:
        if zone is not None and offset is not None and length is not None:
            row = self._db.execute(
                "SELECT * FROM segments WHERE zone = ? AND offset = ? AND length = ?",
                (zone, offset, length),
            ).fetchone()
            if row is not None:
                return self._row_to_segment(row)
        if sha:
            row = self._db.execute(
                "SELECT * FROM segments WHERE sha256 = ? ORDER BY updated_at DESC LIMIT 1",
                (sha,),
            ).fetchone()
            if row is not None:
                return self._row_to_segment(row)
        return None

    def _find_repair_orphan(self, digest: str, zone: int,
                            key: tuple[str, int]) -> Optional[Segment]:
        """深度尾损时以占位键登记的待核实孤儿；同区同内容原样重传时用于迁移补登记。"""
        if self._get(*key) is not None:
            return None
        row = self._db.execute(
            """
            SELECT * FROM segments
            WHERE sha256 = ? AND zone = ? AND status = ?
              AND camera_id LIKE '__journal_repair_%'
            ORDER BY updated_at DESC LIMIT 1
            """,
            (digest, zone, STATUS_PENDING_VERIFY),
        ).fetchone()
        return self._row_to_segment(row) if row is not None else None

    # ------------------------------------------------------------------ 写入
    def ingest(self, camera_id: str, segment_no: int, zone: int, data: bytes) -> IngestResult:
        """上传一段录像。同号同内容只写一次；同号不同内容报冲突。"""
        if not 0 <= zone < len(self.zone_paths):
            raise ValueError(f"zone must be 0..{len(self.zone_paths) - 1}")
        # 日志处于中部损坏的只读降级态时，任何会写日志/写盘的动作都拒绝，
        # 直到日志被修复并重新核对为可安全续写。
        self._ensure_journal_writable()
        digest = hashlib.sha256(data).hexdigest()
        key = (camera_id, segment_no)

        with self._lock:
            row = self._get(camera_id, segment_no)
            if row is not None:
                if row.sha256 != digest:
                    raise ConflictError(row)
                if row.status == STATUS_REGISTERED:
                    return IngestResult("exists", segment=row)  # 幂等：重试直接返回原登记
                # 待核实 + 内容一致 -> 找回原盘位并补登记
                self._receipts.pop(row.write_id, None)
                self._inflight.pop(key, None)
                seg = self._upsert(
                    camera_id, segment_no, row.zone, row.offset, row.length,
                    row.sha256, STATUS_REGISTERED, row.write_id,
                )
                self._journal({"type": "receipt", "write_id": row.write_id,
                               "result": RECEIPT_DELIVERED, "via": "reupload"})
                return IngestResult("recovered", segment=seg)

            inflight = self._inflight.get(key)
            if inflight is not None:
                write_id, inflight_sha = inflight
                if inflight_sha != digest:
                    raise ConflictError(self._inflight_as_segment(key, inflight))
                # 并发同内容：挂在同一笔写入上；回执对象可能尚未生成（追加进行中）
                return IngestResult("inflight", receipt=self._receipts.get(write_id),
                                    write_id=write_id)

            # 末条深损修复可能只留下占位键的待核实孤儿：同区同内容原样重传时，
            # 按内容哈希找回原盘位，迁移到真实 (摄像头,片号) 键并补登记，不重复写盘。
            orphan = self._find_repair_orphan(digest, zone, key)
            if orphan is not None:
                self._receipts.pop(orphan.write_id, None)
                self._inflight.pop(key, None)
                seg = self._upsert(
                    camera_id, segment_no, orphan.zone, orphan.offset, orphan.length,
                    orphan.sha256, STATUS_REGISTERED, orphan.write_id,
                )
                self._db.execute(
                    "DELETE FROM segments WHERE camera_id = ? AND segment_no = ?",
                    (orphan.camera_id, orphan.segment_no),
                )
                self._db.commit()
                self._journal({"type": "receipt", "write_id": orphan.write_id,
                               "result": RECEIPT_DELIVERED, "via": "reupload-orphan"})
                return IngestResult("recovered", segment=seg)

            # 占位后再写盘：同键并发只会有一笔真正追加
            write_id = uuid.uuid4().hex
            self._inflight[key] = (write_id, digest)

        try:
            offset, length = self._append_zone(zone, data)
        except Exception:
            with self._lock:
                self._inflight.pop(key, None)
            raise

        with self._lock:
            self._journal({
                "type": "write", "write_id": write_id, "zone": zone, "offset": offset,
                "length": length, "sha256": digest,
                "camera_id": camera_id, "segment_no": segment_no,
            })
            receipt = Receipt(
                write_id=write_id, camera_id=camera_id, segment_no=segment_no,
                zone=zone, offset=offset, length=length, sha256=digest,
                created_at=time.time(),
            )
            self._receipts[write_id] = receipt
        return IngestResult("written", receipt=receipt, write_id=write_id)

    # ------------------------------------------------------------------ 回执
    def deliver_receipt(self, write_id: str) -> Optional[Segment]:
        """回执送达：按写入时记录的真实盘位登记（与回执顺序无关）。"""
        with self._lock:
            rec = self._receipts.pop(write_id, None)
            if rec is None:
                return None
            self._inflight.pop((rec.camera_id, rec.segment_no), None)
            seg = self._upsert(
                rec.camera_id, rec.segment_no, rec.zone, rec.offset, rec.length,
                rec.sha256, STATUS_REGISTERED, rec.write_id,
            )
            self._journal({"type": "receipt", "write_id": write_id, "result": RECEIPT_DELIVERED})
            return seg

    def drop_receipt(self, write_id: str) -> Optional[Segment]:
        """回执丢弃：数据已在盘上但无法确认 -> 待核实。"""
        with self._lock:
            rec = self._receipts.pop(write_id, None)
            if rec is None:
                return None
            self._inflight.pop((rec.camera_id, rec.segment_no), None)
            seg = self._upsert(
                rec.camera_id, rec.segment_no, rec.zone, rec.offset, rec.length,
                rec.sha256, STATUS_PENDING_VERIFY, rec.write_id,
            )
            self._journal({"type": "receipt", "write_id": write_id, "result": RECEIPT_DROPPED})
            return seg

    def delay_receipt(self, write_id: str, seconds: float) -> Optional[Receipt]:
        """回执延迟：seconds 秒后自动投递。"""
        with self._lock:
            rec = self._receipts.get(write_id)
            if rec is not None:
                rec.deliver_after = time.time() + max(0.0, seconds)
            return rec

    def sweep_due_receipts(self) -> int:
        """投递所有到期的延迟回执（由后台线程周期调用）。"""
        now = time.time()
        with self._lock:
            due = [wid for wid, r in self._receipts.items()
                   if r.deliver_after is not None and r.deliver_after <= now]
        count = 0
        for wid in due:
            if self.deliver_receipt(wid) is not None:
                count += 1
        return count

    # ------------------------------------------------------------------ 读取
    def read_segment(self, camera_id: str, segment_no: int):
        """按摄像头编号+片号取回原片。返回 (segment, data, error)。"""
        row = self._get(camera_id, segment_no)
        if row is None:
            with self._lock:
                pending = (camera_id, segment_no) in self._inflight
            return None, None, "receipt_pending" if pending else "not_found"
        if row.status != STATUS_REGISTERED:
            return row, None, "pending_verify"
        with open(self.zone_paths[row.zone], "rb") as fh:
            fh.seek(row.offset)
            data = fh.read(row.length)
        if hashlib.sha256(data).hexdigest() != row.sha256:
            return row, None, "corrupt"
        return row, data, None

    # ------------------------------------------------------------------ 查询
    def list_segments(self) -> list[Segment]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM segments ORDER BY camera_id, segment_no"
            ).fetchall()
            return [self._row_to_segment(r) for r in rows]

    def list_receipts(self) -> list[Receipt]:
        with self._lock:
            return sorted(self._receipts.values(), key=lambda r: r.created_at)

    def zone_stats(self) -> list[dict]:
        return [
            {"zone": i, "size": os.path.getsize(p), "path": p}
            for i, p in enumerate(self.zone_paths)
        ]

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._db.close()

    # ------------------------------------------------------------------ 内部
    def _append_zone(self, zone: int, data: bytes) -> tuple[int, int]:
        """只从末尾追加；返回 (偏移, 长度)。"""
        with self._zone_locks[zone]:
            with open(self.zone_paths[zone], "ab") as fh:
                fh.seek(0, os.SEEK_END)
                offset = fh.tell()
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
        return offset, len(data)

    def _journal(self, event: dict) -> None:
        event = dict(event)
        event["ts"] = time.time()
        # 兼容末行缺少换行的卷：先确认最后一个字节是换行，避免两条记录粘在同一行
        needs_separator = False
        if os.path.exists(self.journal_path) and os.path.getsize(self.journal_path) > 0:
            with open(self.journal_path, "rb") as rb:
                rb.seek(-1, os.SEEK_END)
                needs_separator = rb.read(1) != b"\n"
        with open(self.journal_path, "a", encoding="utf-8") as fh:
            if needs_separator:
                fh.write("\n")
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def _get(self, camera_id: str, segment_no: int) -> Optional[Segment]:
        row = self._db.execute(
            "SELECT * FROM segments WHERE camera_id = ? AND segment_no = ?",
            (camera_id, segment_no),
        ).fetchone()
        return self._row_to_segment(row) if row else None

    def _upsert(self, camera_id, segment_no, zone, offset, length, sha256, status, write_id):
        now = time.time()
        self._db.execute(
            """
            INSERT INTO segments (camera_id, segment_no, zone, offset, length,
                                  sha256, status, write_id, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (camera_id, segment_no) DO UPDATE SET
                zone=excluded.zone, offset=excluded.offset, length=excluded.length,
                sha256=excluded.sha256, status=excluded.status,
                write_id=excluded.write_id, updated_at=excluded.updated_at
            """,
            (camera_id, segment_no, zone, offset, length, sha256, status, write_id, now),
        )
        self._db.commit()
        return Segment(camera_id, segment_no, zone, offset, length, sha256, status, write_id, now)

    @staticmethod
    def _row_to_segment(row: sqlite3.Row) -> Segment:
        return Segment(
            camera_id=row["camera_id"], segment_no=row["segment_no"], zone=row["zone"],
            offset=row["offset"], length=row["length"], sha256=row["sha256"],
            status=row["status"], write_id=row["write_id"], updated_at=row["updated_at"],
        )

    @staticmethod
    def _inflight_as_segment(key: tuple[str, int], inflight: tuple[str, str]) -> Segment:
        (camera_id, segment_no), (write_id, sha256) = key, inflight
        return Segment(camera_id, segment_no, -1, -1, -1, sha256, "inflight",
                       write_id, time.time())
