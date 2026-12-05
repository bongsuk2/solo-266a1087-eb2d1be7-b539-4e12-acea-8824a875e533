"""归档存储引擎。

- 两个只能从末尾追加的区（zone0.dat / zone1.dat），模拟落盘。
- 写前日志 journal.jsonl：每笔追加都先落一条 write 事件，回执处置再落 receipt 事件。
- SQLite 登记簿 registry.db：(摄像头编号, 片号) -> (区号, 偏移, 长度, 内容哈希, 状态)。
- 回执（写盘回执）由联调页逐笔处置：投递 / 延迟 / 丢弃。
  回执乱序不影响登记——登记用的是写入时记录的真实盘位（偏移+长度）。
- 已落盘但回执丢失（被丢弃，或重启时仍在途中）-> 状态“待核实”。
  用原数据卷重启后，原样重传可按内容哈希找回原盘位并补登记。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Optional

STATUS_REGISTERED = "registered"          # 已登记
STATUS_PENDING_VERIFY = "pending_verify"  # 待核实（已落盘但回执丢失）

RECEIPT_DELIVERED = "delivered"
RECEIPT_DROPPED = "dropped"


class ConflictError(Exception):
    """同一摄像头同号片段内容不同。"""

    def __init__(self, existing: "Segment"):
        super().__init__("segment conflict: same camera/segment_no, different content")
        self.existing = existing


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
        self._recover()

    # ------------------------------------------------------------------ 恢复
    def _recover(self) -> None:
        """用原数据卷重启：按日志找回已落盘但未登记的片段，标为待核实。"""
        writes: dict[str, dict] = {}
        receipts: dict[str, str] = {}
        if os.path.exists(self.journal_path):
            with open(self.journal_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    ev = json.loads(line)
                    if ev.get("type") == "write":
                        writes[ev["write_id"]] = ev
                    elif ev.get("type") == "receipt":
                        receipts[ev["write_id"]] = ev["result"]
        for write_id, w in writes.items():
            if self._get(w["camera_id"], w["segment_no"]) is not None:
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

    # ------------------------------------------------------------------ 写入
    def ingest(self, camera_id: str, segment_no: int, zone: int, data: bytes) -> IngestResult:
        """上传一段录像。同号同内容只写一次；同号不同内容报冲突。"""
        if not 0 <= zone < len(self.zone_paths):
            raise ValueError(f"zone must be 0..{len(self.zone_paths) - 1}")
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
        with open(self.journal_path, "a", encoding="utf-8") as fh:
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
