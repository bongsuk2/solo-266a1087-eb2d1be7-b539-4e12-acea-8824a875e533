"""启动恢复自测：两种日志损坏情形 + 修复后写入持久化。

情形 A（末条残缺）：
  - 深截断（半行，摄像头/片号被切掉）：自动重建盘位/哈希，占位键标待核实，
    原样重传按内容哈希迁移到真实键补登记，不重复写盘；
  - 浅截断（仅丢尾部时间戳/闭合括号）：残缺前缀保留真实摄像头/片号，
    重建后直接以真实键标待核实；
  - 末条是残缺 receipt 事件：按登记簿重建，状态不变；
  - 修复重新开放写入后，新登记片段下次重启后仍可下载。

情形 B（坏行后面还有完整记录）：
  - 启动不再报错，两区已登记原片照常下载；
  - journal.jsonl 字节原样保留；上传/回执处置被 503 journal_unsafe 拒绝；
  - 联调页 HTML 给出只读原因与“重新检查日志”入口；
  - 人工修好日志并 recheck 后写入恢复。
"""
import hashlib
import io

import pytest

from app.main import create_app


# ---------------------------------------------------------------- 工具
def make_client(data_dir, sweep_interval=0.05):
    app = create_app(str(data_dir), sweep_interval=sweep_interval)
    app.config.update(TESTING=True)
    return app, app.test_client()


def upload(client, cam, no, zone, payload):
    return client.post("/api/upload", data={
        "camera_id": cam, "segment_no": str(no), "zone": str(zone),
        "file": (io.BytesIO(payload), f"{cam}_{no}.bin"),
    }, content_type="multipart/form-data")


def state(client):
    return client.get("/api/state").get_json()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def seed_volume(data_dir):
    """造一个“两区都有已登记录像 + 最后一笔落盘但回执未处置”的卷。

    日志顺序：w(cam01/1,z0) w(cam01/2,z0) w(cam02/1,z1) w(cam03/9,z0)
              r(deliver x3) …… 最后一行是 cam03/9 的完整 write。
    """
    app, c = make_client(data_dir)
    payloads = {
        "p01": b"zone0-cam01-seg1-" + b"A" * 5000,
        "p02": b"zone0-cam01-seg2-" + b"B" * 7000,
        "p11": b"zone1-cam02-seg1-" + b"C" * 6000,
        "pt": b"zone0-cam03-seg9-TAIL-" + b"T" * 4000,
    }
    for cam, no, zone, key in (
        ("cam01", 1, 0, "p01"),
        ("cam01", 2, 0, "p02"),
        ("cam02", 1, 1, "p11"),
        ("cam03", 9, 0, "pt"),
    ):
        r = upload(c, cam, no, zone, payloads[key])
        assert r.status_code == 202, r.get_data()

    recs = state(c)["receipts"]
    assert len(recs) == 4
    for rec in recs[:3]:  # 前三笔投递登记；cam03/9 的回执留在途中
        assert c.post(f"/api/receipts/{rec['write_id']}/deliver").status_code == 200
    app.storage.close()
    return payloads


def corrupt_tail_fraction(data_dir, fraction):
    """把末条记录按字节截断到 fraction（模拟“只写了一半”），去掉尾部换行。"""
    jp = data_dir / "journal.jsonl"
    raw = jp.read_bytes()
    last_nl = raw.rfind(b"\n", 0, len(raw) - 1)  # 倒数第二条记录结尾的换行
    tail_start = last_nl + 1
    last_line = raw[tail_start:]
    jp.write_bytes(raw[:tail_start] + last_line[: int(len(last_line) * fraction)])


def corrupt_tail_cut_ts(data_dir):
    """浅残缺：切掉末条 write 的 `, "ts": ...}` 尾巴，身份字段完整但 JSON 不闭合。"""
    jp = data_dir / "journal.jsonl"
    raw = jp.read_bytes()
    last_nl = raw.rfind(b"\n", 0, len(raw) - 1)
    tail_start = last_nl + 1
    tail = raw[tail_start:]
    cut = tail.index(b', "ts":')
    jp.write_bytes(raw[:tail_start] + tail[:cut])  # 无闭合括号、无换行


def corrupt_middle_line(data_dir, index=2):
    """把第 index 条记录换成坏行（仍带换行），其后的完整记录全部保留。"""
    jp = data_dir / "journal.jsonl"
    lines = jp.read_bytes().split(b"\n")
    assert lines[-1] == b""  # 原文件以换行结尾
    lines[index] = b'{"type": "write", "write_id": "BROKEN-MIDDLE-PARTIAL", "zone": 0, "offset":'
    jp.write_bytes(b"\n".join(lines))


def all_journal_lines_parse(data_dir):
    import json
    with open(data_dir / "journal.jsonl", "rb") as fh:
        for line in fh:
            line = line.strip()
            if line:
                json.loads(line)


# ---------------------------------------------------------------- 情形 A：深截断
def test_tail_deep_truncation_repairs_and_reopens(tmp_path):
    data = tmp_path / "data"
    p = seed_volume(data)
    zone0_size_before = (data / "zone0.dat").stat().st_size
    corrupt_tail_fraction(data, 0.5)  # 半行：摄像头/片号落在被切掉的后半段

    # 修复前：旧代码在这里 json.loads 抛错，create_app 直接失败
    app, c = make_client(data)
    st = state(c)
    j = st["journal"]
    assert j["state"] == "repaired" and j["writable"] is True
    assert j["repair"]["restored"] is True
    assert (data / "journal.jsonl.torn.bak").exists()  # 残缺原件已备份
    all_journal_lines_parse(data)                     # 重建后日志是完整 JSONL

    # 两个区已登记的原片都能下载（事故核心）
    assert c.get("/download?camera_id=cam01&segment_no=1").data == p["p01"]
    assert c.get("/download?camera_id=cam01&segment_no=2").data == p["p02"]
    r = c.get("/download?camera_id=cam02&segment_no=1")
    assert r.status_code == 200 and r.data == p["p11"]

    # 残缺 write 的盘位/哈希被实盘校验重建，片段标待核实（深损用占位键）
    orphan = [s for s in st["segments"] if s["sha256"] == sha(p["pt"])]
    assert len(orphan) == 1
    o = orphan[0]
    assert o["status"] == "pending_verify" and o["zone"] == 0
    assert o["offset"] == zone0_size_before - len(p["pt"])
    assert o["length"] == len(p["pt"])

    # 原样重传：按内容哈希迁移到真实键 cam03/9 并补登记，区文件不变长
    r = upload(c, "cam03", 9, 0, p["pt"])
    assert r.status_code == 200 and r.get_json()["result"] == "recovered"
    assert (data / "zone0.dat").stat().st_size == zone0_size_before
    r = c.get("/download?camera_id=cam03&segment_no=9")
    assert r.status_code == 200 and r.data == p["pt"]

    # 重新开放写入后，新登记一片到 zone1 并投递回执
    p_new = b"new-after-repair-" + b"N" * 3000
    r = upload(c, "cam04", 5, 1, p_new)
    assert r.status_code == 202
    wid = state(c)["receipts"][0]["write_id"]
    assert c.post(f"/api/receipts/{wid}/deliver").status_code == 200
    assert c.get("/download?camera_id=cam04&segment_no=5").data == p_new
    app.storage.close()

    # 第三次启动（日志已修复并续写）：新片与补登记片都要能下载
    app2, c2 = make_client(data)
    j2 = state(c2)["journal"]
    assert j2["state"] == "healthy" and j2["writable"] is True
    assert c2.get("/download?camera_id=cam04&segment_no=5").data == p_new
    assert c2.get("/download?camera_id=cam03&segment_no=9").data == p["pt"]
    assert c2.get("/download?camera_id=cam02&segment_no=1").data == p["p11"]
    # 占位孤儿不应在重启后复活成多余登记
    assert not [s for s in state(c2)["segments"]
                if s["camera_id"].startswith("__journal_repair_")]
    all_journal_lines_parse(data)
    app2.storage.close()


# ---------------------------------------------------------------- 情形 A：浅截断保身份
def test_tail_mild_truncation_restores_real_identity(tmp_path):
    data = tmp_path / "data"
    p = seed_volume(data)
    corrupt_tail_cut_ts(data)

    app, c = make_client(data)
    j = state(c)["journal"]
    assert j["state"] == "repaired" and j["writable"] is True
    seg = next(s for s in state(c)["segments"]
               if s["camera_id"] == "cam03" and s["segment_no"] == 9)
    assert seg["status"] == "pending_verify"
    assert (seg["zone"], seg["length"], seg["sha256"]) == (0, len(p["pt"]), sha(p["pt"]))
    all_journal_lines_parse(data)

    r = upload(c, "cam03", 9, 0, p["pt"])
    assert r.status_code == 200 and r.get_json()["result"] == "recovered"
    assert c.get("/download?camera_id=cam03&segment_no=9").data == p["pt"]

    # 修复后再传新片并重启，仍然可下载
    p_new = b"mild-tail-new-" + b"M" * 1000
    assert upload(c, "cam05", 2, 0, p_new).status_code == 202
    wid = state(c)["receipts"][0]["write_id"]
    c.post(f"/api/receipts/{wid}/deliver")
    app.storage.close()

    app2, c2 = make_client(data)
    assert c2.get("/download?camera_id=cam05&segment_no=2").data == p_new
    assert c2.get("/download?camera_id=cam03&segment_no=9").data == p["pt"]
    app2.storage.close()


# ---------------------------------------------------------------- 情形 A：末条是残缺回执
def test_tail_torn_receipt_rebuilt_and_state_kept(tmp_path):
    data = tmp_path / "data"
    app, c = make_client(data)
    payload = b"receipt-tail-piece-" + b"R" * 2000
    assert upload(c, "cam10", 1, 1, payload).status_code == 202
    wid = state(c)["receipts"][0]["write_id"]
    assert c.post(f"/api/receipts/{wid}/deliver").status_code == 200
    app.storage.close()

    corrupt_tail_fraction(data, 0.5)  # 末条现在是 receipt 半行
    app2, c2 = make_client(data)
    j = state(c2)["journal"]
    assert j["state"] == "repaired" and j["writable"] is True
    assert j["repair"]["event_type"] == "receipt"
    seg = next(s for s in state(c2)["segments"]
               if s["camera_id"] == "cam10" and s["segment_no"] == 1)
    assert seg["status"] == "registered"  # 登记簿以已提交状态为准
    assert c2.get("/download?camera_id=cam10&segment_no=1").data == payload
    all_journal_lines_parse(data)

    # 写入重开
    p2 = b"after-receipt-repair-" + b"Q" * 500
    assert upload(c2, "cam11", 1, 0, p2).status_code == 202
    wid2 = state(c2)["receipts"][0]["write_id"]
    c2.post(f"/api/receipts/{wid2}/deliver")
    app2.storage.close()

    app3, c3 = make_client(data)
    assert c3.get("/download?camera_id=cam11&segment_no=1").data == p2
    app3.storage.close()


# ---------------------------------------------------------------- 情形 B：中部坏行 + 后文完整
def test_middle_bad_line_keeps_journal_readonly_and_downloads(tmp_path):
    data = tmp_path / "data"
    p = seed_volume(data)
    jp = data / "journal.jsonl"
    corrupt_middle_line(data, index=2)  # 第3条（cam02/1 的 write 行）坏掉，后面 4 条完整
    corrupted_bytes = jp.read_bytes()
    corrupted_hash = sha(corrupted_bytes)
    z0_size = (data / "zone0.dat").stat().st_size
    z1_size = (data / "zone1.dat").stat().st_size

    app, c = make_client(data)  # 关键：不再因 JSONDecodeError 启动失败
    st = state(c)
    j = st["journal"]
    assert j["state"] == "degraded" and j["writable"] is False
    assert any(b["ordinal"] == 3 for b in j["bad_lines"])
    assert "完整记录" in j["message"] and "原样" in j["message"]

    # 联调页 HTML 内置只读说明与重新检查入口（JS 运行后展示同一文案）
    html = c.get("/").get_data(as_text=True)
    assert "只读模式" in html and "保留日志原样" in html and "重新检查日志" in html

    # 启动核对本身不得改写日志
    assert sha(jp.read_bytes()) == corrupted_hash

    # 两区已登记原片全部可下载
    assert c.get("/download?camera_id=cam01&segment_no=1").data == p["p01"]
    assert c.get("/download?camera_id=cam01&segment_no=2").data == p["p02"]
    assert c.get("/download?camera_id=cam02&segment_no=1").data == p["p11"]

    # 上传被闸门拒绝（503 journal_unsafe），且不追加区文件/日志
    r = upload(c, "cam99", 1, 0, b"should-not-land")
    assert r.status_code == 503 and r.get_json()["error"] == "journal_unsafe"
    assert (data / "zone0.dat").stat().st_size == z0_size
    assert (data / "zone1.dat").stat().st_size == z1_size
    assert sha(jp.read_bytes()) == corrupted_hash

    # 回执处置同样被闸门拒绝
    for action in ("deliver", "drop"):
        r = c.post(f"/api/receipts/whatever-write-id/{action}")
        assert r.status_code == 503 and r.get_json()["error"] == "journal_unsafe"
    r = c.post("/api/receipts/whatever-write-id/delay",
               json={"seconds": 1})
    assert r.status_code == 503 and r.get_json()["error"] == "journal_unsafe"
    assert sha(jp.read_bytes()) == corrupted_hash

    # 重新检查但坏行仍在 -> 维持只读
    r = c.post("/api/journal/recheck")
    assert r.status_code == 200 and r.get_json()["journal"]["writable"] is False
    assert sha(jp.read_bytes()) == corrupted_hash
    app.storage.close()

    # 运维按规程人工修好日志（这里用损坏前的完整日志还原），重新核对 -> 写入恢复
    # 注：测试里直接还原文件模拟人工修复；真实环境由运维核对 journal 后处理。
    # 重新种一份干净日志成本高，这里改为删除坏行后保留其余记录：
    lines = corrupted_bytes.split(b"\n")
    del lines[2]  # 删掉坏行（索引2），其余完整记录保留
    jp.write_bytes(b"\n".join(lines))
    app2, c2 = make_client(data)
    r = c2.post("/api/journal/recheck")
    assert r.status_code == 200 and r.get_json()["journal"]["writable"] is True

    p_new = b"after-manual-fix-" + b"Z" * 1234
    r = upload(c2, "cam20", 1, 1, p_new)
    assert r.status_code == 202
    wid = state(c2)["receipts"][0]["write_id"]
    assert c2.post(f"/api/receipts/{wid}/deliver").status_code == 200
    assert c2.get("/download?camera_id=cam20&segment_no=1").data == p_new
    app2.storage.close()


# ---------------------------------------------------------------- 健康卷回归
def test_healthy_volume_reports_healthy(tmp_path):
    data = tmp_path / "data"
    app, c = make_client(data)
    p = b"healthy-journal-" + b"H" * 100
    assert upload(c, "cam30", 1, 0, p).status_code == 202
    j = state(c)["journal"]
    assert j["state"] == "healthy" and j["writable"] is True
    wid = state(c)["receipts"][0]["write_id"]
    c.post(f"/api/receipts/{wid}/deliver")
    assert c.get("/download?camera_id=cam30&segment_no=1").data == p
    app.storage.close()
