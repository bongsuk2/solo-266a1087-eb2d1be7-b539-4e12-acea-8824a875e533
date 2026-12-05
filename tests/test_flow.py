"""联调自测：乱序回执、丢回执->待核实、重启重传补登记、并发去重、区间互不影响。"""
import io
import threading
import time

import pytest

from app.main import create_app


def make_client(tmp_path, name="data"):
    app = create_app(str(tmp_path / name), sweep_interval=0.05)
    app.config.update(TESTING=True)
    return app, app.test_client()


def upload(client, cam, no, zone, payload):
    return client.post("/api/upload", data={
        "camera_id": cam, "segment_no": str(no), "zone": str(zone),
        "file": (io.BytesIO(payload), f"{cam}_{no}.bin"),
    }, content_type="multipart/form-data")


def receipts(client):
    return client.get("/api/state").get_json()["receipts"]


def segments(client):
    return client.get("/api/state").get_json()["segments"]


def deliver_all(client):
    for r in receipts(client):
        client.post(f"/api/receipts/{r['write_id']}/deliver")


# ---------------------------------------------------------------- 基本链路
def test_upload_deliver_download_roundtrip(tmp_path):
    app, c = make_client(tmp_path)
    payload = b"camera-one-segment-one" * 100
    r = upload(c, "cam01", 1, 0, payload)
    assert r.status_code == 202 and r.get_json()["result"] == "written"
    j = r.get_json()
    assert (j["zone"], j["offset"], j["length"]) == (0, 0, len(payload))

    # 未登记前不可下载
    assert c.get("/download?camera_id=cam01&segment_no=1").status_code == 409

    wid = receipts(c)[0]["write_id"]
    assert c.post(f"/api/receipts/{wid}/deliver").status_code == 200

    resp = c.get("/download?camera_id=cam01&segment_no=1")
    assert resp.status_code == 200 and resp.data == payload
    assert resp.headers["X-Archive-Offset"] == "0"
    seg = segments(c)[0]
    assert (seg["zone"], seg["offset"], seg["length"], seg["status"]) == (0, 0, len(payload), "registered")
    app.storage.close()


# ---------------------------------------------------------------- 乱序回执
def test_out_of_order_receipts_register_actual_offsets(tmp_path):
    app, c = make_client(tmp_path)
    payloads = [b"A" * 10, b"B" * 20, b"C" * 30]
    for i, p in enumerate(payloads):
        assert upload(c, "cam01", i + 1, 0, p).status_code == 202

    recs = receipts(c)  # 三笔回执，按写入先后排列
    assert len(recs) == 3
    # 乱序投递：第3笔 -> 第1笔 -> 第2笔
    for idx in (2, 0, 1):
        r = c.post(f"/api/receipts/{recs[idx]['write_id']}/deliver")
        assert r.status_code == 200
        seg = r.get_json()["segment"]
        # 无论回执顺序如何，登记的都是写入时的真实盘位
        assert seg["offset"] == sum(len(p) for p in payloads[:idx])
        assert seg["length"] == len(payloads[idx])

    segs = sorted(segments(c), key=lambda s: s["segment_no"])
    assert [s["offset"] for s in segs] == [0, 10, 30]
    assert [s["length"] for s in segs] == [10, 20, 30]
    for i, p in enumerate(payloads):
        resp = c.get(f"/download?camera_id=cam01&segment_no={i + 1}")
        assert resp.status_code == 200 and resp.data == p
    app.storage.close()


# ---------------------------------------------------------------- 丢回执 -> 待核实 -> 重启 -> 原样重传补登记
def test_drop_then_restart_then_reupload_recovers(tmp_path):
    app, c = make_client(tmp_path)
    payload = b"lost-receipt-payload" * 50
    assert upload(c, "cam02", 7, 1, payload).status_code == 202
    wid = receipts(c)[0]["write_id"]
    r = c.post(f"/api/receipts/{wid}/drop")
    assert r.status_code == 200

    seg = segments(c)[0]
    assert seg["status"] == "pending_verify"  # 已落盘但回执丢失 -> 待核实
    assert (seg["zone"], seg["offset"], seg["length"]) == (1, 0, len(payload))
    resp = c.get("/download?camera_id=cam02&segment_no=7")
    assert resp.status_code == 409 and resp.get_json()["error"] == "pending_verify"

    zone1_size = app.storage.zone_stats()[1]["size"]
    app.storage.close()  # 模拟进程退出

    # 用原数据卷重启
    app2, c2 = make_client(tmp_path)
    seg = segments(c2)[0]
    assert seg["status"] == "pending_verify"  # 待核实状态跨重启保留

    # 原样重传：找回原盘位并补登记，不重复写盘
    r = upload(c2, "cam02", 7, 1, payload)
    assert r.status_code == 200 and r.get_json()["result"] == "recovered"
    seg = r.get_json()["segment"]
    assert (seg["zone"], seg["offset"], seg["length"], seg["status"]) == (1, 0, len(payload), "registered")
    assert app2.storage.zone_stats()[1]["size"] == zone1_size  # 区文件未变长

    resp = c2.get("/download?camera_id=cam02&segment_no=7")
    assert resp.status_code == 200 and resp.data == payload
    app2.storage.close()


# ---------------------------------------------------------------- 重启时在途回执丢失 -> 待核实 -> 重传补登记
def test_restart_with_inflight_receipt_lost(tmp_path):
    app, c = make_client(tmp_path)
    payload = b"inflight-at-shutdown" * 40
    assert upload(c, "cam03", 3, 0, payload).status_code == 202
    assert len(receipts(c)) == 1
    size_before = app.storage.zone_stats()[0]["size"]
    app.storage.close()  # 回执还在途中就重启

    app2, c2 = make_client(tmp_path)
    assert receipts(c2) == []                       # 在途回执随进程丢失
    seg = segments(c2)[0]
    assert seg["status"] == "pending_verify"        # 但盘上数据被找回，标待核实
    assert (seg["offset"], seg["length"]) == (0, len(payload))

    r = upload(c2, "cam03", 3, 0, payload)          # 原样重传 -> 补登记
    assert r.status_code == 200 and r.get_json()["result"] == "recovered"
    assert app2.storage.zone_stats()[0]["size"] == size_before
    assert c2.get("/download?camera_id=cam03&segment_no=3").data == payload
    app2.storage.close()


# ---------------------------------------------------------------- 同号同内容只写一次（重试 + 并发）
def test_same_content_retry_and_concurrent_write_once(tmp_path):
    app, c = make_client(tmp_path)
    payload = b"dedup-me" * 100

    r1 = upload(c, "cam04", 1, 0, payload)
    r2 = upload(c, "cam04", 1, 0, payload)  # 写入途中重试
    assert r1.status_code == 202 and r1.get_json()["result"] == "written"
    assert r2.status_code == 202 and r2.get_json()["result"] == "inflight"
    assert r1.get_json()["write_id"] == r2.get_json()["write_id"]
    assert app.storage.zone_stats()[0]["size"] == len(payload)  # 只写一次

    deliver_all(c)
    r3 = upload(c, "cam04", 1, 0, payload)  # 登记后再重试
    assert r3.status_code == 200 and r3.get_json()["result"] == "exists"
    assert app.storage.zone_stats()[0]["size"] == len(payload)

    # 并发上传同号同内容：区文件仍只追加一次
    barrier = threading.Barrier(8)
    results = []

    def worker():
        barrier.wait()
        results.append(upload(c, "cam05", 9, 1, payload))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(r.status_code in (200, 202) for r in results)
    assert app.storage.zone_stats()[1]["size"] == len(payload)  # 并发也只写一次
    deliver_all(c)
    assert len([s for s in segments(c) if s["camera_id"] == "cam05"]) == 1
    assert c.get("/download?camera_id=cam05&segment_no=9").data == payload
    app.storage.close()


# ---------------------------------------------------------------- 同号不同内容 -> 冲突
def test_same_number_different_content_conflicts(tmp_path):
    app, c = make_client(tmp_path)
    assert upload(c, "cam06", 1, 0, b"original").status_code == 202
    deliver_all(c)
    r = upload(c, "cam06", 1, 0, b"tampered")
    assert r.status_code == 409 and r.get_json()["error"] == "conflict"

    # 待核实片段遇到不同内容同样冲突
    assert upload(c, "cam06", 2, 0, b"v1").status_code == 202
    wid = [r for r in receipts(c)][0]["write_id"]
    c.post(f"/api/receipts/{wid}/drop")
    assert upload(c, "cam06", 2, 0, b"v2").status_code == 409
    app.storage.close()


# ---------------------------------------------------------------- 区间互不影响
def test_zones_are_independent(tmp_path):
    app, c = make_client(tmp_path)
    p0, p1 = b"zone0-data" * 30, b"zone1-data" * 30
    assert upload(c, "cam07", 1, 0, p0).status_code == 202   # zone0 回执压着不处置
    assert upload(c, "cam07", 2, 1, p1).status_code == 202   # zone1 照常写入
    wid1 = [r for r in receipts(c) if r["zone"] == 1][0]["write_id"]
    assert c.post(f"/api/receipts/{wid1}/deliver").status_code == 200
    resp = c.get("/download?camera_id=cam07&segment_no=2")   # zone1 照常下载
    assert resp.status_code == 200 and resp.data == p1
    assert len(receipts(c)) == 1                              # zone0 回执仍在等
    assert c.get("/download?camera_id=cam07&segment_no=1").status_code == 409
    app.storage.close()


# ---------------------------------------------------------------- 延迟回执到期自动投递
def test_delayed_receipt_auto_delivers(tmp_path):
    app, c = make_client(tmp_path, name="data")
    payload = b"delay-me" * 20
    assert upload(c, "cam08", 1, 0, payload).status_code == 202
    wid = receipts(c)[0]["write_id"]
    r = c.post(f"/api/receipts/{wid}/delay", json={"seconds": 0.2})
    assert r.status_code == 200
    deadline = time.time() + 5
    seg = None
    while time.time() < deadline:
        segs = segments(c)
        if segs and segs[0]["status"] == "registered":
            seg = segs[0]
            break
        time.sleep(0.05)
    assert seg is not None, "延迟回执未在预期时间内自动投递"
    assert (seg["offset"], seg["length"]) == (0, len(payload))
    assert c.get("/download?camera_id=cam08&segment_no=1").data == payload
    app.storage.close()


# ---------------------------------------------------------------- 取回校验
def test_download_unknown_returns_404(tmp_path):
    app, c = make_client(tmp_path)
    assert c.get("/download?camera_id=nobody&segment_no=1").status_code == 404
    app.storage.close()
