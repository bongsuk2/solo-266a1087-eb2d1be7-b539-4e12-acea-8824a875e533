"""Flask 联调页 + API。

路由：
  GET  /                              联调页
  GET  /api/state                     区状态 + 待处置回执 + 登记簿 + 日志健康
  GET  /api/journal/health            日志核对状态（healthy/repaired/degraded）
  POST /api/journal/recheck           人工修复日志后重新核对，恢复写入
  POST /api/upload                    选区上传录像片段（multipart）
  POST /api/receipts/<write_id>/deliver  投递回执 -> 登记
  POST /api/receipts/<write_id>/delay    延迟回执（json: {"seconds": N}）
  POST /api/receipts/<write_id>/drop     丢弃回执 -> 待核实
  GET  /download?camera_id=&segment_no=  凭摄像头编号+片号取回原片

日志中部损坏进入只读降级时，上传/回执处置返回 503 journal_unsafe；
末条残缺自动修复后日志恢复可写（journal.state=repaired）。
"""
from __future__ import annotations

import os
import threading
import time

from flask import Flask, Response, jsonify, render_template, request

from .storage import ArchiveStorage, ConflictError, JournalUnsafeError, STATUS_REGISTERED

DEFAULT_DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.getcwd(), "data"))


def create_app(data_dir: str | None = None, sweep_interval: float = 0.3) -> Flask:
    app = Flask(__name__)
    storage = ArchiveStorage(data_dir or DEFAULT_DATA_DIR)
    app.storage = storage  # 便于测试/运维钩子

    def sweeper() -> None:
        while not storage._closed:
            try:
                storage.sweep_due_receipts()
            except Exception:
                pass
            time.sleep(sweep_interval)

    threading.Thread(target=sweeper, daemon=True, name="receipt-sweeper").start()

    # ------------------------------------------------------------ 页面
    @app.get("/")
    def index():
        return render_template("index.html")

    # ------------------------------------------------------------ 状态
    @app.get("/api/state")
    def state():
        return jsonify({
            "zones": storage.zone_stats(),
            "receipts": [r.as_dict() for r in storage.list_receipts()],
            "segments": [s.as_dict() for s in storage.list_segments()],
            "journal": storage.journal_health(),
        })

    @app.get("/api/journal/health")
    def journal_health():
        return jsonify(storage.journal_health())

    @app.post("/api/journal/recheck")
    def journal_recheck():
        health = storage.recheck_journal()
        return jsonify({"journal": health,
                        "message": health.get("message")}), 200

    # ------------------------------------------------------------ 上传
    @app.post("/api/upload")
    def upload():
        camera_id = (request.form.get("camera_id") or "").strip()
        segment_no_raw = (request.form.get("segment_no") or "").strip()
        zone_raw = (request.form.get("zone") or "").strip()
        file = request.files.get("file")
        if not camera_id:
            return jsonify({"error": "bad_request", "message": "缺少摄像头编号 camera_id"}), 400
        try:
            segment_no = int(segment_no_raw)
            if segment_no < 0:
                raise ValueError
        except ValueError:
            return jsonify({"error": "bad_request", "message": "片号 segment_no 须为非负整数"}), 400
        try:
            zone = int(zone_raw)
        except ValueError:
            return jsonify({"error": "bad_request", "message": "缺少区号 zone"}), 400
        if file is None:
            return jsonify({"error": "bad_request", "message": "缺少录像文件 file"}), 400
        data = file.read()
        if not data:
            return jsonify({"error": "bad_request", "message": "空文件不予归档"}), 400

        try:
            result = storage.ingest(camera_id, segment_no, zone, data)
        except JournalUnsafeError as exc:
            return jsonify({
                "error": "journal_unsafe",
                "message": str(exc),
                "journal": exc.health,
            }), 503
        except ConflictError as exc:
            existing = exc.existing
            return jsonify({
                "error": "conflict",
                "message": "同一摄像头同号片段内容不同，报冲突",
                "existing": {
                    "zone": existing.zone, "offset": existing.offset,
                    "length": existing.length, "sha256": existing.sha256,
                    "status": existing.status,
                },
            }), 409
        except ValueError as exc:
            return jsonify({"error": "bad_request", "message": str(exc)}), 400

        if result.kind == "written":
            rec = result.receipt
            return jsonify({
                "result": "written",
                "message": "已追加落盘，等待写盘回执（到下方回执区处置）",
                "write_id": rec.write_id, "zone": rec.zone,
                "offset": rec.offset, "length": rec.length,
            }), 202
        if result.kind == "inflight":
            rec = result.receipt
            body = {
                "result": "inflight",
                "message": "同号同内容片段正在写入，已合并到同一笔，不重复写盘",
                "write_id": result.write_id,
            }
            if rec is not None:  # 追加已完成、回执待处置时可带出盘位
                body.update({"zone": rec.zone, "offset": rec.offset, "length": rec.length})
            return jsonify(body), 202
        if result.kind == "recovered":
            seg = result.segment
            return jsonify({
                "result": "recovered",
                "message": "内容一致：找回原盘位并补登记",
                "segment": seg.as_dict(),
            }), 200
        seg = result.segment  # exists
        return jsonify({
            "result": "exists",
            "message": "同号同内容已登记，幂等返回，未重复写盘",
            "segment": seg.as_dict(),
        }), 200

    # ------------------------------------------------------------ 回执处置
    def _journal_gate():
        """日志只读降级时，回执处置与上传一样暂停，返回错误响应或 None。"""
        health = storage.journal_health()
        if not health.get("writable", True):
            return jsonify({
                "error": "journal_unsafe",
                "message": health.get("message") or "日志暂不可安全续写，回执处置已暂停",
                "journal": health,
            }), 503
        return None

    def _receipt_action(write_id: str, action: str):
        gated = _journal_gate()
        if gated is not None:
            return gated
        if action == "deliver":
            seg = storage.deliver_receipt(write_id)
            msg = "回执已投递，按实际盘位登记"
        elif action == "drop":
            seg = storage.drop_receipt(write_id)
            msg = "回执已丢弃：片段已落盘但待核实"
        else:
            return jsonify({"error": "bad_request", "message": f"未知动作 {action}"}), 400
        if seg is None:
            return jsonify({"error": "not_found", "message": "回执不存在或已处置"}), 404
        return jsonify({"result": action, "message": msg, "segment": seg.as_dict()})

    @app.post("/api/receipts/<write_id>/deliver")
    def receipt_deliver(write_id: str):
        return _receipt_action(write_id, "deliver")

    @app.post("/api/receipts/<write_id>/drop")
    def receipt_drop(write_id: str):
        return _receipt_action(write_id, "drop")

    @app.post("/api/receipts/<write_id>/delay")
    def receipt_delay(write_id: str):
        gated = _journal_gate()
        if gated is not None:
            return gated
        body = request.get_json(silent=True) or {}
        try:
            seconds = float(body.get("seconds", 10))
        except (TypeError, ValueError):
            return jsonify({"error": "bad_request", "message": "seconds 须为数字"}), 400
        rec = storage.delay_receipt(write_id, seconds)
        if rec is None:
            return jsonify({"error": "not_found", "message": "回执不存在或已处置"}), 404
        return jsonify({"result": "delayed",
                        "message": f"回执已延迟 {seconds:g} 秒，到期自动投递",
                        "receipt": rec.as_dict()})

    # ------------------------------------------------------------ 下载
    @app.get("/download")
    def download():
        camera_id = (request.args.get("camera_id") or "").strip()
        segment_no_raw = (request.args.get("segment_no") or "").strip()
        if not camera_id:
            return jsonify({"error": "bad_request", "message": "缺少摄像头编号 camera_id"}), 400
        try:
            segment_no = int(segment_no_raw)
        except ValueError:
            return jsonify({"error": "bad_request", "message": "片号 segment_no 须为整数"}), 400
        seg, data, err = storage.read_segment(camera_id, segment_no)
        if err == "not_found":
            return jsonify({"error": "not_found",
                            "message": f"未登记：{camera_id} 第 {segment_no} 片"}), 404
        if err == "receipt_pending":
            return jsonify({"error": "receipt_pending",
                            "message": "片段已写入落盘，写盘回执待处置，登记后方可取回"}), 409
        if err == "pending_verify":
            return jsonify({
                "error": "pending_verify",
                "message": "片段已落盘但写盘回执丢失，待核实；可用原内容原样重传以补登记",
                "segment": seg.as_dict(),
            }), 409
        if err == "corrupt":
            return jsonify({"error": "corrupt", "message": "盘上数据校验失败"}), 500
        return Response(
            data, mimetype="application/octet-stream",
            headers={
                "Content-Disposition": f'attachment; filename="{camera_id}_{segment_no}.bin"',
                "X-Archive-Zone": str(seg.zone),
                "X-Archive-Offset": str(seg.offset),
                "X-Archive-Length": str(seg.length),
            },
        )

    return app


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    app = create_app()
    app.run(host="0.0.0.0", port=port, threaded=True)


if __name__ == "__main__":
    main()
