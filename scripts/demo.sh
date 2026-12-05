#!/usr/bin/env bash
# 命令行演示脚本（联调页之外的对照）：乱序回执、丢回执->待核实、重启重传补登记。
# 用法：先启动服务（docker compose up 或 python -m app.main），再执行 ./scripts/demo.sh
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
state() { curl -s "$BASE/api/state"; }

up() { # cam no zone file
  curl -s -o /dev/null -w '%{http_code}' -F "camera_id=$1" -F "segment_no=$2" -F "zone=$3" -F "file=@$4" "$BASE/api/upload"
}
receipt_ids() { python3 -c 'import json,sys; [print(r["write_id"]) for r in json.load(sys.stdin)["receipts"]]'; }

head -c 30000 /dev/urandom > "$TMP/a.bin"
head -c 20000 /dev/urandom > "$TMP/b.bin"
head -c 10000 /dev/urandom > "$TMP/c.bin"

say "1) 上传三片到 zone0（回执全部压着不处置）"
up camA 1 0 "$TMP/a.bin"; up camA 2 0 "$TMP/b.bin"; up camA 3 0 "$TMP/c.bin"
state | python3 -m json.tool | grep -E '"(zone|offset|length|write_id)"' || true

say "2) 乱序投递回执：第3笔 -> 第1笔 -> 第2笔（登记仍按实际盘位）"
mapfile -t IDS < <(state | receipt_ids)
for i in 2 0 1; do curl -s -X POST "$BASE/api/receipts/${IDS[$i]}/deliver" | python3 -m json.tool; done

say "3) 上传一片到 zone1 并丢弃回执 -> 待核实"
up camB 1 1 "$TMP/c.bin"
WID=$(state | receipt_ids)
curl -s -X POST "$BASE/api/receipts/$WID/drop" | python3 -m json.tool
curl -s "$BASE/download?camera_id=camB&segment_no=1" | python3 -m json.tool || true

say "4) 请现在重启服务（docker compose restart 或重启进程），然后按回车继续"
read -r
say "5) 重启后：camB/1 仍待核实；原样重传 -> 找回原盘位并补登记"
state | python3 -m json.tool | grep -E '"(camera_id|status|zone|offset|length)"' || true
curl -s -F camera_id=camB -F segment_no=1 -F zone=1 -F "file=@$TMP/c.bin" "$BASE/api/upload" | python3 -m json.tool

say "6) 同号同内容重传 -> 幂等；同号不同内容 -> 409 冲突"
curl -s -F camera_id=camA -F segment_no=1 -F zone=0 -F "file=@$TMP/a.bin" "$BASE/api/upload" | python3 -m json.tool
head -c 30000 /dev/urandom > "$TMP/a2.bin"
curl -s -o /dev/null -w 'conflict upload http=%{http_code}\n' -F camera_id=camA -F segment_no=1 -F zone=0 -F "file=@$TMP/a2.bin" "$BASE/api/upload"

say "7) 按号取回 camA/1 校验内容"
curl -s "$BASE/download?camera_id=camA&segment_no=1" -o "$TMP/dl.bin"
cmp "$TMP/a.bin" "$TMP/dl.bin" && echo "下载内容与原片一致"
