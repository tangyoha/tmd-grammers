"""Synthetic v2 peer. Only operates on a temporary directory supplied by tests."""
import hashlib
import json
import sys
import time
from pathlib import Path

mode = sys.argv[1]
root = Path(sys.argv[2])
log = root / "synthetic.log"


def mark(line):
    with log.open("a", encoding="ascii") as f:
        f.write(line + "\n")


hello = json.loads(sys.stdin.buffer.readline())
assert hello["proxy"] is None
assert set(hello) == {
    "proxy",
    "v",
    "epoch",
    "max_bytes",
    "require",
    "root",
    "expected_user_id",
    "expected_binding",
    "api_id",
}
assert hello["v"] == 2 and Path(hello["root"]) == root
first = not log.exists()
mark("start")
epoch = hello["epoch"]
identity = {
    "kind": "private",
    "id": "41" if first or mode != "changed" else "77",
    "title": "fixture",
}


def reply(number, value, event="result", generation=epoch):
    data = {"epoch": generation, "v": 2, "id": number, "event": event, "data": value}
    sys.stdout.buffer.write(json.dumps(data).encode() + b"\n")
    sys.stdout.buffer.flush()


if mode in {"read_cooldown", "write_cooldown", "invalid_cooldown", "unsupported_proxy"}:
    print(json.dumps(dict(ok=False, error=mode)), flush=True)
    sys.exit(1)
if mode == "missing":
    print(json.dumps(dict(ok=False, error="missing_session")), flush=True)
    sys.exit(1)
if mode == "transient" and first:
    print(json.dumps(dict(ok=False, error="query_failed")), flush=True)
    sys.exit(1)
if mode == "network" and first:
    print(json.dumps(dict(ok=False, error="network")), flush=True)
    sys.exit(1)
if mode == "startup_wait" and log.read_text().count("start") <= 4:
    # The deadline can expire while the SDK is reaping this worker.
    print(json.dumps({"ok": False, "error": "flood_wait", "cooldown_ms": 1}), flush=True)
    time.sleep(0.04)
    sys.exit(1)
if mode == "silent":
    sys.stdin.buffer.read()
    sys.exit()
reply(
    0,
    dict(
        max_bytes=hello["max_bytes"],
        identity=identity,
        binding=("b" if not first and mode == "changed_api" else "a") * 64,
        capabilities=[] if mode == "old" else hello["require"],
    ),
    "ready",
)
active = None
transfers = {}
held_status = []
count = 0
last = 0
for line in sys.stdin.buffer:
    request = json.loads(line)
    assert request["epoch"] == epoch and request["id"] > last
    number = last = request["id"]
    cmd = request["request"]
    op = cmd["op"]
    args = cmd.get("args", {})
    mark(op)
    if mode == "invalid_wait" and op == "read":
        reply(0, True, "cooldown")
        continue
    if mode in ("fatal_during_wait", "fatal_after_reply"):
        if op == "read":
            reply(0, 600000, "cooldown")
            reply(number, "flood_wait", "error")
            if mode == "fatal_after_reply":
                print(json.dumps({"ok": False, "error": "write_cooldown"}), flush=True)
                sys.exit(1)
            continue
        if op == "status":
            reply(number, {"download": None})
            print(json.dumps({"ok": False, "error": "unauthorized"}), flush=True)
            sys.exit(1)
    if first and op in ("read", "download", "send"):
        if mode in ("flood_exit", "flood_send", "flood_cancel"):
            if op == "download":
                reply(number, {"bytes": 2, "total": 4}, "progress")
            delay = 3600000 if mode == "flood_cancel" else 150
            reply(0, delay, "cooldown")
            if op == "download":
                reply(number, "flood_wait", "error")
            print(json.dumps({"ok": False, "error": "flood_wait", "cooldown_ms": delay}), flush=True)
            sys.exit(1)
        if mode == "short_wait" and count < 2:
            count += 1
            reply(0, 80, "cooldown")
            reply(number, "flood_wait", "error")
            continue
        if mode == "transport_wait":
            print(json.dumps({"ok": False, "error": "transport_flood", "cooldown_ms": 130}), flush=True)
            sys.exit(1)
        if mode == "plain_error":
            reply(number, "flood_wait", "error")
            continue
        if mode == "pending_read":
            reply(0, 100, "cooldown")
            reply(0, 400, "cooldown")
            time.sleep(0.4)
    if mode == "multi":
        if op == "download":
            assert args["path"] not in transfers.values()
            assert len(transfers) < 4
            transfers[number] = args["path"]
            reply(number, {"bytes": 2, "total": 4, "part_retries": 0}, "progress")
            continue
        if op == "status":
            reply(
                number,
                {"downloads": list(transfers), "paths": list(transfers.values())},
            )
            continue
        if op == "cancel":
            target = args["target"]
            reply(number, {"accepted": target in transfers})
            if transfers.pop(target, None) is not None:
                reply(target, "cancelled", "error")
            continue
        if op == "shutdown":
            for target in transfers:
                reply(target, "cancelled", "error")
    if op == "shutdown":
        if active:
            reply(active, "cancelled", "error")
        reply(number, True)
        break
    if op == "ping":
        reply(number, True)
    elif op == "status":
        if mode == "burst" and active:
            # No control permit will become available before cancel reaches
            # this peer. A cancel that queues behind status deadlocks.
            held_status.append(number)
            assert len(held_status) <= 4
            if len(held_status) == 4:
                (root / "full").touch()
            continue
        reply(number, {"download": active})
    elif op == "cancel":
        reply(number, {"accepted": active == args["target"]})
        if active:
            reply(
                active, "send_rejected" if mode == "stop_send" else "cancelled", "error"
            )
            active = None
        for pending in held_status:
            reply(pending, {"download": None})
        held_status.clear()
    elif op == "read":
        count += 1
        if mode in ("restart", "changed") and first:
            if count == 4:
                sys.exit(2)
            continue
        if mode == "stale":
            reply(number, identity, generation="0" * 32)
            continue
        if mode == "oversize":
            sys.stdout.buffer.write(b"x" * (hello["max_bytes"] + 10) + b"\n")
            sys.stdout.buffer.flush()
            continue
        if mode == "crash":
            sys.exit(2)
        if mode == "reorder":
            if count % 2:
                delayed = (number, args["peer"])
                continue
            reply(number, {"id": args["peer"]})
            reply(delayed[0], {"id": delayed[1]})
            continue
        if args["method"] == "messages":
            if len(args["ids"]) > 2:
                reply(number, "message_too_large", "error")
            else:
                reply(number, [{"id": i} if i != 2 else None for i in args["ids"]])
        elif args["method"] == "history":
            start = args["page"]["cursor"]
            if mode == "stuck":
                reply(number, {"items": [], "next_cursor": start})
            else:
                reply(
                    number,
                    {
                        "items": [{"id": i} for i in [3, 7, 18] if i >= start][
                            : args["page"]["limit"]
                        ],
                        "next_cursor": None,
                    },
                )
        else:
            reply(number, identity)
    elif op == "download":
        active = number
        reply(number, {"bytes": 2, "total": 4}, "progress")
        if mode == "pause" and log.read_text().count("download") < 2:
            continue
        if mode in ("burst", "cancel"):
            continue
        target = root / args["path"]
        target.write_bytes(b"safe")
        reply(
            number,
            dict(
                bytes=4,
                sha256=hashlib.sha256(b"safe").hexdigest(),
                skipped=False,
                reused_bytes=2,
            ),
        )
        active = None
    elif op == "send":
        if mode == "scope" and log.read_text().splitlines().count("send") == 1:
            assert args["source_scope"] == {"id": 41, "forum": True}
            assert args["topic"] is None
            reply(number, "send_not_sent", "error")
            continue
        if mode == "scope":
            assert "source_scope" not in args
        if mode == "missing_receipt":
            reply(number, {})
            continue
        if mode == "stop_send":
            active = number
            reply(number, {"message_id": 9, "bytes": 1, "total": 4}, "progress")
            continue
        if mode == "uncertain":
            sys.exit(9)
        if mode == "refused":
            reply(number, "send_rejected", "error")
        elif mode == "slow" and log.read_text().splitlines().count("send") == 1:
            reply(number, "flood_wait", "error")
        elif mode == "partial":
            reply(number, {"ids": [47, None]})
        else:
            reply(number, {"ids": [47]})
    elif op == "cleanup":
        reply(number, True)
    else:
        raise ValueError("unknown operation")
