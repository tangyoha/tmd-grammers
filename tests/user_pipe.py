"""Synthetic v2 peer. Only operates on a temporary directory supplied by tests."""
import hashlib
import json
import sys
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
job = None
ticket_file = None


def save(state, started, **fields):
    status = dict(key, state=state, started=started, **fields)
    ticket_file.write_text(json.dumps(status), encoding="ascii")


def finish(value, *, started=True, target=None):
    if isinstance(value, str):
        save("error", started, error=value)
        reply(target or number, value, "error")
    else:
        save("result", started, **value)
        reply(target or number, value)


transfers = {}
held_status = []
unanswered = set()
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
            if transfers.pop(target, None) is not None or target in unanswered:
                unanswered.discard(target)
                reply(target, "cancelled", "error")
            continue
        if op in ("read", "send"):
            unanswered.add(number)
            continue
        if op == "shutdown":
            for target in [*transfers, *unanswered]:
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
            if mode == "stop_send":
                finish("send_rejected", target=active)
            elif mode == "cancel_prepare":
                reply(active, True)
            elif mode == "cancel_success":
                finish({"ids": [47]}, target=active)
            else:
                reply(active, "cancelled", "error")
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
        elif args["method"] == "forum_topics":
            page = args["page"]
            assert "forum_topics" in hello["require"] and args["peer"] == "-1000000000042"
            if page["ids"] is not None:
                assert page == dict(ids=[1, 7], limit=100, query="", cursor=None)
                reply(number, {"topics": [{"id": 1, "title": "General"}], "next": None})
            else:
                assert page["query"] == "资料" and page["limit"] == 25
                assert page["cursor"] in (None, [456, 99, 42, 1])
                if page["cursor"]:
                    reply(number, {"topics": [{"id": 7, "title": "旧资料"}], "next": None})
                else:
                    reply(number, {"topics": [{"id": 42, "title": "资料"}], "next": [456, 99, 42, 1]})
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
    elif op == "send_prepare":
        job = args["job"]
        assert args["ticket"].startswith(epoch)
        key = {"ticket": args["ticket"], "operation_id": job["operation_id"]}
        ticket_file = root / args["ticket"]
        save("prepared", False)
        if mode == "exit_prepared":
            sys.exit(9)
        if mode == "cancel_prepare":
            active = number
            continue
        reply(number, True)
    elif op == "send_status":
        path = root / args["ticket"]
        record = json.loads(path.read_text()) if path.exists() else dict(args, state="absent", started=False)
        if mode == "wrong_ticket":
            record["ticket"] = "0" * 64
        reply(number, record)
    elif op == "send_ack":
        (root / args["ticket"]).unlink(missing_ok=True)
        if mode == "exit_ack" and first:
            sys.exit(9)
        reply(number, True)
    elif op == "send":
        assert args == key and job is not None
        args, job = job, None
        if mode == "exit_preflight":
            sys.exit(9)
        if mode == "missing_record":
            ticket_file.unlink()
            sys.exit(9)
        save("armed", True)
        if mode == "global_flood":
            print(json.dumps({"ok": False, "error": "flood_wait"}), flush=True)
            sys.exit(1)
        if mode.startswith("error_"):
            code = mode.removeprefix("error_")
            finish(code, started=code not in {
                "send_not_sent", "send_cancelled", "channel_private", "missing_file",
            })
            continue
        if mode == "scope" and log.read_text().splitlines().count("send") == 1:
            assert args["source_scope"] == {"id": 41, "forum": True}
            assert args["topic"] is None
            finish("send_not_sent", started=False)
            continue
        if mode == "scope":
            assert "source_scope" not in args
        if mode == "missing_receipt":
            finish({})
            continue
        if mode in ("stop_send", "cancel_success"):
            active = number
            reply(number, {"message_id": 9, "bytes": 1, "total": 4}, "progress")
            continue
        if mode == "late_receipt":
            import time

            reply(number, {"message_id": 9, "bytes": 1, "total": 4}, "progress")
            sys.stdin.buffer.read()
            time.sleep(3.2)  # Longer than the ordinary failed-pipe grace.
            save("result", True, ids=[47])
            sys.exit(0)
        if mode == "uncertain":
            sys.exit(9)
        if mode == "exit_result":
            save("result", True, ids=[47])
            sys.exit(9)
        if mode == "exit_rejected":
            save("error", True, error="send_rejected")
            sys.exit(9)
        if mode == "refused":
            finish("send_rejected")
        elif mode == "slow" and log.read_text().splitlines().count("send") == 1:
            finish("flood_wait")
        elif mode == "partial":
            finish({"ids": [47, None]})
        else:
            finish({"ids": [47]})
    else:
        raise ValueError("unknown operation")
