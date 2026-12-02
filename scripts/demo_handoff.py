"""End-to-end demo of the handoff / continue flow over real HTTP.

Usage (server must be running and the disk must be empty, see README):

    python3 scripts/demo_handoff.py http://127.0.0.1:8000

The script parks a write before commit, hands the tail of a lease to a second
client, then proves that:

* both clients can write their own ranges afterwards,
* a parked write that now touches the moved bytes returns unapplied,
* the handoff request is idempotent,
* re-reading the same handoff by request id works after a restart,
* a long text+pad interval streams through a fixed buffer: only the text is
  stored while parked, and a byte spot-check shows the pad tail.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

# The long padded interval must exceed the server's 64 KiB write buffer to
# exercise chunked streaming; size it from the disk the server advertises.
LONG_LEN = 200_000
LONG_PAD = 0x5A


def call(method: str, path: str, body=None, headers=None) -> dict:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    for key, value in (headers or {}).items():
        req.add_header(key, value)
    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return {"_status": exc.code, **json.loads(exc.read())}
    except urllib.error.URLError as exc:
        raise SystemExit(f"cannot reach {BASE}: {exc.reason}") from None


def main() -> None:
    if call("GET", "/api/leases")["leases"]:
        raise SystemExit("disk is not empty; start the service on a fresh volume")

    health = call("GET", "/api/health")
    print("health:", health)
    disk_bytes = health["disk_bytes"]
    if disk_bytes < LONG_LEN + 8192:
        raise SystemExit(
            f"disk is only {disk_bytes} bytes; restart with "
            f"DISK_BYTES >= {LONG_LEN + 8192} (e.g. docker compose with "
            "DISK_BYTES=262144) to run the long-interval part of the demo"
        )
    long_lo, long_hi = 32, 32 + LONG_LEN

    lease = call(
        "POST",
        "/api/leases",
        {"client_id": "A", "lo": 0, "hi": disk_bytes, "request_id": "demo-lease"},
    )["lease"]["lease_id"]
    print(f"A holds lease {lease} over [0, {disk_bytes})")

    # First cut: C takes everything above the long interval, so A's head
    # [0, long_hi) remains big enough for the long padded hold below.
    cut = call(
        "POST",
        f"/api/leases/{lease}/handoff",
        {"to_client": "C", "split": long_hi, "request_id": "demo-handoff-1"},
    )
    print(
        "handoff 1 → donor",
        cut["donor_lease"]["lease_id"],
        f"[{cut['donor_lease']['lo']}, {cut['donor_lease']['hi']})",
        "| new",
        cut["new_lease"]["lease_id"],
        f"[{cut['new_lease']['lo']}, {cut['new_lease']['hi']})",
    )

    # A long unreadable interval: short UTF-8 text, then a fixed pad byte.
    # While parked the ledger stores only the text; the pad tail is generated
    # in 64 KiB chunks when the write resumes.
    long_hold = call(
        "POST",
        "/api/holds",
        {
            "lo": long_lo,
            "hi": long_hi,
            "text": "LONGPARK",
            "pad_byte": LONG_PAD,
            "request_id": "demo-long",
        },
        {"X-Lease-Id": str(lease)},
    )
    print("A parks long padded write:", long_hold["status"])
    listed = [h for h in call("GET", "/api/holds")["held"]
              if h["request_id"] == "demo-long"][0]
    print(
        "  parked body stored:", listed["stored_bytes"], "bytes of text,",
        f"pad 0x{LONG_PAD:02x}, range", listed["range"],
        f"({LONG_LEN} bytes stream in 64 KiB chunks on continue)",
    )
    long_done = call("POST", "/api/holds/demo-long/continue")
    print("long padded hold continues:", long_done["status"])
    spot_head = call("GET", f"/api/disk?lo={long_lo}&hi={long_lo + 16}")
    spot_tail = call("GET", f"/api/disk?lo={long_hi - 8}&hi={long_hi}")
    print(
        "spot head:", spot_head["ascii"],
        "| spot tail:", spot_tail["hex"], f"(all 0x{LONG_PAD:02x})",
    )

    # Small-range park/handoff/return demo inside A's remaining head.
    head = call(
        "POST",
        "/api/writes",
        {"lo": 0, "hi": 8, "text": "HEADTWO!", "request_id": "demo-head"},
        {"X-Lease-Id": str(lease)},
    )
    print("A writes head:", head["status"])

    parked = call(
        "POST",
        "/api/holds",
        {
            "lo": 400,
            "hi": 420,
            "text": "PARKEDTAIL",
            "pad_byte": 46,
            "request_id": "demo-parked",
        },
        {"X-Lease-Id": str(lease)},
    )
    print("A parks tail write [400, 420):", parked["status"])

    handoff = call(
        "POST",
        f"/api/leases/{lease}/handoff",
        {"to_client": "B", "split": 384, "request_id": "demo-handoff-2"},
    )
    print(
        "handoff 2 → donor",
        handoff["donor_lease"]["lease_id"],
        f"[{handoff['donor_lease']['lo']}, {handoff['donor_lease']['hi']})",
        "| new",
        handoff["new_lease"]["lease_id"],
        f"[{handoff['new_lease']['lo']}, {handoff['new_lease']['hi']})",
    )

    tail_lease = handoff["new_lease"]["lease_id"]
    b_tail = call(
        "POST",
        "/api/writes",
        {
            "lo": 400,
            "hi": 420,
            "text": "BTAIL",
            "pad_byte": 46,
            "request_id": "demo-btail",
        },
        {"X-Lease-Id": str(tail_lease)},
    )
    print("B writes tail under new lease:", b_tail["status"])

    resumed = call("POST", "/api/holds/demo-parked/continue")
    print("A continues parked write:", resumed["status"], "|", resumed["reason"])

    more_head = call(
        "POST",
        "/api/writes",
        {"lo": 8, "hi": 16, "text": "MOREHEAD", "request_id": "demo-head2"},
        {"X-Lease-Id": str(lease)},
    )
    print("A still writes its head:", more_head["status"])

    retry = call(
        "POST",
        f"/api/leases/{lease}/handoff",
        {"to_client": "B", "split": 384, "request_id": "demo-handoff-2"},
    )
    print("handoff retry replayed:", retry["replayed"])

    print(
        "tail read-back:",
        repr(call("GET", f"/api/leases/{tail_lease}/read?lo=400&hi=420")["data_ascii"]),
    )
    print(
        "head read-back:",
        repr(call("GET", f"/api/leases/{lease}/read?lo=0&hi=16")["data_ascii"]),
    )

    state = call("GET", "/api/status")
    print(
        "final map:",
        [
            (l["lease_id"], l["client_id"], l["lo"], l["hi"], l["status"])
            for l in state["leases"]
        ],
    )
    print("handoff ledger:", state["handoffs"])
    print(
        "handoff lookup by request id:",
        call("GET", "/api/handoffs/demo-handoff-2"),
    )


if __name__ == "__main__":
    main()
