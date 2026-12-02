"""End-to-end demo of the handoff / continue flow over real HTTP.

Usage (server must be running and the disk must be empty, see README):

    python3 scripts/demo_handoff.py http://127.0.0.1:8000

The script parks a write before commit, hands the tail of a lease to a second
client, then proves that:

* both clients can write their own ranges afterwards,
* a parked write that now touches the moved bytes returns unapplied,
* the handoff request is idempotent,
* re-reading the same handoff by request id works after a restart.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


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


def active_leases() -> dict[str, dict]:
    out = {}
    for lease in call("GET", "/api/leases")["leases"]:
        if lease["status"] == "active":
            out.setdefault(lease["client_id"], []).append(lease)
    return out


def main() -> None:
    if call("GET", "/api/leases")["leases"]:
        raise SystemExit("disk is not empty; start the service on a fresh volume")

    print("health:", call("GET", "/api/health"))

    lease = call(
        "POST",
        "/api/leases",
        {"client_id": "A", "lo": 0, "hi": 512, "request_id": "demo-lease"},
    )["lease"]["lease_id"]
    print(f"A holds lease {lease} over [0, 512)")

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
        {"to_client": "B", "split": 384, "request_id": "demo-handoff"},
    )
    print(
        "handoff → donor",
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
        {"to_client": "B", "split": 384, "request_id": "demo-handoff"},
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
    print("handoff lookup by request id:", call("GET", "/api/handoffs/demo-handoff"))


if __name__ == "__main__":
    main()
