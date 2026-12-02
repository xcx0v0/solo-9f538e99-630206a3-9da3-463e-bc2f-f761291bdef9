import json
import os
import threading
import urllib.error
import urllib.request

import pytest

from app import create_app
from app.store import Store

DISK = 4096


@pytest.fixture()
def cfg(tmp_path):
    return {
        "disk_bytes": DISK,
        "disk_path": str(tmp_path / "disk.img"),
        "db_path": str(tmp_path / "state.db"),
    }


@pytest.fixture()
def store(cfg):
    return Store(cfg)


@pytest.fixture()
def client(cfg):
    app = create_app(Store(cfg))
    app.config.update(TESTING=True)
    return app.test_client()


def write_payload(lo, hi, byte=0x41):
    return {"data_hex": (bytes([byte]) * (hi - lo)).hex()}


def h(writes):
    """Hex helper for a uniform byte pattern."""
    return {"data_hex": writes}


# ---------------------------------------------------------------- store level
def test_acquire_is_exclusive_and_replays(store):
    first = store.acquire("A", 0, 1000, "r1")
    assert first["lease"]["lease_id"] == 1
    again = store.acquire("A", 0, 1000, "r1")
    assert again["replayed"] is True and again["lease"]["lease_id"] == 1
    # A re-request for an overlapping range is refused, not silently replayed
    # under a new id (unless the request id matches).
    with pytest.raises(Exception):
        store.acquire("B", 500, 1500, "r2")
    # Touching ranges are fine.
    store.acquire("B", 1000, 2000, "r3")


def test_write_requires_covering_lease(store):
    store.acquire("A", 100, 400, "a1")
    ok = store.write(1, 100, 200, h("00" * 100), "w1")
    assert ok["status"] == "written"
    bad = store.write(1, 90, 200, h("00" * 110), "w2")
    assert bad["status"] == "rejected"
    # Rejection wrote nothing.
    assert store.dump(90, 200)["hex"] == "00" * 110


def test_handoff_splits_and_both_ranges_apply(store):
    store.acquire("A", 0, 1000, "a1")
    result = store.handoff(1, "B", 800, "ho1")
    assert result["donor_lease"]["lease_id"] == 1
    assert (result["donor_lease"]["lo"], result["donor_lease"]["hi"]) == (0, 800)
    assert result["new_lease"]["lease_id"] == 2
    assert (result["new_lease"]["lo"], result["new_lease"]["hi"]) == (800, 1000)
    assert result["range"] == [800, 1000]

    head = store.write(1, 700, 800, h("".join(["%02x" % 0x48] * 100)), "w-head")
    assert head["status"] == "written"
    tail = store.write(2, 800, 900, h("".join(["%02x" % 0x54] * 100)), "w-tail")
    assert tail["status"] == "written"

    # Donor may not touch the moved bytes any more.
    poach = store.write(1, 799, 801, h("00" * 2), "w-poach")
    assert poach["status"] == "rejected"
    # And the recipient cannot touch the head.
    back = store.write(2, 799, 801, h("00" * 2), "w-back")
    assert back["status"] == "rejected"

    assert store.dump(700, 800)["hex"] == "48" * 100
    assert store.dump(800, 900)["hex"] == "54" * 100


def test_handoff_request_id_is_idempotent(store):
    store.acquire("A", 0, 1000, "a1")
    one = store.handoff(1, "B", 500, "ho1")
    two = store.handoff(1, "B", 500, "ho1")
    assert two["replayed"] is True
    assert two["new_lease"]["lease_id"] == one["new_lease"]["lease_id"]
    # A different request may split the donor's remaining head again; the
    # donor keeps its original lease id each time.
    three = store.handoff(1, "C", 200, "ho2")
    assert three["donor_lease"]["lease_id"] == 1
    assert (three["donor_lease"]["lo"], three["donor_lease"]["hi"]) == (0, 200)
    assert three["new_lease"]["client_id"] == "C"
    # Even after a later cut, the first handoff still answers with its own
    # original ranges, not the donor's current extent.
    replay_after = store.handoff(1, "B", 500, "ho1")
    assert replay_after["donor_lease"]["lo"] == 0
    assert replay_after["donor_lease"]["hi"] == 500


def test_history_replays_lease_map_at_each_boundary(store):
    store.acquire("A", 0, 400, "a1")            # seq 1: A [0,400)
    store.handoff(1, "B", 300, "h1")            # seq 2: A [0,300), B [300,400)
    store.handoff(1, "B", 200, "h2")            # seq 3: A [0,200), B[200,400)
    now = store.history()
    assert [(l["lease_id"], l["lo"], l["hi"]) for l in now["leases"]] == [
        (1, 0, 200),
        (2, 300, 400),
        (3, 200, 300),
    ]
    at_one = store.history(1)
    assert [(l["lease_id"], l["lo"], l["hi"]) for l in at_one["leases"]] == [
        (1, 0, 400)
    ]
    at_two = store.history(2)
    assert [(l["lease_id"], l["lo"], l["hi"]) for l in at_two["leases"]] == [
        (1, 0, 300),
        (2, 300, 400),
    ]


def test_repeated_handoff_then_donor_keeps_writing_head(store):
    store.acquire("A", 0, 900, "a1")
    store.handoff(1, "B", 700, "h1")   # A: [0,700), B: [700,900)
    store.handoff(1, "B", 400, "h2")   # A: [0,400), B: [400,700) and [700,900)
    assert store.write(1, 300, 400, h("41" * 100), "w1")["status"] == "written"
    assert store.write(1, 400, 500, h("41" * 100), "w2")["status"] == "rejected"
    # B's first tail lease (id 2) covers [700, 900); the second (id 3) covers
    # [400, 700).  Each write must name the lease that owns its range.
    assert store.write(3, 400, 500, h("42" * 100), "w3")["status"] == "written"
    assert store.write(2, 800, 900, h("43" * 100), "w4")["status"] == "written"


def test_held_write_blocks_until_continued_and_can_be_returned(store):
    store.acquire("A", 0, 1000, "a1")
    held = store.hold(1, 600, 700, h("58" * 100), "hw1")
    assert held["status"] == "held"
    assert store.dump(600, 700)["hex"] == "00" * 100
    # Other work proceeds while it is parked.
    store.handoff(1, "B", 650, "ho1")
    assert store.write(1, 500, 600, h("59" * 100), "w-other")["status"] == "written"
    assert store.write(2, 650, 700, h("5a" * 50), "w-recipient")["status"] == "written"
    outcome = store.continue_hold("hw1")
    assert outcome["status"] == "returned"
    # Nothing from the returned write landed.
    assert store.dump(600, 650)["hex"] == "00" * 50
    assert store.dump(650, 700)["hex"] == "5a" * 50


def test_held_write_commits_when_untouched(store):
    store.acquire("A", 0, 1000, "a1")
    store.hold(1, 100, 200, h("31" * 100), "hw")
    store.handoff(1, "B", 900, "ho")   # moved [900,1000), far from hold
    out = store.continue_hold("hw")
    assert out["status"] == "written"
    assert store.dump(100, 200)["hex"] == "31" * 100


def test_held_write_continue_is_idempotent(store):
    store.acquire("A", 0, 1000, "a1")
    store.hold(1, 0, 10, h("01" * 10), "hw")
    first = store.continue_hold("hw")
    second = store.continue_hold("hw")
    assert first["status"] == "written"
    assert second["replayed"] is True
    assert second["status"] == "written"


def test_superseded_donor_can_still_write_head_after_hold_race(store):
    store.acquire("A", 0, 1000, "a1")
    # write parked in head, handoff splits below it later
    store.hold(1, 100, 200, h("11" * 100), "hw")
    store.handoff(1, "B", 500, "ho")
    assert store.continue_hold("hw")["status"] == "written"


def test_durable_across_restart(cfg):
    store = Store(cfg)
    store.acquire("A", 0, 1000, "a1")
    store.write(1, 0, 10, h("ab" * 10), "w1")
    store.handoff(1, "B", 800, "ho1")
    store.hold(1, 100, 110, h("cd" * 10), "hw1")

    reopened = Store(cfg)
    assert reopened.handoff_result("ho1")["replayed"] is True
    assert reopened.read(2, 800, 810)["data_hex"] == "00" * 10
    assert reopened.read(1, 0, 10)["data_hex"] == "ab" * 10
    assert reopened.held()["held"][0]["request_id"] == "hw1"
    # A replayed lease acquisition survives a restart too.
    replay = reopened.acquire("A", 0, 1000, "a1")
    assert replay["replayed"] is True and replay["lease"]["lease_id"] == 1
    # Continue the held write after restart: it still fits, so it commits.
    assert reopened.continue_hold("hw1")["status"] == "written"


def test_write_request_id_idempotent(store):
    store.acquire("A", 0, 100, "a1")
    one = store.write(1, 0, 10, h("ee" * 10), "w1")
    two = store.write(1, 0, 10, h("ff" * 10), "w1")
    assert one["status"] == "written"
    assert two["replayed"] is True
    assert store.dump(0, 10)["hex"] == "ee" * 10


def test_concurrent_writers_never_overlap(store):
    store.acquire("A", 0, DISK, "a1")
    errors = []

    def worker(offset):
        try:
            for i in range(20):
                store.write(
                    1,
                    offset,
                    offset + 16,
                    h("%02x" % (offset % 251) * 16),
                    f"w-{offset}-{i}",
                )
        except Exception as exc:  # pragma: no cover - only on failure
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i * 16,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    for i in range(20):
        assert store.dump(i * 16, i * 16 + 16)["hex"] == (
            "%02x" % ((i * 16) % 251)
        ) * 16


# ---------------------------------------------------------------- HTTP level
def test_http_flow(client):
    a = client.post(
        "/api/leases",
        json={"client_id": "A", "lo": 0, "hi": 1000, "request_id": "r1"},
    )
    assert a.status_code == 201
    lease = a.get_json()["lease"]["lease_id"]

    w = client.post(
        "/api/writes",
        json={"lo": 0, "hi": 4, "data_hex": "dedeface", "request_id": "wr1"},
        headers={"X-Lease-Id": str(lease), "X-Request-Id": "wr1"},
    )
    assert w.status_code == 200 and w.get_json()["status"] == "written"
    rd = client.get(f"/api/leases/{lease}/read?lo=0&hi=4")
    assert rd.get_json()["data_hex"] == "dedeface"

    ho = client.post(
        f"/api/leases/{lease}/handoff",
        json={"to_client": "B", "split": 600, "request_id": "h1"},
    )
    assert ho.status_code == 201
    assert ho.get_json()["new_lease"]["lo"] == 600
    again = client.post(
        f"/api/leases/{lease}/handoff",
        json={"to_client": "B", "split": 600, "request_id": "h1"},
    )
    assert again.status_code == 200 and again.get_json()["replayed"] is True

    status = client.get("/api/status").get_json()
    assert status["active_span"] == [0, 1000]
    assert len(status["handoffs"]) == 1


def test_http_hold_continue(client):
    lease = client.post(
        "/api/leases",
        json={"client_id": "A", "lo": 0, "hi": 1000, "request_id": "r1"},
    ).get_json()["lease"]["lease_id"]
    held = client.post(
        "/api/holds",
        json={"lo": 800, "hi": 900, "data_hex": "00" * 100, "request_id": "hw"},
        headers={"X-Lease-Id": str(lease)},
    )
    assert held.get_json()["status"] == "held"
    client.post(
        f"/api/leases/{lease}/handoff",
        json={"to_client": "B", "split": 850, "request_id": "h1"},
    )
    out = client.post("/api/holds/hw/continue").get_json()
    assert out["status"] == "returned"
    assert client.get("/api/disk?lo=800&hi=900").get_json()["hex"] == "00" * 100


def test_http_validation_errors(client):
    bad = client.post(
        "/api/leases", json={"client_id": "A", "lo": 0, "hi": 10}
    )
    assert bad.status_code == 400
    too_big = client.post(
        "/api/leases",
        json={"client_id": "A", "lo": 0, "hi": DISK + 1, "request_id": "x"},
    )
    assert too_big.status_code == 400
    missing = client.get("/api/leases/999/read?lo=0&hi=1")
    assert missing.status_code == 404
