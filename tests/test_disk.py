import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request

import pytest

from app import create_app
from app.store import Payload, Store, WRITE_CHUNK, BadRequest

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


BIG_DISK = 1 << 20  # 1 MiB, room for ranges far longer than the 64 KiB buffer


@pytest.fixture()
def big_cfg(tmp_path):
    return {
        "disk_bytes": BIG_DISK,
        "disk_path": str(tmp_path / "big.img"),
        "db_path": str(tmp_path / "big.db"),
    }


@pytest.fixture()
def big_store(big_cfg):
    return Store(big_cfg)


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


# ------------------------------------------------- text + pad_byte semantics
def test_text_is_utf8_and_tail_filled_with_pad_byte(store):
    store.acquire("A", 0, 100, "a1")
    # Multibyte UTF-8: "恢复" is 6 bytes; pad 0x00 (zero is allowed) fills 14.
    out = store.write(
        1, 0, 20, {"text": "恢复", "pad_byte": 0}, "w-zero"
    )
    assert out["status"] == "written"
    data = bytes.fromhex(store.dump(0, 20)["hex"])
    assert data[:6] == "恢复".encode("utf-8")
    assert data[6:] == b"\x00" * 14

    # Non-zero pad byte on a different range.
    store.write(1, 20, 40, {"text": "abc", "pad_byte": 0xAB}, "w-nz")
    data = bytes.fromhex(store.dump(20, 40)["hex"])
    assert data[:3] == b"abc"
    assert data[3:] == bytes([0xAB]) * 17


def test_text_filling_the_range_exactly_needs_no_pad(store):
    store.acquire("A", 0, 100, "a1")
    out = store.write(1, 0, 4, {"text": "abcd"}, "w-exact")
    assert out["status"] == "written"
    assert store.dump(0, 4)["hex"] == b"abcd".hex()


def test_short_text_without_pad_is_rejected_and_writes_nothing(store):
    store.acquire("A", 0, 100, "a1")
    with pytest.raises(BadRequest):
        store.write(1, 0, 10, {"text": "ab"}, "w-short")
    assert store.dump(0, 10)["hex"] == "00" * 10


def test_oversized_text_and_bad_pad_byte_are_rejected(store):
    store.acquire("A", 0, 100, "a1")
    with pytest.raises(BadRequest):
        store.write(1, 0, 3, {"text": "abcd"}, "w-long")
    with pytest.raises(BadRequest):
        store.write(1, 0, 8, {"text": "ab", "pad_byte": 256}, "w-pad-hi")
    with pytest.raises(BadRequest):
        store.write(1, 0, 8, {"text": "ab", "pad_byte": -1}, "w-pad-lo")
    with pytest.raises(BadRequest):
        store.write(1, 0, 8, {"text": "ab", "pad_byte": True}, "w-pad-bool")
    assert store.dump(0, 8)["hex"] == "00" * 8


def test_long_padded_write_streams_with_a_fixed_buffer(big_store):
    big = 300_000  # far longer than WRITE_CHUNK (64 KiB)
    store = big_store
    store.acquire("A", 0, big, "a1")
    descriptor = store._payload(0, big, {"text": "HEAD", "pad_byte": 0x5A})
    assert descriptor.kind == "padded"
    # The pad tail must never be materialised: every emitted chunk is bounded.
    seen = []
    total = 0
    for chunk in descriptor.chunks():
        seen.append(len(chunk))
        assert len(chunk) <= WRITE_CHUNK
        total += len(chunk)
    assert total == big
    assert max(seen) <= WRITE_CHUNK

    out = store.write(1, 0, big, {"text": "HEAD", "pad_byte": 0x5A}, "w-big")
    assert out["status"] == "written"
    head = bytes.fromhex(store.dump(0, 4)["hex"])
    assert head == b"HEAD"
    mid = bytes.fromhex(store.dump(big // 2, big // 2 + 16)["hex"])
    assert mid == bytes([0x5A]) * 16
    tail = bytes.fromhex(store.dump(big - 8, big)["hex"])
    assert tail == bytes([0x5A]) * 8
    assert os.path.getsize(store.disk_path) == store.disk_bytes


def test_legacy_blob_payload_streams_through_the_same_fixed_buffer():
    legacy = Payload(kind="bytes", lo=0, hi=WRITE_CHUNK * 3 + 7,
                     data=b"\x7f" * (WRITE_CHUNK * 3 + 7))
    sizes = [len(c) for c in legacy.chunks()]
    assert max(sizes) <= WRITE_CHUNK
    assert sum(sizes) == WRITE_CHUNK * 3 + 7


# ------------------------------------------------- compact holds and restart
def test_padded_hold_stores_only_the_text(big_store):
    big = 200_000
    store = big_store
    store.acquire("A", 0, big, "a1")
    held = store.hold(
        1, 0, big, {"text": "短正文", "pad_byte": 0x33}, "hold-big"
    )
    assert held["status"] == "held"
    # Nothing touched the disk while parked.
    assert store.dump(0, 16)["hex"] == "00" * 16
    summary = store.held()["held"][0]
    assert summary["request_id"] == "hold-big"
    assert summary["pad_byte"] == 0x33
    # Stored body grows only with the actual text, not the padded range.
    assert summary["stored_bytes"] == len("短正文".encode("utf-8"))

    with sqlite3.connect(store.db_path) as conn:
        row = conn.execute(
            "SELECT payload, pad_byte FROM holds WHERE request_id='hold-big'"
        ).fetchone()
    assert row[0] == "短正文".encode("utf-8")
    assert row[1] == 0x33

    out = store.continue_hold("hold-big")
    assert out["status"] == "written"
    data = bytes.fromhex(store.dump(0, big)["hex"])
    assert data[: len("短正文".encode("utf-8"))] == "短正文".encode("utf-8")
    assert data[len("短正文".encode("utf-8")) :] == bytes([0x33]) * (
        big - len("短正文".encode("utf-8"))
    )


def test_compact_padded_hold_survives_restart_and_resumes(big_cfg):
    big = 250_000
    first = Store(big_cfg)
    first.acquire("A", 0, big, "a1")
    first.hold(1, 0, big, {"text": "RESTART", "pad_byte": 0x0D}, "hold-r")

    reopened = Store(big_cfg)
    summary = reopened.held()["held"][0]
    assert summary["stored_bytes"] == len(b"RESTART")
    assert summary["pad_byte"] == 0x0D
    out = reopened.continue_hold("hold-r")
    assert out["status"] == "written"
    data = bytes.fromhex(reopened.dump(0, big)["hex"])
    assert data[:7] == b"RESTART"
    assert data[7:] == bytes([0x0D]) * (big - 7)
    # Continuing again replays the cached receipt, same request id and status.
    again = reopened.continue_hold("hold-r")
    assert again["replayed"] is True and again["status"] == "written"


# ------------------------------------------------- legacy expanded hold rows
def _seed_legacy_store(cfg, range_hi, expanded_body, request_id="legacy-hold"):
    """Create a database in the pre-streaming holds schema."""
    disk_path = cfg["disk_path"]
    with open(disk_path, "wb") as fh:
        fh.truncate(cfg["disk_bytes"])
    conn = sqlite3.connect(cfg["db_path"])
    try:
        now = time.time()
        conn.execute(
            "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        conn.execute(
            "INSERT INTO meta(key, value) VALUES('disk_bytes', ?)",
            (str(cfg["disk_bytes"]),),
        )
        conn.execute(
            "CREATE TABLE leases (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "client_id TEXT NOT NULL, base_lo INTEGER NOT NULL, "
            "base_hi INTEGER NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL, "
            "status TEXT NOT NULL, seq INTEGER NOT NULL, born_seq INTEGER NOT NULL, "
            "created_at REAL NOT NULL)"
        )
        conn.execute(
            "INSERT INTO leases VALUES(1,'A',0,?,0,?,'active',1,1,?)",
            (range_hi, range_hi, now),
        )
        conn.execute(
            "CREATE TABLE holds (request_id TEXT PRIMARY KEY, lease_id INTEGER, "
            "lo INTEGER, hi INTEGER, payload BLOB NOT NULL, result TEXT, "
            "created_at REAL NOT NULL)"
        )
        conn.execute(
            "INSERT INTO holds VALUES(?,1,0,?,?,NULL,?)",
            (request_id, range_hi, expanded_body, now),
        )
        # Tables the modern code may read while serving the resumed hold.
        conn.execute(
            "CREATE TABLE handoffs (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "seq INTEGER, request_id TEXT UNIQUE, donor_lease INTEGER, "
            "new_lease INTEGER, donor_client TEXT, to_client TEXT, "
            "split INTEGER, lo INTEGER, hi INTEGER, result TEXT, created_at REAL)"
        )
        conn.execute(
            "CREATE TABLE write_ops (request_id TEXT PRIMARY KEY, lease_id INTEGER, "
            "lo INTEGER, hi INTEGER, result TEXT NOT NULL, created_at REAL NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE lease_requests (request_id TEXT PRIMARY KEY, "
            "client_id TEXT NOT NULL, lo INTEGER, hi INTEGER, lease_id INTEGER, "
            "result TEXT NOT NULL, created_at REAL NOT NULL)"
        )
        conn.commit()
    finally:
        conn.close()


def test_legacy_expanded_hold_resumes_with_fixed_buffer(big_cfg):
    length = WRITE_CHUNK * 2 + 123
    body = bytes((i * 7 + 3) % 256 for i in range(length))
    _seed_legacy_store(big_cfg, length, body)

    store = Store(big_cfg)  # migration adds holds.pad_byte, rows untouched
    summary = store.held()["held"][0]
    assert summary["pad_byte"] is None
    assert summary["stored_bytes"] == length
    out = store.continue_hold("legacy-hold")
    assert out["status"] == "written"
    assert bytes.fromhex(store.dump(0, length)["hex"]) == body
    assert os.path.getsize(store.disk_path) == store.disk_bytes


def test_legacy_expanded_hold_is_returned_after_handoff_unchanged(cfg):
    length = 500
    body = b"\x11" * length
    _seed_legacy_store(cfg, length, body)
    store = Store(cfg)
    store.handoff(1, "B", 250, "h1")

    out = store.continue_hold("legacy-hold")
    assert out["status"] == "returned"
    # The whole write returned: not one byte of the parked body landed.
    assert store.dump(0, length)["hex"] == "00" * length
    # Replaying returns the cached receipt, still without writing.
    again = store.continue_hold("legacy-hold")
    assert again["replayed"] is True and again["status"] == "returned"
    assert store.dump(0, length)["hex"] == "00" * length


# ------------------------------------------------- HTTP surface for padding
def test_http_text_pad_write_and_hold(client):
    lid = client.post(
        "/api/leases",
        json={"client_id": "A", "lo": 0, "hi": 1000, "request_id": "r1"},
    ).get_json()["lease"]["lease_id"]

    w = client.post(
        "/api/writes",
        json={"lo": 0, "hi": 16, "text": "恢复", "pad_byte": 0,
              "request_id": "wp1"},
        headers={"X-Lease-Id": str(lid)},
    )
    assert w.status_code == 200 and w.get_json()["status"] == "written"
    raw = client.get("/api/disk?lo=0&hi=16").get_json()
    data = bytes.fromhex(raw["hex"])
    assert data[:6] == "恢复".encode("utf-8")
    assert data[6:] == b"\x00" * 10

    held = client.post(
        "/api/holds",
        json={"lo": 100, "hi": 300, "text": "PARK", "pad_byte": 255,
              "request_id": "hp1"},
        headers={"X-Lease-Id": str(lid)},
    ).get_json()
    assert held["status"] == "held"
    listing = client.get("/api/holds").get_json()["held"][0]
    assert listing["pad_byte"] == 255
    assert listing["stored_bytes"] == len(b"PARK")

    done = client.post("/api/holds/hp1/continue").get_json()
    assert done["status"] == "written"
    raw = client.get("/api/disk?lo=100&hi=300").get_json()
    data = bytes.fromhex(raw["hex"])
    assert data[:4] == b"PARK" and data[4:] == b"\xff" * 196


def test_http_padded_hold_returns_entirely_after_handoff(client):
    lid = client.post(
        "/api/leases",
        json={"client_id": "A", "lo": 0, "hi": 1000, "request_id": "r1"},
    ).get_json()["lease"]["lease_id"]
    client.post(
        "/api/holds",
        json={"lo": 600, "hi": 800, "text": "X", "pad_byte": 9,
              "request_id": "hp2"},
        headers={"X-Lease-Id": str(lid)},
    )
    client.post(
        f"/api/leases/{lid}/handoff",
        json={"to_client": "B", "split": 700, "request_id": "h1"},
    )
    out = client.post("/api/holds/hp2/continue").get_json()
    assert out["status"] == "returned"
    # Even the head half, which A still owns, is untouched: all-or-nothing.
    assert client.get("/api/disk?lo=600&hi=800").get_json()["hex"] == "00" * 200
