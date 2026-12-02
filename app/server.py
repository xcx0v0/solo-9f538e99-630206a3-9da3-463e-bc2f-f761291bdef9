"""HTTP surface for the twin-recovery disk service.

Stateless Flask routes; every durable fact lives in :class:`app.store.Store`.
Clients identify themselves with ``X-Client-Id``, writes name their lock with
``X-Lease-Id`` and every mutating call carries ``X-Request-Id`` so retries are
answered from the ledger instead of running twice.
"""

from __future__ import annotations

import os
import sys
from typing import Any

from flask import Flask, jsonify, render_template, request

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:  # pragma: no cover - import path fix for `python app`
    sys.path.insert(0, _ROOT)

from app.store import (  # noqa: E402
    BadRequest,
    Store,
    StoreError,
)

DISK_BYTES_DEFAULT = 8192


def _config() -> dict[str, Any]:
    data_dir = os.environ.get("DATA_DIR", os.path.join(_ROOT, "data"))
    return {
        "disk_bytes": int(os.environ.get("DISK_BYTES", DISK_BYTES_DEFAULT)),
        "disk_path": os.environ.get(
            "DISK_PATH", os.path.join(data_dir, "disk.img")
        ),
        "db_path": os.environ.get("DB_PATH", os.path.join(data_dir, "state.db")),
    }


def create_app(store: Store | None = None) -> Flask:
    app = Flask(__name__, template_folder="templates", static_folder="static")
    app.config["STORE"] = store or Store(_config())
    app.json.sort_keys = False

    def st() -> Store:
        return app.config["STORE"]

    def body() -> dict[str, Any]:
        data = request.get_json(silent=False)
        if data is None:
            return {}
        if not isinstance(data, dict):
            raise BadRequest("request body must be a JSON object")
        return data

    def client_id(data: dict[str, Any]) -> str:
        value = request.headers.get("X-Client-Id") or data.get("client_id")
        if not value:
            raise BadRequest("client_id is required (X-Client-Id header)")
        return str(value)

    def lease_id(data: dict[str, Any]) -> int:
        raw = request.headers.get("X-Lease-Id")
        if raw is None:
            raw = data.get("lease_id")
        if raw is None:
            raise BadRequest("lease_id is required (X-Lease-Id header)")
        return _as_int(raw, "lease_id")

    def request_id(data: dict[str, Any]) -> str:
        raw = request.headers.get("X-Request-Id") or data.get("request_id")
        if not raw:
            raise BadRequest("request_id is required (X-Request-Id header)")
        return str(raw)

    @app.errorhandler(StoreError)
    def on_store_error(exc: StoreError):  # type: ignore[no-untyped-def]
        return jsonify(exc.to_dict()), exc.status

    # ------------------------------------------------------------------ pages
    @app.get("/")
    def index():  # type: ignore[no-untyped-def]
        return render_template("index.html", disk_bytes=st().disk_bytes)

    @app.get("/api/health")
    def health():  # type: ignore[no-untyped-def]
        return jsonify({"ok": True, "disk_bytes": st().disk_bytes})

    @app.get("/api/status")
    def status():  # type: ignore[no-untyped-def]
        return jsonify(st().status())

    @app.get("/api/history")
    def history():  # type: ignore[no-untyped-def]
        raw = request.args.get("seq")
        seq = None if raw is None else _as_int(raw, "seq")
        return jsonify(st().history(seq))

    @app.get("/api/disk")
    def disk():  # type: ignore[no-untyped-def]
        lo = _as_int(request.args.get("lo", "0"), "lo")
        hi = _as_int(request.args.get("hi", str(st().disk_bytes)), "hi")
        return jsonify(st().dump(lo, hi))

    # ----------------------------------------------------------------- leases
    @app.post("/api/leases")
    def acquire_lease():  # type: ignore[no-untyped-def]
        data = body()
        result = st().acquire(
            client_id(data),
            _as_int(data.get("lo"), "lo"),
            _as_int(data.get("hi"), "hi"),
            request_id(data),
        )
        return jsonify(result), 200 if result["replayed"] else 201

    @app.get("/api/leases")
    def list_leases():  # type: ignore[no-untyped-def]
        return jsonify(st().leases())

    @app.get("/api/leases/<int:lid>")
    def get_lease(lid: int):  # type: ignore[no-untyped-def]
        return jsonify(st().lease_status(lid))

    @app.delete("/api/leases/<int:lid>")
    def release_lease(lid: int):  # type: ignore[no-untyped-def]
        return jsonify(st().release(lid))

    # ---------------------------------------------------------------- handoff
    @app.post("/api/leases/<int:lid>/handoff")
    def handoff(lid: int):  # type: ignore[no-untyped-def]
        data = body()
        result = st().handoff(
            lid,
            data.get("to_client"),
            _as_int(data.get("split"), "split"),
            request_id(data),
        )
        return jsonify(result), 200 if result["replayed"] else 201

    @app.get("/api/handoffs/<rid>")
    def handoff_result(rid: str):  # type: ignore[no-untyped-def]
        return jsonify(st().handoff_result(rid))

    # ----------------------------------------------------------------- writes
    @app.post("/api/writes")
    def write():  # type: ignore[no-untyped-def]
        data = body()
        return jsonify(
            st().write(
                lease_id(data),
                _as_int(data.get("lo"), "lo"),
                _as_int(data.get("hi"), "hi"),
                data,
                request_id(data),
            )
        )

    @app.post("/api/holds")
    def create_hold():  # type: ignore[no-untyped-def]
        data = body()
        return jsonify(
            st().hold(
                lease_id(data),
                _as_int(data.get("lo"), "lo"),
                _as_int(data.get("hi"), "hi"),
                data,
                request_id(data),
            )
        )

    @app.get("/api/holds")
    def list_holds():  # type: ignore[no-untyped-def]
        return jsonify(st().held())

    @app.post("/api/holds/<rid>/continue")
    def continue_hold(rid: str):  # type: ignore[no-untyped-def]
        return jsonify(st().continue_hold(rid))

    # ------------------------------------------------------------------ reads
    @app.get("/api/leases/<int:lid>/read")
    def read_leased(lid: int):  # type: ignore[no-untyped-def]
        lo = _as_int(request.args.get("lo"), "lo")
        hi = _as_int(request.args.get("hi"), "hi")
        return jsonify(st().read(lid, lo, hi))

    return app


def _as_int(value: Any, name: str) -> int:
    if value is None:
        raise BadRequest(f"{name} is required")
    if isinstance(value, bool):
        raise BadRequest(f"{name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    try:
        return int(str(value), 10)
    except (TypeError, ValueError):
        raise BadRequest(f"{name} must be an integer") from None
