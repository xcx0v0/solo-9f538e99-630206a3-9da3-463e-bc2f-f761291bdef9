"""Flask app and disk-lease store for two recovery clients sharing one disk."""

from app.store import (  # noqa: F401
    BadRequest,
    LeaseError,
    NotFound,
    Store,
    StoreError,
)
from app.server import create_app

__all__ = [
    "BadRequest",
    "LeaseError",
    "NotFound",
    "Store",
    "StoreError",
    "create_app",
]

_app = None


def __getattr__(name):
    # ``flask --app app`` and ``gunicorn app:app`` look for a module-level
    # ``app``; build it lazily and once, so importing ``app.store`` alone does
    # not open a database.
    global _app
    if name == "app":
        if _app is None:
            _app = create_app()
        return _app
    raise AttributeError(name)
