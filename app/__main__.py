"""Run the service with ``python -m app`` (used by the container)."""

import os

from app.server import create_app

if __name__ == "__main__":
    create_app().run(
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
    )
