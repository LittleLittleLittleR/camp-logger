import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from telegram.tele_main import app
from fastapi.testclient import TestClient


def main() -> None:
    paths = {route.path for route in app.routes}
    required_paths = {
        "/",
        "/health",
        "/telegram/webhook",
        "/telegram/webhook/{secret}",
        "/telegram/set-webhook",
    }

    missing = sorted(required_paths - paths)
    if missing:
        raise RuntimeError(f"Missing required routes: {missing}")

    response = TestClient(app).get("/health")
    if response.status_code != 200:
        raise RuntimeError(f"/health failed: {response.status_code} {response.text}")

    print("CI smoke check passed: required routes are registered and the app responds.")


if __name__ == "__main__":
    main()
