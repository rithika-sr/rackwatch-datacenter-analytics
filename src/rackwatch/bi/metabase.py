"""Provision Metabase through its REST API: admin user, warehouse connection, dashboards.

Idempotent: re-running archives the previous RackWatch collection and rebuilds it, so the
dashboards always match :mod:`rackwatch.bi.dashboards`. Metabase connects with the
read-only ``bi_reader`` role, so dashboard users can explore but never modify the warehouse.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from typing import Any

import requests

from rackwatch.bi.dashboards import DASHBOARDS, Card

log = logging.getLogger(__name__)

COLLECTION = "RackWatch"
DB_NAME = "RackWatch warehouse"


class Metabase:
    """Minimal Metabase API client."""

    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")
        self.http = requests.Session()

    def call(self, method: str, path: str, **kw) -> Any:
        resp = self.http.request(method, f"{self.url}/api/{path}", timeout=60, **kw)
        if resp.status_code >= 400:
            raise RuntimeError(f"{method} {path}: {resp.status_code} {resp.text[:500]}")
        return resp.json() if resp.content else None

    def login(self, email: str, password: str) -> None:
        """Run first-time setup if needed, otherwise log in."""
        props = self.call("GET", "session/properties")
        if props.get("setup-token"):
            session = self.call(
                "POST",
                "setup",
                json={
                    "token": props["setup-token"],
                    "user": {
                        "email": email,
                        "password": password,
                        "first_name": "Ops",
                        "last_name": "Admin",
                        "site_name": "RackWatch",
                    },
                    "prefs": {"site_name": "RackWatch", "allow_tracking": False},
                },
            )
            log.info("completed Metabase first-time setup")
        else:
            session = self.call("POST", "session", json={"username": email, "password": password})
        self.http.headers["X-Metabase-Session"] = session["id"]

    def ensure_database(self, host: str, port: int, db: str, user: str, password: str) -> int:
        existing = self.call("GET", "database")
        rows = existing["data"] if isinstance(existing, dict) else existing
        for d in rows:
            if d["name"] == DB_NAME:
                return d["id"]
        created = self.call(
            "POST",
            "database",
            json={
                "engine": "postgres",
                "name": DB_NAME,
                "details": {
                    "host": host,
                    "port": port,
                    "dbname": db,
                    "user": user,
                    "password": password,
                    "ssl": False,
                    "schema-filters-type": "inclusion",
                    "schema-filters-patterns": "dw,mart,ops",
                },
            },
        )
        log.info("connected Metabase to the warehouse as %s", user)
        return created["id"]

    def fresh_collection(self) -> int:
        for c in self.call("GET", "collection"):
            if c.get("name") == COLLECTION and not c.get("archived") and c.get("id") != "root":
                self.call("PUT", f"collection/{c['id']}", json={"archived": True})
        return self.call("POST", "collection", json={"name": COLLECTION})["id"]

    def create_card(self, card: Card, db_id: int, collection_id: int) -> int:
        body = {
            "name": card.name,
            "description": card.description or None,
            "display": card.display,
            "collection_id": collection_id,
            "visualization_settings": card.settings,
            "dataset_query": {
                "type": "native",
                "native": {"query": card.sql},
                "database": db_id,
            },
        }
        return self.call("POST", "card", json=body)["id"]

    def create_dashboard(
        self, name: str, description: str, cards: list[Card], db_id: int, collection_id: int
    ) -> int:
        dash = self.call(
            "POST",
            "dashboard",
            json={"name": name, "description": description, "collection_id": collection_id},
        )
        dashcards = []
        for i, card in enumerate(cards):
            row, col, width, height = card.layout
            dashcards.append(
                {
                    "id": -(i + 1),
                    "card_id": self.create_card(card, db_id, collection_id),
                    "row": row,
                    "col": col,
                    "size_x": width,
                    "size_y": height,
                }
            )
        self.call("PUT", f"dashboard/{dash['id']}", json={"dashcards": dashcards})
        return dash["id"]

    def public_link(self, dashboard_id: int) -> str:
        """Read-only public URL (local stack only), used for screenshots and demos."""
        self.call("PUT", "setting/enable-public-sharing", json={"value": True})
        uuid = self.call("POST", f"dashboard/{dashboard_id}/public_link")["uuid"]
        return f"/public/dashboard/{uuid}"


def wait_until_healthy(url: str, timeout_s: int = 300) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            if requests.get(f"{url}/api/health", timeout=5).json().get("status") == "ok":
                return
        except requests.RequestException:
            pass
        time.sleep(3)
    raise TimeoutError(f"Metabase at {url} did not become healthy")


def provision() -> dict[str, str]:
    """Build every dashboard; returns {dashboard name: public path}."""
    url = os.environ.get("MB_URL", "http://localhost:3000")
    wait_until_healthy(url)
    mb = Metabase(url)
    mb.login(
        os.environ.get("MB_ADMIN_EMAIL", "ops-admin@rackwatch.local"),
        os.environ.get("MB_ADMIN_PASSWORD", "change-me-local-only-1"),
    )
    db_id = mb.ensure_database(
        os.environ.get("WAREHOUSE_HOST", "postgres"),
        int(os.environ.get("WAREHOUSE_PORT", "5432")),
        os.environ.get("WAREHOUSE_DB", "warehouse"),
        os.environ.get("BI_USER", "bi_reader"),
        os.environ.get("BI_PASSWORD", "bi_reader"),
    )
    mb.call("POST", f"database/{db_id}/sync_schema")
    collection_id = mb.fresh_collection()
    ui = os.environ.get("MB_BROWSER_URL", "http://localhost:3000")  # what a person opens
    links = {}
    for name, (description, cards) in DASHBOARDS.items():
        dash_id = mb.create_dashboard(name, description, cards, db_id, collection_id)
        links[name] = mb.public_link(dash_id)
        log.info("dashboard %r: %s/dashboard/%d (public: %s%s)", name, ui, dash_id, ui, links[name])
    return links


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.bi.metabase``."""
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    provision()


if __name__ == "__main__":
    main()
