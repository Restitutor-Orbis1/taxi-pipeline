"""Set up Metabase through its API: the admin user, the connection to gold and a dashboard.

Runs at each start of BI mode. What already exists is found by name and left as it is.
"""

import os
from pathlib import Path

import requests

DATABASE = "Chicago taxi gold"
DASHBOARD = "Chicago taxi trips"
QUERIES = Path("/dashboard")


def chart(name: str, query: str, display: str, x: str, y: str, x_title: str, y_title: str) -> dict:
    return {
        "name": name,
        "query": query,
        "display": display,
        "visualization_settings": {
            "graph.dimensions": [x],
            "graph.metrics": [y],
            "graph.x_axis.title_text": x_title,
            "graph.y_axis.title_text": y_title,
        },
    }


# One chart per gold table, with its place on Metabase's 24-column grid.
CHARTS = [
    (
        chart(
            "Revenue per day",
            "revenue_per_day.sql",
            "line",
            "trip_date",
            "revenue_usd",
            "Day",
            "Revenue (USD)",
        ),
        {"row": 0, "col": 0, "size_x": 24, "size_y": 7},
    ),
    (
        chart(
            "Average trip duration by hour",
            "average_duration.sql",
            "bar",
            "trip_hour",
            "avg_minutes",
            "Hour, Chicago time",
            "Minutes",
        ),
        {"row": 7, "col": 0, "size_x": 12, "size_y": 8},
    ),
    (
        chart(
            "Top 10 pickup zones",
            "top_pickup_zones.sql",
            "row",
            "zone_name",
            "trips",
            "Pickup zone",
            "Trips",
        ),
        {"row": 7, "col": 12, "size_x": 12, "size_y": 8},
    ),
]


class Metabase:
    def __init__(self, url: str):
        self.url = url
        self.session = requests.Session()

    def call(self, method: str, path: str, body: dict | None = None):
        response = self.session.request(method, f"{self.url}/api/{path}", json=body, timeout=60)
        if not response.ok:
            # Metabase explains the problem in the body.
            raise RuntimeError(f"{method} {path}: {response.status_code} {response.text[:500]}")
        return response.json()

    def log_in(self, email: str, password: str) -> None:
        """Create the admin user on the first start, then use it."""
        properties = self.call("GET", "session/properties")
        if properties["has-user-setup"]:
            login = self.call("POST", "session", {"username": email, "password": password})
        else:
            login = self.call(
                "POST",
                "setup",
                {
                    "token": properties["setup-token"],
                    "user": {"email": email, "password": password, "first_name": "Admin"},
                    "prefs": {"site_name": "Chicago taxi"},
                },
            )
        self.session.headers["X-Metabase-Session"] = login["id"]


def find(items: list[dict], name: str) -> dict | None:
    return next((item for item in items if item["name"] == name), None)


def connect_gold(metabase: Metabase, password: str) -> int:
    """Connect as the BI user, who can only read. Metabase tests the connection first."""
    database = find(metabase.call("GET", "database")["data"], DATABASE)
    if database is None:
        details = {
            "host": "postgres",
            "port": 5432,
            "dbname": "gold",
            "user": "bi",
            "password": password,
        }
        body = {"name": DATABASE, "engine": "postgres", "details": details}
        database = metabase.call("POST", "database", body)
    return database["id"]


def create_question(metabase: Metabase, database_id: int, chart: dict) -> int:
    """Find or create the saved query behind a chart."""
    question = find(metabase.call("GET", "card"), chart["name"])
    if question is None:
        query = {"query": (QUERIES / chart["query"]).read_text()}
        body = {
            "name": chart["name"],
            "display": chart["display"],
            "visualization_settings": chart["visualization_settings"],
            "dataset_query": {"database": database_id, "type": "native", "native": query},
        }
        question = metabase.call("POST", "card", body)
    return question["id"]


def create_dashboard(metabase: Metabase, database_id: int) -> dict:
    """Fill the dashboard only while it is empty, so changes made in Metabase are kept."""
    dashboard = find(metabase.call("GET", "dashboard"), DASHBOARD)
    if dashboard is None:
        dashboard = metabase.call("POST", "dashboard", {"name": DASHBOARD})
    path = f"dashboard/{dashboard['id']}"
    dashboard = metabase.call("GET", path)
    if not dashboard["dashcards"]:
        # Metabase creates a card for each negative ID.
        cards = [
            {"id": -number, "card_id": create_question(metabase, database_id, chart), **place}
            for number, (chart, place) in enumerate(CHARTS, start=1)
        ]
        dashboard = metabase.call("PUT", path, {"dashcards": cards})
    return dashboard


def check_questions(metabase: Metabase, dashboard: dict) -> None:
    """Run each query once, so a broken chart shows in this job's log."""
    for card in dashboard["dashcards"]:
        if card["card_id"] is None:
            continue  # a text box added by hand
        result = metabase.call("POST", f"card/{card['card_id']}/query")
        if result["status"] != "completed":
            raise RuntimeError(f"{card['card']['name']}: {result.get('error')}")
        print(f"  {card['card']['name']}: {result['row_count']} rows")


def main() -> None:
    metabase = Metabase(os.environ["METABASE_URL"])
    metabase.log_in(os.environ["METABASE_EMAIL"], os.environ["METABASE_PASSWORD"])
    database_id = connect_gold(metabase, os.environ["BI_DB_PASSWORD"])
    dashboard = create_dashboard(metabase, database_id)
    print(f"Dashboard ready: /dashboard/{dashboard['id']}")
    check_questions(metabase, dashboard)


if __name__ == "__main__":
    main()
