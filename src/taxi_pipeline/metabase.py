"""Set up Metabase through its API: the admin user and the connection to gold.

Runs at each start of BI mode. What already exists is found by name and left as it is.
"""

import os

import requests

DATABASE = "Chicago taxi gold"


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


def main() -> None:
    metabase = Metabase(os.environ["METABASE_URL"])
    metabase.log_in(os.environ["METABASE_EMAIL"], os.environ["METABASE_PASSWORD"])
    database_id = connect_gold(metabase, os.environ["BI_DB_PASSWORD"])
    print(f"Connected to gold: database {database_id}")


if __name__ == "__main__":
    main()
