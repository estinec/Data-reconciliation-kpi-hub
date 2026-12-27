from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DDL_PATH = PROJECT_ROOT / "sql" / "01_schema_ddl.sql"
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "processed" / "analytics.db"


def get_connection(db_path: Path = DEFAULT_DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.row_factory = sqlite3.Row
    return conn


def init_database(db_path: Path = DEFAULT_DB_PATH, ddl_path: Path = DEFAULT_DDL_PATH, reset: bool = False) -> list[str]:
    if reset and db_path.exists():
        db_path.unlink()

    ddl_sql = ddl_path.read_text(encoding="utf-8")
    with get_connection(db_path) as conn:
        conn.executescript(ddl_sql)
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name;"
        ).fetchall()
    return [row["name"] for row in rows]


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize the SQLite warehouse schema.")
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--ddl-path", type=Path, default=DEFAULT_DDL_PATH)
    parser.add_argument("--reset", action="store_true", help="Delete existing DB before applying DDL.")
    args = parser.parse_args()

    tables = init_database(db_path=args.db_path, ddl_path=args.ddl_path, reset=args.reset)
    print(f"Initialized {args.db_path} with {len(tables)} tables:")
    for table in tables:
        print(f"  - {table}")


if __name__ == "__main__":
    main()
