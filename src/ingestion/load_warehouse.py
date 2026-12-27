from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.ingestion.__init__ import DEFAULT_DB_PATH, get_connection, init_database
from src.reconciliation.validator import evaluate_feed_sla, validate_pos_dataframe

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"


def _populate_dim_date(conn, dates: list[str]) -> None:
    unique_dates = sorted({d[:10] for d in dates if d})
    rows = []
    for d_str in unique_dates:
        dt = datetime.strptime(d_str, "%Y-%m-%d").date()
        date_key = int(dt.strftime("%Y%m%d"))
        iso_year, iso_week, _ = dt.isocalendar()
        rows.append(
            (
                date_key,
                d_str,
                dt.strftime("%A"),
                int(iso_week),
                int(dt.month),
                int(iso_year),
            )
        )
    conn.executemany(
        """
        INSERT OR IGNORE INTO dim_date (date_key, full_date, day_name, week_of_year, month_num, year_num)
        VALUES (?, ?, ?, ?, ?, ?);
        """,
        rows,
    )


def load_batch(
    batch_type: str = "clean",
    raw_dir: Path = DEFAULT_RAW_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    run_id: str | None = None,
    reset_db: bool = False,
) -> dict:
    if batch_type not in {"clean", "dirty"}:
        raise ValueError("batch_type must be 'clean' or 'dirty'")

    init_database(db_path=db_path, reset=reset_db)

    batch_dir = raw_dir / batch_type
    df_stores = pd.read_csv(batch_dir / "stores.csv")
    df_products = pd.read_csv(batch_dir / "products.csv")
    df_pos = pd.read_csv(batch_dir / "pos_sales.csv", keep_default_na=False)
    df_ship = pd.read_csv(batch_dir / "warehouse_shipments.csv", keep_default_na=False)
    df_inv = pd.read_csv(batch_dir / "inventory_snapshots.csv", keep_default_na=False)

    manifest_path = raw_dir / "defect_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    feed_sla = manifest.get("feed_sla", {}) if batch_type == "dirty" else {}

    started_at = datetime.now(timezone.utc).isoformat()
    run_id = run_id or f"RUN-{batch_type.upper()}-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"

    expected_arrival = feed_sla.get("expected_arrival_at")
    actual_arrival = feed_sla.get("actual_arrival_at")

    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO dq_pipeline_runs (
                run_id, batch_type, started_at, status, source_rows, accepted_rows, rejected_rows,
                feed_arrival_at, expected_arrival_at, notes
            ) VALUES (?, ?, ?, 'RUNNING', ?, 0, 0, ?, ?, ?);
            """,
            (
                run_id,
                batch_type,
                started_at,
                len(df_pos),
                actual_arrival,
                expected_arrival,
                f"Loading {batch_type} batch from {batch_dir}",
            ),
        )

        # Dimensions
        conn.executemany(
            """
            INSERT OR IGNORE INTO dim_store (store_code, store_name, region)
            VALUES (?, ?, ?);
            """,
            list(df_stores[["store_code", "store_name", "region"]].itertuples(index=False, name=None)),
        )
        conn.executemany(
            """
            INSERT OR IGNORE INTO dim_product (sku, product_name, category, unit_of_measure, unit_cost)
            VALUES (?, ?, ?, ?, ?);
            """,
            list(
                df_products[["sku", "product_name", "category", "unit_of_measure", "unit_cost"]].itertuples(
                    index=False, name=None
                )
            ),
        )

        all_dates = (
            df_pos["sale_date"].tolist()
            + df_ship["ship_date"].tolist()
            + df_inv["snapshot_date"].tolist()
        )
        _populate_dim_date(conn, all_dates)

        # Staging inserts
        stg_pos_rows = [
            (
                run_id,
                "pos_sales.csv",
                int(i + 1),
                str(r["transaction_id"]),
                str(r["store_code"]),
                str(r["sku"]),
                str(r["sale_date"]),
                float(pd.to_numeric(r["quantity"], errors="coerce")),
                float(pd.to_numeric(r["unit_price"], errors="coerce")),
                str(r["unit_of_measure"]),
            )
            for i, r in df_pos.iterrows()
        ]
        conn.executemany(
            """
            INSERT INTO stg_pos_sales (
                run_id, source_file, source_row_num, transaction_id, store_code, sku,
                sale_date, quantity, unit_price, unit_of_measure
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            stg_pos_rows,
        )

        # Lookup maps
        store_map = {
            r["store_code"]: r["store_id"]
            for r in conn.execute("SELECT store_id, store_code FROM dim_store;").fetchall()
        }
        product_rows = conn.execute(
            "SELECT product_id, sku, unit_of_measure FROM dim_product;"
        ).fetchall()
        product_id_map = {r["sku"]: r["product_id"] for r in product_rows}
        sku_to_uom = {r["sku"]: r["unit_of_measure"] for r in product_rows}

        # Validate POS
        accepted_df, exceptions = validate_pos_dataframe(
            df_pos=df_pos,
            valid_store_codes=set(store_map.keys()),
            sku_to_uom=sku_to_uom,
            source_file="pos_sales.csv",
        )

        sla_exc = evaluate_feed_sla(expected_arrival, actual_arrival, source_file="pos_sales.csv")
        if sla_exc is not None:
            exceptions.append(sla_exc)

        # Load accepted POS facts
        fact_pos_rows = []
        for _, r in accepted_df.iterrows():
            sale_date = str(r["sale_date"])[:10]
            date_key = int(sale_date.replace("-", ""))
            qty = float(r["quantity"])
            price = float(r["unit_price"])
            fact_pos_rows.append(
                (
                    str(r["transaction_id"]),
                    store_map[r["store_code_clean"]],
                    product_id_map[r["sku_clean"]],
                    date_key,
                    sale_date,
                    qty,
                    price,
                    round(qty * price, 2),
                    r["uom_clean"],
                    run_id,
                )
            )
        conn.executemany(
            """
            INSERT OR IGNORE INTO fact_pos_sales (
                transaction_id, store_id, product_id, date_key, sale_date,
                quantity, unit_price, sales_amount, unit_of_measure, source_run_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            fact_pos_rows,
        )

        # Load warehouse shipments
        ship_rows = []
        for _, r in df_ship.iterrows():
            if r["store_code"] not in store_map or r["sku"] not in product_id_map:
                continue
            ship_date = str(r["ship_date"])[:10]
            ship_rows.append(
                (
                    str(r["shipment_id"]),
                    store_map[r["store_code"]],
                    product_id_map[r["sku"]],
                    int(ship_date.replace("-", "")),
                    ship_date,
                    float(r["shipped_qty"]),
                    str(r["unit_of_measure"]),
                    str(r["promised_at"]),
                    str(r["delivered_at"]) if r["delivered_at"] else None,
                    run_id,
                )
            )
        conn.executemany(
            """
            INSERT OR IGNORE INTO fact_warehouse_shipments (
                shipment_id, store_id, product_id, date_key, ship_date,
                shipped_qty, unit_of_measure, promised_at, delivered_at, source_run_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            ship_rows,
        )

        # Load inventory snapshots
        inv_rows = []
        for _, r in df_inv.iterrows():
            if r["store_code"] not in store_map or r["sku"] not in product_id_map:
                continue
            snap_date = str(r["snapshot_date"])[:10]
            inv_rows.append(
                (
                    snap_date,
                    int(snap_date.replace("-", "")),
                    store_map[r["store_code"]],
                    product_id_map[r["sku"]],
                    float(r["available_qty"]),
                    run_id,
                )
            )
        conn.executemany(
            """
            INSERT OR IGNORE INTO inventory_snapshots (
                snapshot_date, date_key, store_id, product_id, available_qty, source_run_id
            ) VALUES (?, ?, ?, ?, ?, ?);
            """,
            inv_rows,
        )

        # Write exceptions
        exc_rows = [
            (
                run_id,
                ex.source_file,
                ex.source_record_id,
                ex.rule_code,
                ex.severity,
                ex.details,
            )
            for ex in exceptions
        ]
        conn.executemany(
            """
            INSERT INTO dq_exception_queue (
                run_id, source_file, source_record_id, rule_code, severity, details
            ) VALUES (?, ?, ?, ?, ?, ?);
            """,
            exc_rows,
        )

        completed_at = datetime.now(timezone.utc).isoformat()
        status = "WARN" if exceptions else "SUCCESS"
        accepted_count = len(accepted_df)
        rejected_count = len(exceptions)

        conn.execute(
            """
            UPDATE dq_pipeline_runs
            SET completed_at = ?, status = ?, accepted_rows = ?, rejected_rows = ?
            WHERE run_id = ?;
            """,
            (completed_at, status, accepted_count, rejected_count, run_id),
        )

    return {
        "run_id": run_id,
        "batch_type": batch_type,
        "status": status,
        "source_rows": len(df_pos),
        "accepted_rows": accepted_count,
        "rejected_exceptions": rejected_count,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Load raw retail batch into SQLite warehouse.")
    parser.add_argument("--batch", choices=["clean", "dirty"], default="clean")
    parser.add_argument("--run-id", type=str, default=None)
    parser.add_argument("--reset", action="store_true", help="Reset SQLite DB before loading.")
    args = parser.parse_args()

    summary = load_batch(batch_type=args.batch, run_id=args.run_id, reset_db=args.reset)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
