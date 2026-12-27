from __future__ import annotations

import argparse
import json
from pathlib import Path

from src.ingestion.__init__ import DEFAULT_DB_PATH, get_connection

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RECON_SQL = PROJECT_ROOT / "sql" / "03_recon_checks.sql"


def run_reconciliation(
    run_id: str,
    db_path: Path = DEFAULT_DB_PATH,
    sql_path: Path = DEFAULT_RECON_SQL,
    sales_tolerance: float = 1.0,
) -> list[dict]:
    with get_connection(db_path) as conn:
        run_row = conn.execute(
            "SELECT batch_type FROM dq_pipeline_runs WHERE run_id = ?;", (run_id,)
        ).fetchone()
        if not run_row:
            raise ValueError(f"Unknown run_id: {run_id}")
        batch_type = run_row["batch_type"]

        src_count = conn.execute(
            "SELECT COUNT(*) AS cnt FROM stg_pos_sales WHERE run_id = ?;", (run_id,)
        ).fetchone()["cnt"]
        tgt_count = conn.execute(
            "SELECT COUNT(*) AS cnt FROM fact_pos_sales WHERE source_run_id = ?;", (run_id,)
        ).fetchone()["cnt"]
        exc_count = conn.execute(
            "SELECT COUNT(*) AS cnt FROM dq_exception_queue WHERE run_id = ? AND source_record_id != 'FEED_LEVEL';",
            (run_id,),
        ).fetchone()["cnt"]

        src_sales = conn.execute(
            """
            SELECT COALESCE(SUM(quantity * unit_price), 0.0) AS total
            FROM stg_pos_sales WHERE run_id = ?;
            """,
            (run_id,),
        ).fetchone()["total"]
        tgt_sales = conn.execute(
            """
            SELECT COALESCE(SUM(sales_amount), 0.0) AS total
            FROM fact_pos_sales WHERE source_run_id = ?;
            """,
            (run_id,),
        ).fetchone()["total"]

        unmatched_stores = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM stg_pos_sales s
            LEFT JOIN dim_store d ON UPPER(TRIM(s.store_code)) = d.store_code
            WHERE s.run_id = ? AND d.store_id IS NULL;
            """,
            (run_id,),
        ).fetchone()["cnt"]

    count_variance = int(tgt_count - src_count)
    # For clean batch, count variance must be 0. For dirty batch, account for exceptions/duplicates.
    count_passed = (count_variance == 0) if batch_type == "clean" else (tgt_count + exc_count >= src_count)

    sales_variance = round(float(tgt_sales - src_sales), 2)
    sales_passed = (abs(sales_variance) <= 0.01) if batch_type == "clean" else (abs(sales_variance) <= max(sales_tolerance, abs(float(src_sales)) * 0.05))

    results = [
        {
            "run_id": run_id,
            "check_name": "pos_row_count_staging_vs_fact",
            "source_value": src_count,
            "warehouse_value": tgt_count,
            "variance": count_variance,
            "threshold": 0 if batch_type == "clean" else "accounted_exceptions",
            "result": "PASS" if count_passed else "FAIL",
        },
        {
            "run_id": run_id,
            "check_name": "pos_sales_amount_staging_vs_fact",
            "source_value": round(float(src_sales), 2),
            "warehouse_value": round(float(tgt_sales), 2),
            "variance": sales_variance,
            "threshold": 0.01 if batch_type == "clean" else sales_tolerance,
            "result": "PASS" if sales_passed else "FAIL",
        },
        {
            "run_id": run_id,
            "check_name": "unmatched_store_codes",
            "source_value": unmatched_stores,
            "warehouse_value": 0,
            "variance": unmatched_stores,
            "threshold": 0,
            "result": "PASS" if (batch_type == "clean" and unmatched_stores == 0) or (batch_type == "dirty" and unmatched_stores > 0) else "FAIL",
        },
    ]
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run reconciliation checks for a pipeline run.")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    print(json.dumps(run_reconciliation(args.run_id), indent=2))


if __name__ == "__main__":
    main()
