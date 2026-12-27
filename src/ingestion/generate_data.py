from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT_DIR = PROJECT_ROOT / "data" / "raw"

UNITS = ["EA", "CASE", "KG", "L"]
REGIONS = ["GTA West", "GTA Central", "GTA East", "Golden Horseshoe"]
CATEGORIES = ["Beverages", "Pantry", "Dairy", "Produce", "Household"]


def generate_datasets(
    out_dir: Path = DEFAULT_OUT_DIR,
    seed: int = 42,
    num_stores: int = 10,
    num_skus: int = 50,
    num_days: int = 30,
    target_pos_rows: int = 15000,
    start_date: str = "2026-11-01",
) -> dict:
    rng = np.random.default_rng(seed)
    fake = Faker("en_CA")
    fake.seed_instance(seed)

    clean_dir = out_dir / "clean"
    dirty_dir = out_dir / "dirty"
    clean_dir.mkdir(parents=True, exist_ok=True)
    dirty_dir.mkdir(parents=True, exist_ok=True)

    base_date = datetime.strptime(start_date, "%Y-%m-%d").date()
    dates = [base_date + timedelta(days=i) for i in range(num_days)]

    # 1. Stores
    stores = []
    for i in range(1, num_stores + 1):
        code = f"STR-{i:03d}"
        stores.append(
            {
                "store_code": code,
                "store_name": f"{fake.city()} Market #{i}",
                "region": REGIONS[(i - 1) % len(REGIONS)],
            }
        )
    df_stores = pd.DataFrame(stores)

    # 2. Products (includes unit_cost for Gross Margin %)
    products = []
    for i in range(1, num_skus + 1):
        sku = f"SKU-{i:04d}"
        uom = UNITS[(i - 1) % len(UNITS)]
        unit_cost = round(float(rng.uniform(1.25, 28.0)), 2)
        base_price = round(unit_cost * float(rng.uniform(1.3, 2.2)), 2)
        products.append(
            {
                "sku": sku,
                "product_name": f"{fake.word().title()} {CATEGORIES[i % len(CATEGORIES)][:-1]}",
                "category": CATEGORIES[i % len(CATEGORIES)],
                "unit_of_measure": uom,
                "unit_cost": unit_cost,
                "base_price": base_price,
            }
        )
    df_products = pd.DataFrame(products)
    sku_to_uom = dict(zip(df_products["sku"], df_products["unit_of_measure"]))
    sku_to_price = dict(zip(df_products["sku"], df_products["base_price"]))

    # 3. POS transaction lines (~15,000 rows)
    store_codes = df_stores["store_code"].tolist()
    sku_codes = df_products["sku"].tolist()
    date_strs = [d.isoformat() for d in dates]

    chosen_stores = rng.choice(store_codes, size=target_pos_rows)
    chosen_skus = rng.choice(sku_codes, size=target_pos_rows)
    chosen_dates = rng.choice(date_strs, size=target_pos_rows)
    quantities = rng.integers(1, 8, size=target_pos_rows).astype(float)

    pos_rows = []
    for idx in range(target_pos_rows):
        sku = str(chosen_skus[idx])
        qty = float(quantities[idx])
        price = float(sku_to_price[sku])
        pos_rows.append(
            {
                "source_record_id": f"POS-{idx + 1:06d}",
                "transaction_id": f"TXN-{(idx // 2) + 1:06d}",
                "store_code": str(chosen_stores[idx]),
                "sku": sku,
                "sale_date": str(chosen_dates[idx]),
                "quantity": qty,
                "unit_price": price,
                "unit_of_measure": sku_to_uom[sku],
            }
        )
    df_pos_clean = pd.DataFrame(pos_rows)

    # 4. Warehouse shipments (includes promised_at & delivered_at)
    ship_rows = []
    ship_count = num_days * num_stores * 3
    for i in range(ship_count):
        store_code = str(rng.choice(store_codes))
        sku = str(rng.choice(sku_codes))
        ship_date = dates[i % num_days]
        promised_dt = datetime.combine(ship_date, datetime.min.time()) + timedelta(days=2, hours=12)
        variance_hours = int(rng.integers(-12, 36))
        delivered_dt = promised_dt + timedelta(hours=variance_hours)
        ship_rows.append(
            {
                "source_record_id": f"SHP-{i + 1:06d}",
                "shipment_id": f"SHIP-{i + 1:06d}",
                "store_code": store_code,
                "sku": sku,
                "ship_date": ship_date.isoformat(),
                "shipped_qty": float(rng.integers(10, 120)),
                "unit_of_measure": sku_to_uom[sku],
                "promised_at": promised_dt.isoformat(),
                "delivered_at": delivered_dt.isoformat(),
            }
        )
    df_ship_clean = pd.DataFrame(ship_rows)

    # 5. Inventory snapshots (store-product-date observations for Stockout Rate)
    inv_rows = []
    inv_sample_skus = sku_codes[:20]
    inv_id = 1
    for d in dates:
        for s in store_codes:
            for sku in inv_sample_skus:
                avail = 0.0 if rng.random() < 0.08 else float(rng.integers(1, 90))
                inv_rows.append(
                    {
                        "source_record_id": f"INV-{inv_id:06d}",
                        "snapshot_date": d.isoformat(),
                        "store_code": s,
                        "sku": sku,
                        "available_qty": avail,
                    }
                )
                inv_id += 1
    df_inv_clean = pd.DataFrame(inv_rows)

    # Write clean baseline files
    df_stores.to_csv(clean_dir / "stores.csv", index=False)
    df_products.to_csv(clean_dir / "products.csv", index=False)
    df_pos_clean.to_csv(clean_dir / "pos_sales.csv", index=False)
    df_ship_clean.to_csv(clean_dir / "warehouse_shipments.csv", index=False)
    df_inv_clean.to_csv(clean_dir / "inventory_snapshots.csv", index=False)

    # 6. Dirty batch with 5 controlled defects + per-rule manifest
    df_pos_dirty = df_pos_clean.copy()
    record_rules: dict[str, list[str]] = defaultdict(list)

    def tag_defect(rec_id: str, rule_code: str) -> None:
        if rule_code not in record_rules[rec_id]:
            record_rules[rec_id].append(rule_code)

    # ERR_DUP_TXN: duplicate existing rows
    dup_indices = rng.choice(len(df_pos_dirty), size=25, replace=False)
    dup_rows = df_pos_dirty.iloc[dup_indices].copy()
    for rec_id in dup_rows["source_record_id"]:
        tag_defect(str(rec_id), "ERR_DUP_TXN")
    df_pos_dirty = pd.concat([df_pos_dirty, dup_rows], ignore_index=True)

    # ERR_MISSING_STORE
    missing_store_idx = rng.choice(len(df_pos_clean), size=20, replace=False)
    df_pos_dirty.loc[missing_store_idx, "store_code"] = ""
    for rec_id in df_pos_dirty.loc[missing_store_idx, "source_record_id"]:
        tag_defect(str(rec_id), "ERR_MISSING_STORE")

    # ERR_NEGATIVE_QTY
    neg_qty_idx = rng.choice(len(df_pos_clean), size=20, replace=False)
    df_pos_dirty.loc[neg_qty_idx, "quantity"] = -1.0 * df_pos_dirty.loc[neg_qty_idx, "quantity"].abs()
    for rec_id in df_pos_dirty.loc[neg_qty_idx, "source_record_id"]:
        tag_defect(str(rec_id), "ERR_NEGATIVE_QTY")

    # ERR_UOM_MISMATCH
    uom_idx = rng.choice(len(df_pos_clean), size=15, replace=False)
    for i in uom_idx:
        current_uom = df_pos_dirty.loc[i, "unit_of_measure"]
        alt_uom = next(u for u in UNITS if u != current_uom)
        df_pos_dirty.loc[i, "unit_of_measure"] = alt_uom
        tag_defect(str(df_pos_dirty.loc[i, "source_record_id"]), "ERR_UOM_MISMATCH")

    # Feed-level metadata for ERR_LATE_FEED (checked against expected arrival SLA)
    expected_arrival = datetime(2026, 12, 2, 8, 0, tzinfo=timezone.utc)
    actual_arrival = datetime(2026, 12, 2, 13, 30, tzinfo=timezone.utc)

    df_stores.to_csv(dirty_dir / "stores.csv", index=False)
    df_products.to_csv(dirty_dir / "products.csv", index=False)
    df_pos_dirty.to_csv(dirty_dir / "pos_sales.csv", index=False)
    df_ship_clean.to_csv(dirty_dir / "warehouse_shipments.csv", index=False)
    df_inv_clean.to_csv(dirty_dir / "inventory_snapshots.csv", index=False)

    per_rule_counts = defaultdict(int)
    for rules in record_rules.values():
        for r in rules:
            per_rule_counts[r] += 1

    manifest = {
        "seed": seed,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "counts": {
            "stores": len(df_stores),
            "products": len(df_products),
            "pos_clean_rows": len(df_pos_clean),
            "pos_dirty_rows": len(df_pos_dirty),
            "shipments_rows": len(df_ship_clean),
            "inventory_rows": len(df_inv_clean),
        },
        "feed_sla": {
            "expected_arrival_at": expected_arrival.isoformat(),
            "actual_arrival_at": actual_arrival.isoformat(),
            "is_late_feed": actual_arrival > expected_arrival,
        },
        "injected_rule_counts": dict(per_rule_counts),
        "affected_record_rules": dict(record_rules),
    }

    manifest_path = out_dir / "defect_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic POS, shipment, and inventory datasets.")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rows", type=int, default=15000)
    args = parser.parse_args()

    manifest = generate_datasets(out_dir=args.out_dir, seed=args.seed, target_pos_rows=args.rows)
    print("Generated datasets & manifest:")
    print(json.dumps(manifest["counts"], indent=2))
    print("Injected rule counts:", manifest["injected_rule_counts"])


if __name__ == "__main__":
    main()
