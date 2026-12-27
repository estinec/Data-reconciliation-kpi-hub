from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd
from pydantic import BaseModel, Field, field_validator

ALLOWED_UOMS = {"EA", "CASE", "KG", "L"}


class PosRecordModel(BaseModel):
    source_record_id: str = Field(min_length=1)
    transaction_id: str = Field(min_length=1)
    store_code: str = Field(min_length=1)
    sku: str = Field(min_length=1)
    sale_date: str = Field(min_length=10)
    quantity: float = Field(gt=0)
    unit_price: float = Field(ge=0)
    unit_of_measure: str

    @field_validator("unit_of_measure")
    @classmethod
    def validate_uom(cls, value: str) -> str:
        norm = value.strip().upper()
        if norm not in ALLOWED_UOMS:
            raise ValueError(f"Unsupported UOM: {value}")
        return norm


@dataclass
class ExceptionRecord:
    source_file: str
    source_record_id: str
    rule_code: str
    severity: str
    details: str


def evaluate_feed_sla(
    expected_arrival_at: str | None,
    actual_arrival_at: str | None,
    source_file: str = "pos_sales.csv",
) -> ExceptionRecord | None:
    if not expected_arrival_at or not actual_arrival_at:
        return None
    expected_ts = pd.to_datetime(expected_arrival_at, utc=True)
    actual_ts = pd.to_datetime(actual_arrival_at, utc=True)
    if actual_ts > expected_ts:
        delay_hours = round((actual_ts - expected_ts).total_seconds() / 3600.0, 2)
        return ExceptionRecord(
            source_file=source_file,
            source_record_id="FEED_LEVEL",
            rule_code="ERR_LATE_FEED",
            severity="MEDIUM",
            details=f"Feed arrived {delay_hours}h after SLA (expected {expected_ts.isoformat()}, actual {actual_ts.isoformat()}).",
        )
    return None


def validate_pos_dataframe(
    df_pos: pd.DataFrame,
    valid_store_codes: set[str],
    sku_to_uom: dict[str, str],
    source_file: str = "pos_sales.csv",
) -> tuple[pd.DataFrame, list[ExceptionRecord]]:
    exceptions: list[ExceptionRecord] = []
    rejected_indices: set[int] = set()
    seen_txn_sku: set[tuple[str, str]] = set()

    work = df_pos.copy()
    work["store_code_clean"] = work["store_code"].fillna("").astype(str).str.strip()
    work["sku_clean"] = work["sku"].fillna("").astype(str).str.strip()
    work["uom_clean"] = work["unit_of_measure"].fillna("").astype(str).str.strip().str.upper()

    for idx, row in work.iterrows():
        rec_id = str(row.get("source_record_id", f"ROW-{idx}"))
        txn_id = str(row.get("transaction_id", "")).strip()
        store_code = row["store_code_clean"]
        sku = row["sku_clean"]
        uom = row["uom_clean"]
        row_failed = False

        # 1. Duplicate check (exact duplicate transaction_id + sku within batch)
        txn_key = (txn_id, sku)
        if txn_id and sku and txn_key in seen_txn_sku:
            exceptions.append(
                ExceptionRecord(
                    source_file=source_file,
                    source_record_id=rec_id,
                    rule_code="ERR_DUP_TXN",
                    severity="HIGH",
                    details=f"Duplicate transaction line for transaction_id={txn_id}, sku={sku}.",
                )
            )
            row_failed = True
        elif txn_id and sku:
            seen_txn_sku.add(txn_key)

        # 2. Missing or unknown store
        if not store_code or store_code not in valid_store_codes:
            exceptions.append(
                ExceptionRecord(
                    source_file=source_file,
                    source_record_id=rec_id,
                    rule_code="ERR_MISSING_STORE",
                    severity="CRITICAL",
                    details=f"Missing or unknown store_code='{store_code}'.",
                )
            )
            row_failed = True

        # 3. Unknown SKU
        if sku not in sku_to_uom:
            exceptions.append(
                ExceptionRecord(
                    source_file=source_file,
                    source_record_id=rec_id,
                    rule_code="ERR_UNKNOWN_SKU",
                    severity="CRITICAL",
                    details=f"Unknown sku='{sku}' not found in product master.",
                )
            )
            row_failed = True

        # 4. Negative or non-positive quantity
        qty_val = pd.to_numeric(row.get("quantity"), errors="coerce")
        if pd.isna(qty_val) or float(qty_val) <= 0:
            exceptions.append(
                ExceptionRecord(
                    source_file=source_file,
                    source_record_id=rec_id,
                    rule_code="ERR_NEGATIVE_QTY",
                    severity="HIGH",
                    details=f"Invalid quantity={row.get('quantity')}; expected > 0.",
                )
            )
            row_failed = True

        # 5. Unit-of-measure mismatch against product master
        expected_uom = sku_to_uom.get(sku)
        if expected_uom and uom != expected_uom:
            exceptions.append(
                ExceptionRecord(
                    source_file=source_file,
                    source_record_id=rec_id,
                    rule_code="ERR_UOM_MISMATCH",
                    severity="MEDIUM",
                    details=f"UOM mismatch for sku={sku}: got '{uom}', expected '{expected_uom}'.",
                )
            )
            row_failed = True

        # 6. Pydantic structural check for any remaining malformed types
        if not row_failed:
            payload: dict[str, Any] = {
                "source_record_id": rec_id,
                "transaction_id": txn_id,
                "store_code": store_code,
                "sku": sku,
                "sale_date": str(row.get("sale_date", "")),
                "quantity": float(qty_val),
                "unit_price": float(pd.to_numeric(row.get("unit_price"), errors="coerce")),
                "unit_of_measure": uom,
            }
            try:
                PosRecordModel(**payload)
            except Exception as exc:
                exceptions.append(
                    ExceptionRecord(
                        source_file=source_file,
                        source_record_id=rec_id,
                        rule_code="ERR_NEGATIVE_QTY",
                        severity="HIGH",
                        details=f"Schema validation failure: {exc}",
                    )
                )
                row_failed = True

        if row_failed:
            rejected_indices.add(idx)

    accepted_df = work.drop(index=list(rejected_indices)).copy()
    return accepted_df, exceptions
