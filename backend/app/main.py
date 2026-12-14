from contextlib import contextmanager
from datetime import datetime, timezone
import json
import math
import os
from typing import Any, Literal, Optional
import uuid

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
import pymysql
from pymysql.cursors import DictCursor
from pydantic import BaseModel, Field

from pathlib import Path

# Load backend/.env if present so MYSQL_* variables are available to Uvicorn
_env_path = Path(__file__).resolve().parents[1] / ".env"
if _env_path.exists():
    for _line in _env_path.read_text(encoding="utf-8").splitlines():
        _line = _line.strip()
        if _line and not _line.startswith("#") and "=" in _line:
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip('"').strip("'"))

DB_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
DB_PORT = int(os.getenv("MYSQL_PORT", "3306"))
DB_USER = os.getenv("MYSQL_USER", "root")
DB_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
DB_NAME = os.getenv("MYSQL_DATABASE", "offline_pos_sync")

app = FastAPI(title="Offline-First Pharmacy POS Sync & Governance API", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:3001",
        "http://127.0.0.1:3001",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def get_db_connection():
    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        charset="utf8mb4",
        cursorclass=DictCursor,
        autocommit=False,
    )


@contextmanager
def get_db_transaction():
    conn = get_db_connection()
    try:
        cursor = conn.cursor()
        yield cursor
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def normalize_dt(value: Optional[str]) -> str:
    if not value:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    cleaned = value.replace("T", " ").replace("Z", "")
    if "." in cleaned:
        cleaned = cleaned.split(".", 1)[0]
    return cleaned[:19]


def parse_json_field(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {"value": parsed}
        except json.JSONDecodeError:
            return {"raw": raw}
    return {}


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------

class StockEventIn(BaseModel):
    event_id: str
    sale_id: Optional[str] = None
    batch_id: str
    delta_qty: int
    event_type: Literal["SALE", "RESTOCK", "ADJUSTMENT", "EXPIRY_WRITE_OFF"] = "SALE"
    lamport_clock: int = Field(..., ge=0)
    client_timestamp: Optional[str] = None


class SaleSyncIn(BaseModel):
    sale_id: str
    cashier_id: str = "CASHIER-01"
    total_amount: float = Field(..., ge=0)
    payment_method: Literal["CASH", "MPESA", "CARD"] = "CASH"
    mpesa_ref: Optional[str] = None
    client_created_at: Optional[str] = None
    lamport_clock: int = Field(..., ge=0)
    items: list[StockEventIn] = Field(default_factory=list)


class ProductMutationIn(BaseModel):
    product_id: str
    barcode: Optional[str] = None
    sku: Optional[str] = None
    name: Optional[str] = None
    category: Optional[str] = None
    unit_price: Optional[float] = Field(default=None, ge=0)
    reorder_level: Optional[int] = Field(default=None, ge=0)
    lamport_clock: int = Field(..., ge=0)
    is_deleted: bool = False


class SyncRequest(BaseModel):
    terminal_id: str
    terminal_name: str = "POS-TERM-01"
    terminal_clock: int = Field(default=0, ge=0)
    last_pull_clock: int = Field(default=0, ge=0)
    sales: list[SaleSyncIn] = Field(default_factory=list)
    standalone_stock_events: list[StockEventIn] = Field(default_factory=list)
    product_mutations: list[ProductMutationIn] = Field(default_factory=list)


class RestockBatchRequest(BaseModel):
    product_id: str
    batch_id: Optional[str] = None
    batch_number: str
    expiry_date: str  # YYYY-MM-DD
    quantity: int = Field(..., gt=0)
    cost_price: float = Field(..., ge=0)
    terminal_id: str = "MANAGER-ADMIN"


class WriteOffBatchRequest(BaseModel):
    reason: str = "Expired stock disposal"
    terminal_id: str = "MANAGER-ADMIN"
    qty_to_write_off: Optional[int] = None


class ResolveConflictRequest(BaseModel):
    resolution_note: str = "Verified by store manager"
    reconcile_qty: Optional[int] = None


# ---------------------------------------------------------------------------
# Internal Helpers
# ---------------------------------------------------------------------------

def apply_stock_event(
    cursor,
    ev: StockEventIn,
    terminal_id: str,
    server_clock: int,
    acknowledged_event_ids: list[str],
    oversold_alerts: list[dict[str, Any]],
) -> None:
    cursor.execute("SELECT event_id FROM stock_ledger WHERE event_id = %s", (ev.event_id,))
    if cursor.fetchone():
        acknowledged_event_ids.append(ev.event_id)
        return

    cursor.execute(
        """
        SELECT batch_id, product_id, batch_number, quantity_on_hand, lamport_clock
        FROM inventory_batches
        WHERE batch_id = %s
        FOR UPDATE
        """,
        (ev.batch_id,),
    )
    batch = cursor.fetchone()
    if not batch:
        raise HTTPException(status_code=404, detail=f"Batch '{ev.batch_id}' not found.")

    event_clock = max(int(ev.lamport_clock), int(batch["lamport_clock"]), server_clock)
    client_ts = normalize_dt(ev.client_timestamp)

    cursor.execute(
        """
        INSERT INTO stock_ledger (
            event_id, sale_id, batch_id, terminal_id, delta_qty,
            event_type, lamport_clock, client_timestamp
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            ev.event_id,
            ev.sale_id,
            ev.batch_id,
            terminal_id,
            int(ev.delta_qty),
            ev.event_type,
            event_clock,
            client_ts,
        ),
    )

    new_qty = int(batch["quantity_on_hand"]) + int(ev.delta_qty)
    cursor.execute(
        """
        UPDATE inventory_batches
        SET quantity_on_hand = %s, lamport_clock = GREATEST(lamport_clock, %s)
        WHERE batch_id = %s
        """,
        (new_qty, event_clock, ev.batch_id),
    )

    acknowledged_event_ids.append(ev.event_id)

    if new_qty < 0:
        conflict_id = str(uuid.uuid4())
        details = {
            "event_id": ev.event_id,
            "sale_id": ev.sale_id,
            "batch_id": ev.batch_id,
            "batch_number": batch["batch_number"],
            "product_id": batch["product_id"],
            "delta_qty": int(ev.delta_qty),
            "resulting_qty": new_qty,
            "lamport_clock": event_clock,
        }
        cursor.execute(
            """
            INSERT INTO sync_conflicts (
                conflict_id, entity_type, entity_id, terminal_id, details, resolved
            ) VALUES (%s, 'STOCK_OVERSOLD', %s, %s, %s, 0)
            """,
            (conflict_id, ev.batch_id, terminal_id, json.dumps(details)),
        )
        oversold_alerts.append({"conflict_id": conflict_id, **details})


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
def health_check():
    try:
        with get_db_transaction() as cursor:
            cursor.execute("SELECT 1 AS ok")
            cursor.fetchone()
        return {"status": "online", "db": True}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}")


@app.post("/api/v1/sync")
def sync_terminal(payload: SyncRequest):
    with get_db_transaction() as cursor:
        cursor.execute(
            "SELECT COALESCE(MAX(last_lamport_clock), 0) AS max_clk FROM pos_terminals"
        )
        db_max_clock = int(cursor.fetchone()["max_clk"])
        server_clock = max(db_max_clock, int(payload.terminal_clock), int(payload.last_pull_clock)) + 1

        cursor.execute(
            """
            INSERT INTO pos_terminals (terminal_id, terminal_name, last_lamport_clock)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
                terminal_name = VALUES(terminal_name),
                last_lamport_clock = GREATEST(last_lamport_clock, VALUES(last_lamport_clock))
            """,
            (payload.terminal_id, payload.terminal_name, server_clock),
        )

        acknowledged_sale_ids: list[str] = []
        acknowledged_event_ids: list[str] = []
        oversold_alerts: list[dict[str, Any]] = []

        # 1. Process incoming product mutations via Last-Write-Wins (Lamport clock, then terminal_id)
        for mut in payload.product_mutations:
            cursor.execute(
                """
                SELECT product_id, lamport_clock, updated_by_terminal
                FROM products
                WHERE product_id = %s
                """,
                (mut.product_id,),
            )
            existing = cursor.fetchone()
            incoming_clk = int(mut.lamport_clock)
            if not existing:
                cursor.execute(
                    """
                    INSERT INTO products (
                        product_id, barcode, sku, name, category, unit_price,
                        reorder_level, lamport_clock, updated_by_terminal, is_deleted
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        mut.product_id,
                        mut.barcode or f"BC-{mut.product_id[:8]}",
                        mut.sku or f"SKU-{mut.product_id[:8]}",
                        mut.name or "Unnamed Item",
                        mut.category,
                        float(mut.unit_price if mut.unit_price is not None else 0.0),
                        int(mut.reorder_level if mut.reorder_level is not None else 10),
                        incoming_clk,
                        payload.terminal_id,
                        1 if mut.is_deleted else 0,
                    ),
                )
            else:
                curr_clk = int(existing["lamport_clock"])
                curr_term = str(existing["updated_by_terminal"] or "")
                wins = (incoming_clk > curr_clk) or (
                    incoming_clk == curr_clk and payload.terminal_id > curr_term
                )
                if wins:
                    cursor.execute(
                        """
                        UPDATE products
                        SET barcode = COALESCE(%s, barcode),
                            sku = COALESCE(%s, sku),
                            name = COALESCE(%s, name),
                            category = COALESCE(%s, category),
                            unit_price = COALESCE(%s, unit_price),
                            reorder_level = COALESCE(%s, reorder_level),
                            lamport_clock = %s,
                            updated_by_terminal = %s,
                            is_deleted = %s
                        WHERE product_id = %s
                        """,
                        (
                            mut.barcode,
                            mut.sku,
                            mut.name,
                            mut.category,
                            mut.unit_price,
                            mut.reorder_level,
                            incoming_clk,
                            payload.terminal_id,
                            1 if mut.is_deleted else 0,
                            mut.product_id,
                        ),
                    )
                else:
                    conflict_id = str(uuid.uuid4())
                    details = {
                        "incoming_clock": incoming_clk,
                        "current_clock": curr_clk,
                        "current_terminal": curr_term,
                        "attempted_payload": mut.model_dump(),
                    }
                    cursor.execute(
                        """
                        INSERT INTO sync_conflicts (
                            conflict_id, entity_type, entity_id, terminal_id, details, resolved
                        ) VALUES (%s, 'PRODUCT', %s, %s, %s, 0)
                        """,
                        (conflict_id, mut.product_id, payload.terminal_id, json.dumps(details)),
                    )

        # 2. Process offline sales & stock events idempotently
        for sale in payload.sales:
            sale_clk = max(int(sale.lamport_clock), server_clock)
            created_ts = normalize_dt(sale.client_created_at)

            cursor.execute("SELECT sale_id FROM sales WHERE sale_id = %s", (sale.sale_id,))
            if not cursor.fetchone():
                cursor.execute(
                    """
                    INSERT INTO sales (
                        sale_id, terminal_id, cashier_id, total_amount,
                        payment_method, mpesa_ref, client_created_at, lamport_clock
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        sale.sale_id,
                        payload.terminal_id,
                        sale.cashier_id,
                        float(sale.total_amount),
                        sale.payment_method,
                        sale.mpesa_ref,
                        created_ts,
                        sale_clk,
                    ),
                )

            for ev in sale.items:
                ev_with_sale = ev.model_copy(update={"sale_id": sale.sale_id})
                apply_stock_event(
                    cursor=cursor,
                    ev=ev_with_sale,
                    terminal_id=payload.terminal_id,
                    server_clock=server_clock,
                    acknowledged_event_ids=acknowledged_event_ids,
                    oversold_alerts=oversold_alerts,
                )

            acknowledged_sale_ids.append(sale.sale_id)

        for ev in payload.standalone_stock_events:
            apply_stock_event(
                cursor=cursor,
                ev=ev,
                terminal_id=payload.terminal_id,
                server_clock=server_clock,
                acknowledged_event_ids=acknowledged_event_ids,
                oversold_alerts=oversold_alerts,
            )

        # 3. Pull delta products and batches newer than last_pull_clock
        cursor.execute(
            """
            SELECT product_id, barcode, sku, name, category, unit_price,
                   reorder_level, lamport_clock, updated_by_terminal, is_deleted
            FROM products
            WHERE lamport_clock > %s
            """,
            (int(payload.last_pull_clock),),
        )
        products = cursor.fetchall()

        cursor.execute(
            """
            SELECT batch_id, product_id, batch_number,
                   DATE_FORMAT(expiry_date, '%%Y-%%m-%%d') AS expiry_date,
                   quantity_on_hand, cost_price, lamport_clock
            FROM inventory_batches
            WHERE lamport_clock > %s
            """,
            (int(payload.last_pull_clock),),
        )
        batches = cursor.fetchall()

        return {
            "status": "ok",
            "server_clock": server_clock,
            "acknowledged_sale_ids": acknowledged_sale_ids,
            "acknowledged_event_ids": acknowledged_event_ids,
            "oversold_alerts": oversold_alerts,
            "products": products,
            "batches": batches,
        }


@app.post("/api/v1/inventory/batches/restock")
def restock_supplier_batch(payload: RestockBatchRequest):
    with get_db_transaction() as cursor:
        cursor.execute(
            "SELECT product_id, name, sku FROM products WHERE product_id = %s",
            (payload.product_id,),
        )
        product = cursor.fetchone()
        if not product:
            raise HTTPException(
                status_code=404,
                detail=f"Product '{payload.product_id}' not found.",
            )

        cursor.execute(
            "SELECT COALESCE(MAX(last_lamport_clock), 0) AS max_clk FROM pos_terminals"
        )
        next_clock = int(cursor.fetchone()["max_clk"]) + 1
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        clean_expiry = normalize_dt(payload.expiry_date)[:10]
        batch_id = (payload.batch_id or "").strip() or f"batch-{uuid.uuid4().hex[:10]}"

        cursor.execute(
            """
            INSERT INTO inventory_batches (
                batch_id, product_id, batch_number, expiry_date,
                quantity_on_hand, cost_price, lamport_clock
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                batch_number = VALUES(batch_number),
                expiry_date = VALUES(expiry_date),
                quantity_on_hand = quantity_on_hand + VALUES(quantity_on_hand),
                cost_price = VALUES(cost_price),
                lamport_clock = GREATEST(lamport_clock, VALUES(lamport_clock))
            """,
            (
                batch_id,
                payload.product_id,
                payload.batch_number.strip(),
                clean_expiry,
                int(payload.quantity),
                float(payload.cost_price),
                next_clock,
            ),
        )

        cursor.execute(
            "SELECT quantity_on_hand FROM inventory_batches WHERE batch_id = %s",
            (batch_id,),
        )
        updated_qty = int(cursor.fetchone()["quantity_on_hand"])

        cursor.execute(
            """
            INSERT INTO stock_ledger (
                event_id, sale_id, batch_id, terminal_id, delta_qty,
                event_type, lamport_clock, client_timestamp
            ) VALUES (%s, NULL, %s, %s, %s, 'RESTOCK', %s, %s)
            """,
            (
                str(uuid.uuid4()),
                batch_id,
                payload.terminal_id,
                int(payload.quantity),
                next_clock,
                now_str,
            ),
        )

        cursor.execute(
            """
            INSERT INTO pos_terminals (terminal_id, terminal_name, last_lamport_clock)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
                last_lamport_clock = GREATEST(last_lamport_clock, VALUES(last_lamport_clock))
            """,
            (payload.terminal_id, payload.terminal_id, next_clock),
        )

        return {
            "status": "restocked",
            "batch_id": batch_id,
            "product_id": payload.product_id,
            "product_name": product["name"],
            "batch_number": payload.batch_number.strip(),
            "expiry_date": clean_expiry,
            "added_qty": int(payload.quantity),
            "new_batch_qty": updated_qty,
            "lamport_clock": next_clock,
        }


@app.post("/api/v1/inventory/batches/{batch_id}/write-off")
def write_off_expired_batch(batch_id: str, payload: WriteOffBatchRequest):
    with get_db_transaction() as cursor:
        cursor.execute(
            """
            SELECT batch_id, product_id, batch_number, expiry_date,
                   quantity_on_hand, lamport_clock
            FROM inventory_batches
            WHERE batch_id = %s
            FOR UPDATE
            """,
            (batch_id,),
        )
        batch = cursor.fetchone()
        if not batch:
            raise HTTPException(status_code=404, detail=f"Batch '{batch_id}' not found.")

        current_qty = int(batch["quantity_on_hand"])
        if current_qty <= 0:
            raise HTTPException(
                status_code=400,
                detail=f"Batch '{batch_id}' has no positive stock to write off (qty={current_qty}).",
            )

        deduct_qty = (
            current_qty
            if payload.qty_to_write_off is None
            else min(max(1, int(payload.qty_to_write_off)), current_qty)
        )
        new_qty = current_qty - deduct_qty

        cursor.execute(
            "SELECT COALESCE(MAX(last_lamport_clock), 0) AS max_clk FROM pos_terminals"
        )
        next_clock = int(cursor.fetchone()["max_clk"]) + 1
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

        cursor.execute(
            """
            INSERT INTO stock_ledger (
                event_id, sale_id, batch_id, terminal_id, delta_qty,
                event_type, lamport_clock, client_timestamp
            ) VALUES (%s, NULL, %s, %s, %s, 'EXPIRY_WRITE_OFF', %s, %s)
            """,
            (
                str(uuid.uuid4()),
                batch_id,
                payload.terminal_id,
                -deduct_qty,
                next_clock,
                now_str,
            ),
        )

        cursor.execute(
            """
            UPDATE inventory_batches
            SET quantity_on_hand = %s, lamport_clock = %s
            WHERE batch_id = %s
            """,
            (new_qty, next_clock, batch_id),
        )

        cursor.execute(
            """
            INSERT INTO pos_terminals (terminal_id, terminal_name, last_lamport_clock)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
                last_lamport_clock = GREATEST(last_lamport_clock, VALUES(last_lamport_clock))
            """,
            (payload.terminal_id, payload.terminal_id, next_clock),
        )

        return {
            "status": "written_off",
            "batch_id": batch_id,
            "batch_number": batch["batch_number"],
            "written_off_qty": deduct_qty,
            "remaining_qty": new_qty,
            "lamport_clock": next_clock,
            "reason": payload.reason,
        }


@app.get("/api/v1/inventory/reorder-predictions")
def get_reorder_predictions(
    lookback_days: int = Query(default=14, ge=1, le=90),
    lead_days: int = Query(default=3, ge=1, le=30),
    target_cover_days: int = Query(default=14, ge=3, le=60),
):
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    with get_db_transaction() as cursor:
        cursor.execute(
            """
            SELECT product_id, sku, name, COALESCE(category, 'General') AS category,
                   unit_price, reorder_level
            FROM products
            WHERE is_deleted = 0
            ORDER BY name ASC
            """
        )
        products = cursor.fetchall()

        cursor.execute(
            """
            SELECT batch_id, product_id, expiry_date, quantity_on_hand, cost_price
            FROM inventory_batches
            """
        )
        batches = cursor.fetchall()

        cursor.execute(
            """
            SELECT b.product_id,
                   COALESCE(SUM(ABS(sl.delta_qty)), 0) AS units_sold
            FROM stock_ledger sl
            JOIN inventory_batches b ON sl.batch_id = b.batch_id
            WHERE sl.event_type = 'SALE'
              AND sl.delta_qty < 0
              AND sl.client_timestamp >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY)
            GROUP BY b.product_id
            """,
            (lookback_days,),
        )
        sales_by_product = {
            row["product_id"]: int(row["units_sold"]) for row in cursor.fetchall()
        }

    batches_by_product: dict[str, list[dict[str, Any]]] = {}
    for b in batches:
        batches_by_product.setdefault(b["product_id"], []).append(b)

    items = []
    for p in products:
        pid = p["product_id"]
        p_batches = batches_by_product.get(pid, [])

        usable_stock = 0
        expired_stock = 0
        costs = []
        for b in p_batches:
            qty = int(b["quantity_on_hand"])
            exp = str(b["expiry_date"])[:10]
            if b.get("cost_price") is not None and float(b["cost_price"]) > 0:
                costs.append(float(b["cost_price"]))
            if exp < today_str:
                if qty > 0:
                    expired_stock += qty
            elif qty > 0:
                usable_stock += qty

        units_sold = sales_by_product.get(pid, 0)
        daily_velocity = units_sold / float(lookback_days)

        if daily_velocity > 0:
            days_of_cover = round(usable_stock / daily_velocity, 1)
        else:
            days_of_cover = 999.0 if usable_stock > 0 else 0.0

        dynamic_reorder_point = max(
            int(p["reorder_level"]),
            math.ceil(daily_velocity * lead_days),
        )

        if usable_stock <= max(1, math.ceil(daily_velocity * lead_days)):
            urgency = "CRITICAL"
        elif usable_stock <= dynamic_reorder_point:
            urgency = "LOW"
        else:
            urgency = "HEALTHY"

        target_stock = max(dynamic_reorder_point, math.ceil(daily_velocity * target_cover_days))
        recommended_order_qty = (
            max(0, target_stock - usable_stock) if urgency != "HEALTHY" else 0
        )
        unit_cost = (
            sum(costs) / len(costs) if costs else float(p["unit_price"]) * 0.65
        )
        estimated_restock_cost = round(recommended_order_qty * unit_cost, 2)

        items.append(
            {
                "product_id": pid,
                "sku": p["sku"],
                "name": p["name"],
                "category": p["category"],
                "usable_stock": usable_stock,
                "expired_stock": expired_stock,
                "units_sold_14d": units_sold,
                "daily_velocity": round(daily_velocity, 2),
                "days_of_cover": days_of_cover,
                "dynamic_reorder_point": dynamic_reorder_point,
                "recommended_order_qty": recommended_order_qty,
                "estimated_restock_cost": estimated_restock_cost,
                "urgency": urgency,
            }
        )

    return {"items": items}


@app.get("/api/v1/admin/conflicts")
def list_conflicts(include_resolved: bool = False):
    with get_db_transaction() as cursor:
        if include_resolved:
            cursor.execute(
                """
                SELECT conflict_id, entity_type, entity_id, terminal_id,
                       details, resolved, resolution_note, created_at
                FROM sync_conflicts
                ORDER BY created_at DESC
                """
            )
        else:
            cursor.execute(
                """
                SELECT conflict_id, entity_type, entity_id, terminal_id,
                       details, resolved, resolution_note, created_at
                FROM sync_conflicts
                WHERE resolved = 0
                ORDER BY created_at DESC
                """
            )
        rows = cursor.fetchall()
        conflicts = []
        for r in rows:
            conflicts.append(
                {
                    "conflict_id": r["conflict_id"],
                    "entity_type": r["entity_type"],
                    "entity_id": r["entity_id"],
                    "terminal_id": r["terminal_id"],
                    "details": parse_json_field(r["details"]),
                    "resolved": bool(r["resolved"]),
                    "resolution_note": r["resolution_note"],
                    "created_at": str(r["created_at"]),
                }
            )
        return {"conflicts": conflicts}


@app.post("/api/v1/admin/conflicts/{conflict_id}/resolve")
def resolve_conflict(conflict_id: str, payload: ResolveConflictRequest):
    with get_db_transaction() as cursor:
        cursor.execute(
            """
            SELECT conflict_id, entity_type, entity_id, resolved
            FROM sync_conflicts
            WHERE conflict_id = %s
            FOR UPDATE
            """,
            (conflict_id,),
        )
        conflict = cursor.fetchone()
        if not conflict:
            raise HTTPException(
                status_code=404, detail=f"Conflict '{conflict_id}' not found."
            )

        reconciled_delta = 0
        if (
            conflict["entity_type"] == "STOCK_OVERSOLD"
            and payload.reconcile_qty is not None
            and int(payload.reconcile_qty) != 0
        ):
            reconciled_delta = int(payload.reconcile_qty)
            batch_id = conflict["entity_id"]

            cursor.execute(
                """
                SELECT batch_id, quantity_on_hand, lamport_clock
                FROM inventory_batches
                WHERE batch_id = %s
                FOR UPDATE
                """,
                (batch_id,),
            )
            batch = cursor.fetchone()
            if not batch:
                raise HTTPException(
                    status_code=404,
                    detail=f"Target batch '{batch_id}' not found for reconciliation.",
                )

            cursor.execute(
                "SELECT COALESCE(MAX(last_lamport_clock), 0) AS max_clk FROM pos_terminals"
            )
            next_clock = int(cursor.fetchone()["max_clk"]) + 1
            now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            updated_qty = int(batch["quantity_on_hand"]) + reconciled_delta

            cursor.execute(
                """
                INSERT INTO stock_ledger (
                    event_id, sale_id, batch_id, terminal_id, delta_qty,
                    event_type, lamport_clock, client_timestamp
                ) VALUES (%s, NULL, %s, 'MANAGER-ADMIN', %s, 'ADJUSTMENT', %s, %s)
                """,
                (
                    str(uuid.uuid4()),
                    batch_id,
                    reconciled_delta,
                    next_clock,
                    now_str,
                ),
            )

            cursor.execute(
                """
                UPDATE inventory_batches
                SET quantity_on_hand = %s, lamport_clock = %s
                WHERE batch_id = %s
                """,
                (updated_qty, next_clock, batch_id),
            )

        cursor.execute(
            """
            UPDATE sync_conflicts
            SET resolved = 1, resolution_note = %s
            WHERE conflict_id = %s
            """,
            (payload.resolution_note, conflict_id),
        )

        return {
            "status": "resolved",
            "conflict_id": conflict_id,
            "reconciled_delta": reconciled_delta,
            "resolution_note": payload.resolution_note,
        }