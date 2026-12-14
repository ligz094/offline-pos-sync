import json
import uuid
from typing import Dict, List, Set
from app.schemas import ProductMutation, StockDeltaEvent, SyncPushRequest


class LamportClock:
    """Stateless helper implementing Lamport causal ordering rules."""

    @staticmethod
    def merge(local_clock: int, incoming_clock: int) -> int:
        return max(local_clock, incoming_clock) + 1


def reconcile_sync_batch(cursor, payload: SyncPushRequest) -> dict:
    # 1. Lock or register the terminal node row to serialize syncs per terminal
    cursor.execute(
        """
        INSERT INTO pos_terminals (terminal_id, terminal_name, last_lamport_clock)
        VALUES (%s, %s, %s)
        ON DUPLICATE KEY UPDATE terminal_name = VALUES(terminal_name)
        """,
        (payload.terminal_id, payload.terminal_name, payload.terminal_clock),
    )

    cursor.execute(
        "SELECT last_lamport_clock FROM pos_terminals WHERE terminal_id = %s FOR UPDATE",
        (payload.terminal_id,),
    )
    terminal_row = cursor.fetchone()
    current_server_clock = LamportClock.merge(
        terminal_row["last_lamport_clock"], payload.terminal_clock
    )

    # 2. Reconcile Product Catalog Mutations using Lamport LWW + Node-ID Tie-Breaker
    for prod in payload.product_mutations:
        current_server_clock = LamportClock.merge(current_server_clock, prod.lamport_clock)
        _apply_product_lww(cursor, prod, payload.terminal_id)

    # 3. Collect all stock delta events (from sales + standalone adjustments)
    all_events: List[StockDeltaEvent] = []
    for sale in payload.sales:
        current_server_clock = LamportClock.merge(current_server_clock, sale.lamport_clock)
        for item in sale.items:
            item.sale_id = sale.sale_id
            all_events.append(item)

    for ev in payload.standalone_stock_events:
        current_server_clock = LamportClock.merge(current_server_clock, ev.lamport_clock)
        all_events.append(ev)

    # 4. Acquire deterministic row-level locks on all referenced inventory_batches
    unique_batch_ids = sorted({ev.batch_id for ev in all_events})
    locked_batches: Dict[str, dict] = {}
    if unique_batch_ids:
        placeholders = ", ".join(["%s"] * len(unique_batch_ids))
        cursor.execute(
            f"""
            SELECT batch_id, product_id, batch_number, quantity_on_hand, lamport_clock
            FROM inventory_batches
            WHERE batch_id IN ({placeholders})
            ORDER BY batch_id ASC
            FOR UPDATE
            """,
            tuple(unique_batch_ids),
        )
        for row in cursor.fetchall():
            locked_batches[row["batch_id"]] = row

    # 5. Apply Stock Deltas Idempotently
    acked_events: List[str] = []
    oversold_sales: Set[str] = set()
    oversold_alerts: List[dict] = []

    for ev in all_events:
        # Check if event_id already exists (idempotency guard)
        cursor.execute(
            "SELECT event_id FROM stock_ledger WHERE event_id = %s",
            (ev.event_id,),
        )
        if cursor.fetchone():
            acked_events.append(ev.event_id)
            continue

        batch = locked_batches.get(ev.batch_id)
        if not batch:
            raise ValueError(f"Unknown batch_id referenced in sync event: {ev.batch_id}")

        new_qty = batch["quantity_on_hand"] + ev.delta_qty
        batch["quantity_on_hand"] = new_qty
        new_batch_clock = LamportClock.merge(batch["lamport_clock"], ev.lamport_clock)
        batch["lamport_clock"] = new_batch_clock

        # Update batch stock and clock
        cursor.execute(
            """
            UPDATE inventory_batches
            SET quantity_on_hand = %s, lamport_clock = %s
            WHERE batch_id = %s
            """,
            (new_qty, new_batch_clock, ev.batch_id),
        )

        # Append immutable ledger entry
        cursor.execute(
            """
            INSERT INTO stock_ledger (
                event_id, sale_id, batch_id, terminal_id,
                delta_qty, event_type, lamport_clock, client_timestamp
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                ev.event_id,
                ev.sale_id,
                ev.batch_id,
                payload.terminal_id,
                ev.delta_qty,
                ev.event_type,
                ev.lamport_clock,
                ev.client_timestamp,
            ),
        )
        acked_events.append(ev.event_id)

        # Flag oversold conflict if offline concurrency drove stock negative
        if new_qty < 0:
            if ev.sale_id:
                oversold_sales.add(ev.sale_id)
            conflict_details = {
                "batch_id": ev.batch_id,
                "batch_number": batch["batch_number"],
                "event_id": ev.event_id,
                "delta_qty": ev.delta_qty,
                "resulting_qty": new_qty,
            }
            oversold_alerts.append(conflict_details)
            cursor.execute(
                """
                INSERT INTO sync_conflicts (
                    conflict_id, entity_type, entity_id, terminal_id, details
                ) VALUES (%s, 'STOCK_OVERSOLD', %s, %s, %s)
                """,
                (
                    str(uuid.uuid4()),
                    ev.batch_id,
                    payload.terminal_id,
                    json.dumps(conflict_details),
                ),
            )

    # 6. Insert/Acknowledge Offline Sales Headers
    acked_sales: List[str] = []
    for sale in payload.sales:
        status = "FLAGGED_OVERSOLD" if sale.sale_id in oversold_sales else "SYNCED"
        cursor.execute(
            """
            INSERT IGNORE INTO sales (
                sale_id, terminal_id, cashier_id, total_amount,
                payment_method, mpesa_ref, client_created_at,
                lamport_clock, sync_status
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                sale.sale_id,
                payload.terminal_id,
                sale.cashier_id,
                sale.total_amount,
                sale.payment_method,
                sale.mpesa_ref,
                sale.client_created_at,
                sale.lamport_clock,
                status,
            ),
        )
        acked_sales.append(sale.sale_id)

    # 7. Persist updated server clock for this terminal
    cursor.execute(
        "UPDATE pos_terminals SET last_lamport_clock = %s WHERE terminal_id = %s",
        (current_server_clock, payload.terminal_id),
    )

    # 8. Pull server deltas newer than client's last_pull_clock
    cursor.execute(
        """
        SELECT product_id, barcode, sku, name, category, unit_price,
               reorder_level, lamport_clock, is_deleted
        FROM products
        WHERE lamport_clock > %s
        """,
        (payload.last_pull_clock,),
    )
    updated_products = cursor.fetchall()

    cursor.execute(
        """
        SELECT batch_id, product_id, batch_number, expiry_date,
               quantity_on_hand, cost_price, lamport_clock
        FROM inventory_batches
        WHERE lamport_clock > %s
        """,
        (payload.last_pull_clock,),
    )
    updated_batches = cursor.fetchall()

    return {
        "server_clock": current_server_clock,
        "acknowledged_event_ids": acked_events,
        "acknowledged_sale_ids": acked_sales,
        "oversold_alerts": oversold_alerts,
        "updated_products": updated_products,
        "updated_batches": updated_batches,
    }


def _apply_product_lww(cursor, prod: ProductMutation, terminal_id: str) -> None:
    """Applies Last-Write-Wins via Lamport clock with deterministic terminal_id tie-breaking."""
    cursor.execute(
        """
        SELECT lamport_clock, updated_by_terminal
        FROM products
        WHERE product_id = %s
        FOR UPDATE
        """,
        (prod.product_id,),
    )
    existing = cursor.fetchone()

    if not existing:
        cursor.execute(
            """
            INSERT INTO products (
                product_id, barcode, sku, name, category, unit_price,
                reorder_level, lamport_clock, updated_by_terminal, is_deleted
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                prod.product_id,
                prod.barcode,
                prod.sku,
                prod.name,
                prod.category,
                prod.unit_price,
                prod.reorder_level,
                prod.lamport_clock,
                terminal_id,
                prod.is_deleted,
            ),
        )
        return

    incoming_wins = (prod.lamport_clock > existing["lamport_clock"]) or (
        prod.lamport_clock == existing["lamport_clock"]
        and terminal_id > existing["updated_by_terminal"]
    )

    if incoming_wins:
        cursor.execute(
            """
            UPDATE products
            SET barcode = %s, sku = %s, name = %s, category = %s,
                unit_price = %s, reorder_level = %s, lamport_clock = %s,
                updated_by_terminal = %s, is_deleted = %s
            WHERE product_id = %s
            """,
            (
                prod.barcode,
                prod.sku,
                prod.name,
                prod.category,
                prod.unit_price,
                prod.reorder_level,
                prod.lamport_clock,
                terminal_id,
                prod.is_deleted,
                prod.product_id,
            ),
        )