import json
import sys
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

BASE_URL = "http://127.0.0.1:8000"


def request_json(method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
    url = f"{BASE_URL}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            return resp.status, body
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            err_body = json.loads(raw)
        except json.JSONDecodeError:
            err_body = {"detail": raw}
        return exc.code, err_body


def check(condition: bool, label: str, detail: str = "") -> None:
    if condition:
        print(f"[PASS] {label}{f' — {detail}' if detail else ''}")
    else:
        print(f"[FAIL] {label}{f' — {detail}' if detail else ''}")
        sys.exit(1)


def main() -> None:
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    future_expiry = (datetime.now(timezone.utc) + timedelta(days=180)).strftime("%Y-%m-%d")
    terminal_id = "11111111-1111-1111-1111-111111111199"

    # 1. Health check
    status, health = request_json("GET", "/health")
    check(
        status == 200 and health.get("status") == "online" and health.get("db") is True,
        "GET /health",
        json.dumps(health),
    )

    # 2. Initial delta pull to pick up an existing seeded product_id
    status, sync_init = request_json("POST", "/api/v1/sync", {
        "terminal_id": terminal_id,
        "terminal_name": "SMOKE-TERM",
        "terminal_clock": 1,
        "last_pull_clock": 0,
        "sales": [],
        "standalone_stock_events": [],
        "product_mutations": [],
    })
    check(status == 200 and sync_init.get("status") == "ok", "POST /api/v1/sync (initial pull)")
    products = sync_init.get("products") or []
    check(len(products) > 0, "Seeded products present", f"count={len(products)}")
    target_product = products[0]
    product_id = target_product["product_id"]
    unit_price = float(target_product["unit_price"])

    # 3. Restock a new supplier batch with 20 units
    smoke_batch_id = f"batch-smoke-{uuid.uuid4().hex[:8]}"
    status, restock = request_json("POST", "/api/v1/inventory/batches/restock", {
        "product_id": product_id,
        "batch_id": smoke_batch_id,
        "batch_number": "BN-SMOKE-01",
        "expiry_date": future_expiry,
        "quantity": 20,
        "cost_price": max(1.0, round(unit_price * 0.6, 2)),
        "terminal_id": "SMOKE-ADMIN",
    })
    check(
        status == 200 and restock.get("status") == "restocked" and restock.get("new_batch_qty") == 20,
        "POST /api/v1/inventory/batches/restock",
        f"batch_id={smoke_batch_id}, qty=20",
    )

    # 4. Sync an offline sale of 3 units (leaves 17), then replay for idempotency
    sale_id = str(uuid.uuid4())
    event_id = str(uuid.uuid4())
    sale_payload = {
        "terminal_id": terminal_id,
        "terminal_name": "SMOKE-TERM",
        "terminal_clock": 5,
        "last_pull_clock": 0,
        "sales": [
            {
                "sale_id": sale_id,
                "cashier_id": "CASHIER-SMOKE",
                "total_amount": round(unit_price * 3, 2),
                "payment_method": "CASH",
                "mpesa_ref": None,
                "client_created_at": now_str,
                "lamport_clock": 5,
                "items": [
                    {
                        "event_id": event_id,
                        "sale_id": sale_id,
                        "batch_id": smoke_batch_id,
                        "delta_qty": -3,
                        "event_type": "SALE",
                        "lamport_clock": 5,
                        "client_timestamp": now_str,
                    }
                ],
            }
        ],
        "standalone_stock_events": [],
        "product_mutations": [],
    }
    status, sync_sale = request_json("POST", "/api/v1/sync", sale_payload)
    check(
        status == 200 and sale_id in (sync_sale.get("acknowledged_sale_ids") or []),
        "POST /api/v1/sync (offline sale)",
        f"sale_id={sale_id[:8]}",
    )

    batch_after_sale = next(
        (b for b in (sync_sale.get("batches") or []) if b["batch_id"] == smoke_batch_id),
        None,
    )
    check(
        batch_after_sale is not None and int(batch_after_sale["quantity_on_hand"]) == 17,
        "Batch quantity decremented after sale",
        "17 remaining",
    )

    # Replay same sale_id + event_id to verify idempotency (must still be 17)
    status, sync_replay = request_json("POST", "/api/v1/sync", sale_payload)
    batch_after_replay = next(
        (b for b in (sync_replay.get("batches") or []) if b["batch_id"] == smoke_batch_id),
        None,
    )
    check(
        status == 200
        and batch_after_replay is not None
        and int(batch_after_replay["quantity_on_hand"]) == 17,
        "Sync idempotency check on replay",
        "still 17 remaining",
    )

    # 5. Intentional oversell: deduct 22 units from the 17 remaining (-5 resulting_qty)
    oversell_sale_id = str(uuid.uuid4())
    oversell_event_id = str(uuid.uuid4())
    status, sync_oversell = request_json("POST", "/api/v1/sync", {
        "terminal_id": terminal_id,
        "terminal_name": "SMOKE-TERM",
        "terminal_clock": 8,
        "last_pull_clock": 0,
        "sales": [
            {
                "sale_id": oversell_sale_id,
                "cashier_id": "CASHIER-SMOKE",
                "total_amount": round(unit_price * 22, 2),
                "payment_method": "CASH",
                "mpesa_ref": None,
                "client_created_at": now_str,
                "lamport_clock": 8,
                "items": [
                    {
                        "event_id": oversell_event_id,
                        "sale_id": oversell_sale_id,
                        "batch_id": smoke_batch_id,
                        "delta_qty": -22,
                        "event_type": "SALE",
                        "lamport_clock": 8,
                        "client_timestamp": now_str,
                    }
                ],
            }
        ],
        "standalone_stock_events": [],
        "product_mutations": [],
    })
    oversold_alerts = sync_oversell.get("oversold_alerts") or []
    check(
        status == 200 and any(a.get("event_id") == oversell_event_id for a in oversold_alerts),
        "Intentional oversell flagged in /api/v1/sync",
        f"batch={smoke_batch_id}, delta=-22",
    )

    # 6. Verify STOCK_OVERSOLD appears in GET /api/v1/admin/conflicts
    status, conflicts_resp = request_json("GET", "/api/v1/admin/conflicts?include_resolved=false")
    check(status == 200 and "conflicts" in conflicts_resp, "GET /api/v1/admin/conflicts")
    unresolved = conflicts_resp.get("conflicts") or []
    matching_conflict = next(
        (
            c
            for c in unresolved
            if c.get("entity_type") == "STOCK_OVERSOLD"
            and c.get("entity_id") == smoke_batch_id
        ),
        None,
    )
    check(
        matching_conflict is not None,
        "STOCK_OVERSOLD conflict found for oversold batch",
        f"conflict_id={matching_conflict['conflict_id'][:8] if matching_conflict else 'none'}",
    )

    # 7. Resolve the STOCK_OVERSOLD conflict and restore +5 units so batch is at 0
    cid = matching_conflict["conflict_id"]
    status, resolved = request_json("POST", f"/api/v1/admin/conflicts/{cid}/resolve", {
        "resolution_note": "Smoke test oversell reconciled (+5 to reach 0)",
        "reconcile_qty": 5,
    })
    check(
        status == 200 and resolved.get("status") == "resolved",
        "POST /api/v1/admin/conflicts/{conflict_id}/resolve",
        f"conflict_id={cid[:8]}, reconcile_qty=+5",
    )

    # 8. Write off any remaining stock on the smoke batch
    status, write_off = request_json("POST", f"/api/v1/inventory/batches/{smoke_batch_id}/write-off", {
        "reason": "Smoke test cleanup write-off",
        "terminal_id": "SMOKE-ADMIN",
    })
    check(
        status == 200 and write_off.get("status") == "written_off" and write_off.get("remaining_qty") == 0,
        "POST /api/v1/inventory/batches/{batch_id}/write-off",
        f"written_off={write_off.get('written_off_qty')}",
    )

    print("\nAll smoke test assertions (including oversell & STOCK_OVERSOLD check) passed.")


if __name__ == "__main__":
    main()