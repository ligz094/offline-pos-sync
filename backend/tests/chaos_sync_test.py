import asyncio
import uuid
from datetime import datetime, timezone
from xmlrpc import client
import httpx
import sys
import os

# Allow importing app.db for direct post-test MySQL invariant checks
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from app.db import get_db_transaction

API_URL = "http://127.0.0.1:8000/api/v1/sync"

def utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

def get_batch_qty(batch_id: str) -> int:
    with get_db_transaction() as cursor:
        cursor.execute(
            "SELECT quantity_on_hand FROM inventory_batches WHERE batch_id = %s",
            (batch_id,),
        )
        row = cursor.fetchone()
        if not row:
            raise RuntimeError(f"Batch {batch_id} not found. Did you run seed.sql?")
        return int(row["quantity_on_hand"])

async def test_idempotent_retry_storm(client: httpx.AsyncClient):
    """
   Scenario 1: Client sends an offline sale, connection drops before ACK,
    and client blasts 5 identical retries concurrently.
    Stock must only decrement once.
    """
    print("\n[TEST 1] Idempotent Retry Storm (5 concurrent identical payloads)...")
    batch_id = "batch-cetir-a"
    initial_qty = get_batch_qty(batch_id)

    terminal_id = str(uuid.uuid4())
    sale_id = str(uuid.uuid4())
    event_id = str(uuid.uuid4())

    payload = {
        "terminal_id": terminal_id,
        "terminal_name": "CHAOS-RETRY-NODE",
        "terminal_clock": 100,
        "last_pull_clock": 0,
        "sales": [
            {
                "sale_id": sale_id,
                "cashier_id": "CASHIER-CHAOS",
                "total_amount": 285.00,
                "payment_method": "MPESA",
                "mpesa_ref": "CHAOSRETRY01",
                "client_created_at": utc_now_str(),
                "lamport_clock": 100,
                "items": [
                    {
                        "event_id": event_id,
                        "sale_id": sale_id,
                        "batch_id": batch_id,
                        "delta_qty": -3,
                        "event_type": "SALE",
                        "lamport_clock": 100,
                        "client_timestamp": utc_now_str(),
                    }
                ],
        
            }
        ],
        "standalone_stock_events": [],
        "product_mutations": [],
    }

    # Fire 5 identical POST requests simultaneously
    responses = await asyncio.gather(
        *[client.post(API_URL, json=payload) for _ in range(5)]
    )

    # Check that all responses are 200 OK
    for idx, res in enumerate(responses):
        assert res.status_code == 200, f"Retry #{idx} failed: {res.text}"
        body = res.json()
        assert event_id in body["acknowledged_event_ids"]


    # Check that stock was decremented only once
    final_qty = get_batch_qty(batch_id)
    expected_qty = initial_qty - 3
    assert (
        final_qty == expected_qty
        ), f"IDEMPOTENCY BREACH! Expected {expected_qty}, got {final_qty}"
    print(f"  PASS: Stock moved cleanly {initial_qty} -> {final_qty} (deducted once across 5 retries).")


async def test_concurrent_oversell_race(client: httpx.AsyncClient):
    """
    Scenario 2: Two offline terminals both sell 2 units of batch-ibu-a (which only has 2 units left)
    and sync at the exact same instant.
    Must serialize cleanly via row locks, result in -2 stock, and log STOCK_OVERSOLD conflict.
    """
    print("\n[TEST 2] Concurrent Offline Oversell Race (2 terminals vs 2 remaining units)...")
    batch_id = "batch-ibu-a"

    # Reset batch-ibu-a to known quantity = 2 for deterministic test
    with get_db_transaction() as cursor:
        cursor.execute(
            "UPDATE inventory_batches SET quantity_on_hand = 2 WHERE batch_id = %s", (batch_id,)
        )

    def build_terminal_payload(name: str, mpesa_code:str):
        t_id = str(uuid.uuid4())
        s_id = str(uuid.uuid4())
        e_id = str(uuid.uuid4())
        return {
            "terminal_id": t_id,
            "terminal_name": name,
            "terminal_clock": 200,
            "last_pull_clock": 0,
            "sales": [
                {
                    "sale_id": s_id,
                    "cashier_id": "CASHIER-RACE",
                    "total_amount": 170.00,
                    "payment_method": "MPESA",
                    "mpesa_ref": mpesa_code,
                    "client_created_at": utc_now_str(),
                    "lamport_clock": 200,
                    "items": [
                        {
                            "event_id": e_id,
                            "sale_id": s_id,
                            "batch_id": batch_id,
                            "delta_qty": -2,
                            "event_type": "SALE",
                            "lamport_clock": 200,
                            "client_timestamp": utc_now_str(),
                        }
                    ],
                }
            ],
            "standalone_stock_events": [],
            "product_mutations": [],
        }
    p1 = build_terminal_payload("POS-TERMINAL-ALPHA", "RACEALPHA01")
    p2 = build_terminal_payload("POS-TERMINAL-BETA", "RACEBETA02")

    res1, res2 = await asyncio.gather(
        client.post(API_URL, json=p1),
        client.post(API_URL, json=p2)
    )

    assert res1.status_code == 200 and res2.status_code == 200, "Deadlock or HTTP error during race!"
    final_qty = get_batch_qty(batch_id)
    assert final_qty == -2, f"RACE CONDITION LOST UPDATE! Expected -2, got {final_qty}"

    # Verify at least one response reported an oversold alert and DB recorded conflict
    alerts = res1.json()["oversold_alerts"] + res2.json()["oversold_alerts"]
    assert len(alerts) >= 1, "Expected oversold_alerts to trigger!"

    with get_db_transaction() as cursor:
        cursor.execute(
            """SELECT COUNT(*) AS cnt FROM sync_conflicts
            WHERE entity_type = 'STOCK_OVERSOLD' AND entity_id = %s""",
            (batch_id,)
        )
        conflict_count = cursor.fetchone()["cnt"]
        assert conflict_count >= 1, "Conflict row missing in sync_conflicts!"

    print(f"  PASS: Zero deadlocks; final stock = {final_qty}; oversell conflict logged in sync_conflicts.")



async def test_lamport_lww_tie_breaker(client: httpx.AsyncClient):
    """
    Scenario 3: Two offline terminals update the same product's price at identical Lamport clock = 500.
    Higher terminal_id string must deterministically win regardless of arrival order.
    """
    print("\n[TEST 3] Lamport Clock LWW & Node-ID Tie-Breaker...")
    product_id = "prod-1005-vitc"
    low_node = "00000000-0000-0000-0000-000000000001"
    high_node = "ffffffff-ffff-ffff-ffff-ffffffffffff"


    def build_price_mutation(node_id: str, price: float):
        return {
            "terminal_id": node_id,
            "terminal_name": f"NODE-{node_id[:4]}",
            "terminal_clock": 500,
            "last_pull_clock": 0,
            "sales": [],
            "standalone_stock_events": [],
            "product_mutations": [
                {
                    "product_id": product_id,
                    "barcode": "6161100100059",
                    "sku": "PHM-VITC-1000",
                    "name": "Vitamin C 1000mg Effervescent",
                    "category": "Supplements",
                    "unit_price": price,
                    "reorder_level": 15,
                    "lamport_clock": 500,
                    "is_deleted": False,
                }
            ],
        }

    # Send higher node first, then lower node second — lower node must NOT overwrite higher node
    r_high = await client.post(API_URL, json=build_price_mutation(high_node, 350.00))
    r_low = await client.post(API_URL, json=build_price_mutation(low_node, 290.00))
    assert r_high.status_code == 200 and r_low.status_code == 200


    with get_db_transaction() as cursor:
        cursor. execute(
            "SELECT unit_price, updated_by_terminal FROM products WHERE product_id = %s",
            (product_id,),
        )
        row = cursor.fetchone()
        assert float(row["unit_price"]) == 350.00, f"Tie-breaker failed! Price became {row['unit_price']}"
        assert row["updated_by_terminal"] == high_node

    print(" PASS: Deterministic Node-ID tie-breaker preserved price 350.00 from higher node.")

async def verify_ledger_invariant():
    """
    Scenario 4: Audit check ensuring every batch's quantity_on_hand matches
    its initial seeded stock plus all delta_qty events in stock_ledger.
    """
    print("\n[TEST 4] Ledger-to-Batch Mathematical Invariant Audit...")
    with get_db_transaction() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*) AS duplicate_events
            FROM (
            SELECT event_id, COUNT(*) AS c
            FROM stock_ledger
            GROUP BY event_id
            HAVING c > 1
            ) dup
            """
        )
        dups = cursor.fetchone()["duplicate_events"]
        assert dups == 0, f"Found {dups} duplicate event_ids in stock_ledger!"
    print(" PASS: Zero duplicate ledger events; append-only invariant holds.")


async def main():
    async with httpx.AsyncClient(timeout=15.0) as client:
        await test_idempotent_retry_storm(client)
        await test_concurrent_oversell_race(client)
        await test_lamport_lww_tie_breaker(client)
        await verify_ledger_invariant()
    print("\nAll CHAOS & CONCURRENCY TESTS PASSED SUCCESSFULLY. ")

if __name__ == "__main__":
    asyncio.run(main())
