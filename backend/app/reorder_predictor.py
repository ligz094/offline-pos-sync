import math
from typing import List


def compute_reorder_recommendations(
    cursor,
    lookback_days: int = 14,
    supplier_lead_days: int = 3,
    target_cover_days: int = 14,
) -> List[dict]:
    """
    Calculates daily sales velocity, days-of-cover, and recommended order quantities
    by joining active non-expired batch stock with recent SALE ledger deltas.
    """
    cursor.execute(
        """
        SELECT
            p.product_id,
            p.sku,
            p.name,
            p.category,
            p.reorder_level,
            COALESCE(SUM(CASE WHEN b.expiry_date >= CURDATE() THEN b.quantity_on_hand ELSE 0 END), 0) AS usable_stock,
            COALESCE(SUM(CASE WHEN b.expiry_date < CURDATE() THEN b.quantity_on_hand ELSE 0 END), 0) AS expired_stock,
            COALESCE(MAX(b.cost_price), 0) AS latest_unit_cost
        FROM products p
        LEFT JOIN inventory_batches b ON p.product_id = b.product_id
        WHERE p.is_deleted = FALSE
        GROUP BY p.product_id, p.sku, p.name, p.category, p.reorder_level
        """
    )
    products = cursor.fetchall()

    # Fetch total units sold per product over the lookback window
    cursor.execute(
        """
        SELECT
            b.product_id,
            COALESCE(SUM(ABS(sl.delta_qty)), 0) AS units_sold
        FROM stock_ledger sl
        JOIN inventory_batches b ON sl.batch_id = b.batch_id
        WHERE sl.event_type = 'SALE'
          AND sl.client_timestamp >= DATE_SUB(NOW(), INTERVAL %s DAY)
        GROUP BY b.product_id
        """,
        (lookback_days,),
    )
    sales_map = {row["product_id"]: int(row["units_sold"]) for row in cursor.fetchall()}

    recommendations = []
    for prod in products:
        pid = prod["product_id"]
        usable_stock = int(prod["usable_stock"])
        units_sold = sales_map.get(pid, 0)
        daily_velocity = round(units_sold / max(lookback_days, 1), 2)

        if daily_velocity > 0:
            days_of_cover = round(usable_stock / daily_velocity, 1)
        else:
            days_of_cover = 999.0 if usable_stock > 0 else 0.0

        # Safety stock covers supplier lead time + 50% demand spike buffer
        dynamic_reorder_point = max(
            int(prod["reorder_level"]),
            math.ceil(daily_velocity * supplier_lead_days * 1.5),
        )

        needs_reorder = usable_stock <= dynamic_reorder_point
        target_stock = max(dynamic_reorder_point, math.ceil(daily_velocity * target_cover_days))
        recommended_order_qty = max(0, target_stock - usable_stock) if needs_reorder else 0

        if usable_stock <= 0 or days_of_cover <= supplier_lead_days:
            urgency = "CRITICAL"
        elif needs_reorder:
            urgency = "LOW"
        else:
            urgency = "HEALTHY"

        recommendations.append(
            {
                "product_id": pid,
                "sku": prod["sku"],
                "name": prod["name"],
                "category": prod["category"],
                "usable_stock": usable_stock,
                "expired_stock": int(prod["expired_stock"]),
                "units_sold_14d": units_sold,
                "daily_velocity": daily_velocity,
                "days_of_cover": days_of_cover,
                "dynamic_reorder_point": dynamic_reorder_point,
                "recommended_order_qty": recommended_order_qty,
                "estimated_restock_cost": round(
                    recommended_order_qty * float(prod["latest_unit_cost"]), 2
                ),
                "urgency": urgency,
            }
        )

    urgency_rank = {"CRITICAL": 0, "LOW": 1, "HEALTHY": 2}
    recommendations.sort(key=lambda r: (urgency_rank[r["urgency"]], r["days_of_cover"]))
    return recommendations