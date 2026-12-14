from datetime import datetime
from decimal import Decimal
from typing import List, Literal, Optional
from pydantic import BaseModel, Field


class StockDeltaEvent(BaseModel):
    event_id: str = Field(..., min_length=36, max_length=36)
    sale_id: Optional[str] = None
    batch_id: str
    delta_qty: int  # Negative for SALE / EXPIRY_WRITE_OFF, positive for RESTOCK
    event_type: Literal["SALE", "RESTOCK", "ADJUSTMENT", "EXPIRY_WRITE_OFF"]
    lamport_clock: int = Field(..., ge=1)
    client_timestamp: datetime


class OfflineSalePayload(BaseModel):
    sale_id: str = Field(..., min_length=36, max_length=36)
    cashier_id: str
    total_amount: Decimal
    payment_method: Literal["CASH", "MPESA", "CARD"]
    mpesa_ref: Optional[str] = None
    client_created_at: datetime
    lamport_clock: int = Field(..., ge=1)
    items: List[StockDeltaEvent]


class ProductMutation(BaseModel):
    product_id: str
    barcode: str
    sku: str
    name: str
    category: Optional[str] = None
    unit_price: Decimal
    reorder_level: int = 10
    lamport_clock: int = Field(..., ge=1)
    is_deleted: bool = False


class SyncPushRequest(BaseModel):
    terminal_id: str
    terminal_name: str
    terminal_clock: int = Field(..., ge=0)
    last_pull_clock: int = Field(..., ge=0)
    sales: List[OfflineSalePayload] = []
    standalone_stock_events: List[StockDeltaEvent] = []
    product_mutations: List[ProductMutation] = []


class SyncPushResponse(BaseModel):
    server_clock: int
    acknowledged_event_ids: List[str]
    acknowledged_sale_ids: List[str]
    oversold_alerts: List[dict]
    updated_products: List[dict]
    updated_batches: List[dict]