CREATE DATABASE IF NOT EXISTS offline_pos_sync
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE offline_pos_sync;

-- 1. Product Catalog (supports Last-Write-Wins via lamport_clock + updated_by_terminal)
CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(64) NOT NULL PRIMARY KEY,
    barcode VARCHAR(64) NOT NULL,
    sku VARCHAR(64) NOT NULL,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(100) NULL,
    unit_price DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    reorder_level INT NOT NULL DEFAULT 10,
    lamport_clock BIGINT UNSIGNED NOT NULL DEFAULT 0,
    updated_by_terminal VARCHAR(64) NOT NULL DEFAULT '',
    is_deleted TINYINT(1) NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY uq_products_barcode (barcode),
    UNIQUE KEY uq_products_sku (sku),
    KEY idx_products_clock (lamport_clock),
    KEY idx_products_category (category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Inventory Batches (used by FEFO allocation, restock, and expiry write-offs)
CREATE TABLE IF NOT EXISTS inventory_batches (
    batch_id VARCHAR(64) NOT NULL PRIMARY KEY,
    product_id VARCHAR(64) NOT NULL,
    batch_number VARCHAR(100) NOT NULL,
    expiry_date DATE NOT NULL,
    quantity_on_hand INT NOT NULL DEFAULT 0,
    cost_price DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    lamport_clock BIGINT UNSIGNED NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    KEY idx_batches_product_fefo (product_id, expiry_date, batch_id),
    KEY idx_batches_clock (lamport_clock),
    CONSTRAINT fk_batches_product
        FOREIGN KEY (product_id) REFERENCES products (product_id)
        ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. POS Terminals & Lamport Clock Tracker
CREATE TABLE IF NOT EXISTS pos_terminals (
    terminal_id VARCHAR(64) NOT NULL PRIMARY KEY,
    terminal_name VARCHAR(100) NOT NULL,
    last_lamport_clock BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_seen_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    KEY idx_terminals_clock (last_lamport_clock)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. Completed Sales Headers (idempotent by sale_id)
CREATE TABLE IF NOT EXISTS sales (
    sale_id VARCHAR(64) NOT NULL PRIMARY KEY,
    terminal_id VARCHAR(64) NOT NULL,
    cashier_id VARCHAR(64) NOT NULL DEFAULT 'CASHIER-01',
    total_amount DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    payment_method ENUM('CASH', 'MPESA', 'CARD') NOT NULL DEFAULT 'CASH',
    mpesa_ref VARCHAR(64) NULL,
    client_created_at DATETIME NOT NULL,
    lamport_clock BIGINT UNSIGNED NOT NULL DEFAULT 0,
    synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    KEY idx_sales_terminal (terminal_id),
    KEY idx_sales_created_at (client_created_at),
    CONSTRAINT fk_sales_terminal
        FOREIGN KEY (terminal_id) REFERENCES pos_terminals (terminal_id)
        ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. Append-Only Stock Ledger (idempotent by event_id; drives velocity & audit trail)
CREATE TABLE IF NOT EXISTS stock_ledger (
    event_id VARCHAR(64) NOT NULL PRIMARY KEY,
    sale_id VARCHAR(64) NULL,
    batch_id VARCHAR(64) NOT NULL,
    terminal_id VARCHAR(64) NOT NULL,
    delta_qty INT NOT NULL,
    event_type ENUM('SALE', 'RESTOCK', 'ADJUSTMENT', 'EXPIRY_WRITE_OFF') NOT NULL DEFAULT 'SALE',
    lamport_clock BIGINT UNSIGNED NOT NULL DEFAULT 0,
    client_timestamp DATETIME NOT NULL,
    recorded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    KEY idx_ledger_sale (sale_id),
    KEY idx_ledger_batch (batch_id),
    KEY idx_ledger_velocity (event_type, client_timestamp),
    CONSTRAINT fk_ledger_sale
        FOREIGN KEY (sale_id) REFERENCES sales (sale_id)
        ON UPDATE CASCADE ON DELETE SET NULL,
    CONSTRAINT fk_ledger_batch
        FOREIGN KEY (batch_id) REFERENCES inventory_batches (batch_id)
        ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 6. Sync Conflicts & Oversell Audit Queue
CREATE TABLE IF NOT EXISTS sync_conflicts (
    conflict_id VARCHAR(64) NOT NULL PRIMARY KEY,
    entity_type ENUM('PRODUCT', 'BATCH', 'STOCK_OVERSOLD') NOT NULL,
    entity_id VARCHAR(64) NOT NULL,
    terminal_id VARCHAR(64) NOT NULL,
    details JSON NOT NULL,
    resolved TINYINT(1) NOT NULL DEFAULT 0,
    resolution_note VARCHAR(500) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at TIMESTAMP NULL DEFAULT NULL,
    KEY idx_conflicts_resolved_created (resolved, created_at),
    KEY idx_conflicts_entity (entity_type, entity_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;