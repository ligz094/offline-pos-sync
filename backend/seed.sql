USE offline_pos_sync;

-- 1. Seed POS Terminal Baseline
INSERT INTO pos_terminals (terminal_id, terminal_name, last_lamport_clock)
VALUES ('00000000-0000-0000-0000-000000000001', 'POS-TERM-01', 10)
ON DUPLICATE KEY UPDATE
    terminal_name = VALUES(terminal_name),
    last_lamport_clock = GREATEST(last_lamport_clock, VALUES(last_lamport_clock));

-- 2. Seed Pharmacy Products (8 SKUs across common categories)
INSERT INTO products (
    product_id, barcode, sku, name, category, unit_price,
    reorder_level, lamport_clock, updated_by_terminal, is_deleted
) VALUES
    ('prod-para-500', '6161100100011', 'PHM-PARA-500', 'Paracetamol 500mg Tabs (x10)', 'Analgesics', 50.00, 20, 1, 'SEED', 0),
    ('prod-amox-250', '6161100100028', 'PHM-AMOX-250', 'Amoxicillin 250mg Caps (x10)', 'Antibiotics', 180.00, 15, 2, 'SEED', 0),
    ('prod-cetr-10',  '6161100100035', 'PHM-CETR-10',  'Cetirizine 10mg Tabs (x10)', 'Antihistamines', 120.00, 12, 3, 'SEED', 0),
    ('prod-ibu-400',  '6161100100042', 'PHM-IBU-400',  'Ibuprofen 400mg Tabs (x10)', 'Analgesics', 90.00, 15, 4, 'SEED', 0),
    ('prod-ors-pkt',  '6161100100059', 'PHM-ORS-PKT',  'Oral Rehydration Salts (ORS)', 'Gastrointestinal', 40.00, 25, 5, 'SEED', 0),
    ('prod-met-500',  '6161100100066', 'PHM-MET-500',  'Metformin 500mg Tabs (x30)', 'Diabetes Care', 240.00, 10, 6, 'SEED', 0),
    ('prod-azith-500','6161100100073', 'PHM-AZITH-500','Azithromycin 500mg Tabs (x3)', 'Antibiotics', 350.00, 8, 7, 'SEED', 0),
    ('prod-vitc-100', '6161100100080', 'PHM-VITC-100', 'Vitamin C 100mg Tabs (x100)', 'Supplements', 200.00, 10, 8, 'SEED', 0)
ON DUPLICATE KEY UPDATE
    name = VALUES(name),
    category = VALUES(category),
    unit_price = VALUES(unit_price),
    reorder_level = VALUES(reorder_level),
    lamport_clock = GREATEST(lamport_clock, VALUES(lamport_clock));

-- 3. Seed Inventory Batches (includes FEFO order, low stock, and expired batch for write-off)
INSERT INTO inventory_batches (
    batch_id, product_id, batch_number, expiry_date,
    quantity_on_hand, cost_price, lamport_clock
) VALUES
    ('batch-para-exp',  'prod-para-500', 'BN-P500-EXP', '2025-11-15', 14, 28.00, 2),
    ('batch-para-soon', 'prod-para-500', 'BN-P500-A01', '2027-04-30', 18, 30.00, 3),
    ('batch-para-late', 'prod-para-500', 'BN-P500-B02', '2028-02-15', 45, 31.00, 4),
    ('batch-amox-01',   'prod-amox-250', 'BN-A250-01',  '2027-08-20', 8,  110.00, 5),
    ('batch-cetr-01',   'prod-cetr-10',  'BN-C010-01',  '2027-10-10', 26, 70.00, 6),
    ('batch-ibu-01',    'prod-ibu-400',  'BN-I400-01',  '2027-06-01', 6,  52.00, 7),
    ('batch-ors-01',    'prod-ors-pkt',  'BN-ORS-01',   '2028-01-15', 12, 22.00, 8),
    ('batch-met-01',    'prod-met-500',  'BN-M500-01',  '2027-12-31', 34, 150.00, 9),
    ('batch-azith-01',  'prod-azith-500','BN-AZ500-01', '2027-09-05', 5,  220.00, 10),
    ('batch-vitc-01',   'prod-vitc-100', 'BN-VC100-01', '2028-05-01', 40, 125.00, 10)
ON DUPLICATE KEY UPDATE
    expiry_date = VALUES(expiry_date),
    quantity_on_hand = VALUES(quantity_on_hand),
    cost_price = VALUES(cost_price),
    lamport_clock = GREATEST(lamport_clock, VALUES(lamport_clock));

-- 4. Seed Historical Sales (within the last 14 days for velocity analytics)
INSERT INTO sales (
    sale_id, terminal_id, cashier_id, total_amount,
    payment_method, mpesa_ref, client_created_at, lamport_clock
) VALUES
    ('sale-seed-0001', '00000000-0000-0000-0000-000000000001', 'CASHIER-01', 440.00, 'MPESA', 'SL80A1B2C3', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 10 DAY), 4),
    ('sale-seed-0002', '00000000-0000-0000-0000-000000000001', 'CASHIER-01', 630.00, 'CASH',  NULL,         DATE_SUB(UTC_TIMESTAMP(), INTERVAL 6 DAY),  6),
    ('sale-seed-0003', '00000000-0000-0000-0000-000000000001', 'CASHIER-02', 520.00, 'MPESA', 'SL80D4E5F6', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 2 DAY),  9)
ON DUPLICATE KEY UPDATE
    total_amount = VALUES(total_amount),
    payment_method = VALUES(payment_method);

-- 5. Seed Historical SALE Ledger Entries (negative delta_qty drives daily_velocity)
INSERT INTO stock_ledger (
    event_id, sale_id, batch_id, terminal_id, delta_qty,
    event_type, lamport_clock, client_timestamp
) VALUES
    ('evt-seed-0001', 'sale-seed-0001', 'batch-para-soon', '00000000-0000-0000-0000-000000000001', -4, 'SALE', 4, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 10 DAY)),
    ('evt-seed-0002', 'sale-seed-0001', 'batch-cetr-01',   '00000000-0000-0000-0000-000000000001', -2, 'SALE', 4, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 10 DAY)),
    ('evt-seed-0003', 'sale-seed-0002', 'batch-amox-01',   '00000000-0000-0000-0000-000000000001', -3, 'SALE', 6, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 6 DAY)),
    ('evt-seed-0004', 'sale-seed-0002', 'batch-ibu-01',    '00000000-0000-0000-0000-000000000001', -1, 'SALE', 6, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 6 DAY)),
    ('evt-seed-0005', 'sale-seed-0003', 'batch-para-soon', '00000000-0000-0000-0000-000000000001', -8, 'SALE', 9, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 2 DAY)),
    ('evt-seed-0006', 'sale-seed-0003', 'batch-ors-01',    '00000000-0000-0000-0000-000000000001', -3, 'SALE', 9, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 2 DAY))
ON DUPLICATE KEY UPDATE
    delta_qty = VALUES(delta_qty);