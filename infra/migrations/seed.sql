INSERT INTO inventory_service.products (id, sku, name, total_stock, reserved_stock, reorder_threshold) VALUES
(gen_random_uuid(), 'SKU-1001', 'Wireless Mouse', 150, 0, 20),
(gen_random_uuid(), 'SKU-1002', 'Mechanical Keyboard', 85, 5, 15),
(gen_random_uuid(), 'SKU-1003', 'Gaming Monitor 27"', 40, 2, 10),
(gen_random_uuid(), 'SKU-1004', 'USB-C Hub', 200, 10, 30),
(gen_random_uuid(), 'SKU-1005', 'Noise Cancelling Headphones', 12, 1, 10), -- Near threshold
(gen_random_uuid(), 'SKU-1006', 'Webcam 1080p', 50, 0, 10),
(gen_random_uuid(), 'SKU-1007', 'Ergonomic Chair', 25, 0, 5),
(gen_random_uuid(), 'SKU-1008', 'Standing Desk', 10, 0, 5),
(gen_random_uuid(), 'SKU-1009', 'Laptop Stand', 100, 0, 15),
(gen_random_uuid(), 'SKU-1010', 'Bluetooth Speaker', 0, 0, 10), -- Zero stock
(gen_random_uuid(), 'SKU-1011', 'Portable SSD 1TB', 60, 4, 15),
(gen_random_uuid(), 'SKU-1012', 'HDMI Cable 6ft', 500, 20, 50),
(gen_random_uuid(), 'SKU-1013', 'Wireless Charger', 110, 0, 20),
(gen_random_uuid(), 'SKU-1014', 'Smartwatch', 45, 0, 10),
(gen_random_uuid(), 'SKU-1015', 'Tablet Pro 11"', 30, 2, 5),
(gen_random_uuid(), 'SKU-1016', 'Stylus Pen', 80, 0, 15),
(gen_random_uuid(), 'SKU-1017', 'VR Headset', 8, 0, 10), -- Below threshold
(gen_random_uuid(), 'SKU-1018', 'Action Camera', 0, 0, 5), -- Zero stock
(gen_random_uuid(), 'SKU-1019', 'Power Bank 20000mAh', 150, 5, 20),
(gen_random_uuid(), 'SKU-1020', 'Microphone Kit', 35, 1, 10);