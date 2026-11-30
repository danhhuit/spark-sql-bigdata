-- Bảng raw không đặt PRIMARY KEY để Spark có thể phát hiện và xử lý
-- các bản ghi trùng product_id ở giai đoạn làm sạch.
CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(20),
    product_name VARCHAR(255),
    category VARCHAR(100),
    cost_price NUMERIC(12, 2),
    stock_quantity INTEGER
);

INSERT INTO products (product_id, product_name, category, cost_price, stock_quantity)
SELECT *
FROM (
    VALUES
        ('P001', 'Laptop Văn Phòng', 'LAPTOP', 12500000.00, 15),
        ('P002', 'Chuột Không Dây', 'PHỤ KIỆN', 180000.00, 50),
        ('P003', 'Bàn Phím Cơ', 'PHỤ KIỆN', 650000.00, 8),
        ('P004', 'Màn Hình 24 Inch', 'MÀN HÌNH', 2450000.00, 10),
        ('P005', 'Tai Nghe Bluetooth', 'ÂM THANH', 420000.00, 0)
) AS seed(product_id, product_name, category, cost_price, stock_quantity)
WHERE NOT EXISTS (SELECT 1 FROM products);

-- Complete the 100 reference products without changing the original five.
INSERT INTO products (product_id, product_name, category, cost_price, stock_quantity)
SELECT 'P' || lpad(n::text, 3, '0'), 'Sản phẩm mẫu ' || lpad(n::text, 3, '0'),
       (ARRAY[' laptop ', 'Phụ kiện', ' màn hình ', 'Âm Thanh'])[(n % 4) + 1],
       50000 + n * 10000, n % 25
FROM generate_series(6, 100) AS sample(n)
WHERE NOT EXISTS (
    SELECT 1 FROM products p WHERE p.product_id = 'P' || lpad(sample.n::text, 3, '0')
);

-- Add five extra rows, one for each of the first five product keys.
INSERT INTO products (product_id, product_name, category, cost_price, stock_quantity)
SELECT p.product_id, p.product_name, p.category, p.cost_price, p.stock_quantity
FROM products p
WHERE p.product_id IN ('P001', 'P002', 'P003', 'P004', 'P005')
  AND (SELECT count(*) FROM products x WHERE x.product_id = p.product_id) = 1;

-- Each row below violates exactly one quality rule.
INSERT INTO products (product_id, product_name, category, cost_price, stock_quantity)
SELECT v.*
FROM (VALUES
    ('P101', NULL,                 'LAPTOP',   500000,  10),
    ('P102', '   ',                'PHỤ KIỆN', 100000,  12),
    ('P103', 'Sản phẩm lỗi giá 1', 'LAPTOP',      -100,  20),
    ('P104', 'Sản phẩm lỗi giá 2', 'MÀN HÌNH',    -200,   8),
    ('P105', 'Sản phẩm lỗi tồn 1', 'ÂM THANH',  150000,  -5),
    ('P106', 'Sản phẩm lỗi tồn 2', 'PHỤ KIỆN',  250000,  -2),
    ('P107', NULL,                 'LAPTOP',   300000,  14),
    ('P108', '   ',                'MÀN HÌNH', 450000,   6),
    ('P109', 'Sản phẩm lỗi giá 3', 'PHỤ KIỆN',    -300,   9),
    ('P110', 'Sản phẩm lỗi giá 4', 'ÂM THANH',    -400,  11),
    ('P111', 'Sản phẩm lỗi tồn 3', 'LAPTOP',    350000,  -3),
    ('P112', 'Sản phẩm lỗi tồn 4', 'MÀN HÌNH',  460000,  -4),
    (NULL,   'Sản phẩm thiếu mã 1', 'LAPTOP',   120000,   7),
    ('',     'Sản phẩm thiếu mã 2', 'PHỤ KIỆN', 130000,   8),
    ('   ',  'Sản phẩm thiếu mã 3', 'ÂM THANH', 140000,   9)
) AS v(product_id, product_name, category, cost_price, stock_quantity)
WHERE NOT EXISTS (
    SELECT 1 FROM products p
    WHERE p.product_id IS NOT DISTINCT FROM v.product_id
      AND (v.product_id IS NOT NULL OR p.product_name = v.product_name)
);
