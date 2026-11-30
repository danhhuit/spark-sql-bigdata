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

