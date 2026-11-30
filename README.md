# Spark SQL ETL

Dự án bài tập nhóm xây dựng quy trình trích xuất, biến đổi, nạp và phân tích dữ liệu bán hàng bằng Spark SQL.

## Thành viên

- Thành Danh: dữ liệu đơn hàng CSV.
- Hồng Vỹ: dữ liệu khách hàng JSON.
- Quốc An: dữ liệu sản phẩm PostgreSQL qua JDBC.

## Nguồn dữ liệu

- `data/raw/orders.csv`
- `data/raw/customers.json`
- Bảng raw `products` trong PostgreSQL

## Kiến trúc dữ liệu

```text
CSV + JSON + PostgreSQL
          |
          v
       Bronze
          |
          v
       Silver
          |
          v
        Gold
```

## Khởi động nhanh trên Windows

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\scripts\setup_windows.ps1
.\.venv\Scripts\Activate.ps1
docker compose up -d
.\scripts\verify_setup.ps1
```

Script setup cũng tải bộ native Hadoop 3.5.0 dành cho Windows từ release `zehelh/winutils`, kiểm tra SHA-256 `8b1bbfd09568aa3a52449671486a131e06162433444f84f38c3ded221484a741` trước khi giải nén và thiết lập `HADOOP_HOME`. Bộ này cần thiết để Spark ghi dữ liệu Parquet trên Windows.

Các script đặt thư mục tạm Java tại `.java-tmp` để tránh lỗi Java NIO `Unable to establish loopback connection` khi lệnh được chạy từ một số ứng dụng desktop hoặc môi trường sandbox trên Windows.

Hướng dẫn đầy đủ nằm trong `HUONG_DAN_NHOM_SPARK_SQL.md`.

## Chạy pipeline đơn hàng của Thành Danh

```powershell
python -m src.jobs.orders_thanh_danh
python scripts/create_orders_charts.py
python -m pytest tests/test_orders.py -v --cov=src.jobs.orders_thanh_danh --cov-report=term
```

Pipeline ghi dữ liệu đơn hàng lần lượt vào `output/bronze/orders`, `output/silver/orders` và bốn thư mục phân tích trong `output/gold`.

## Chạy tích hợp JOIN ba nguồn

Chỉ chạy sau khi đã tạo đủ Silver đơn hàng, khách hàng và sản phẩm:

```powershell
python -m src.jobs.integrated_analysis
python scripts/create_integration_charts.py
python -m pytest tests/test_integration.py -v --cov=src.jobs.integrated_analysis --cov-report=term
```

Pipeline giữ nguyên 9.915 đơn hàng qua hai phép `LEFT JOIN`, kiểm tra toàn bộ khóa khách hàng/sản phẩm, lưu Silver tích hợp theo `year_month`, sau đó lưu Gold doanh thu theo vùng và doanh thu/lợi nhuận theo danh mục.

