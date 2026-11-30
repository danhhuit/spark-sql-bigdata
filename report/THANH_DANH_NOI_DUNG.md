# Nội dung báo cáo của Thành Danh – Dữ liệu đơn hàng

## 1. Nguồn dữ liệu phụ trách

Thành Danh phụ trách dữ liệu đơn hàng tại `data/raw/orders.csv`. Bộ dữ liệu gồm đúng 10.000 dòng, sử dụng mã khách hàng từ `C00001` đến `C02000` và 100 mã sản phẩm từ `P001` đến `P100`. Dữ liệu được tạo bằng seed cố định để cả ba thành viên có thể tái lập cùng một kết quả.

Schema raw gồm `order_id`, `customer_id`, `product_id`, `order_date`, `quantity`, `unit_price` và `status`. Spark đọc trực tiếp file CSV bằng schema tường minh, không sử dụng Pandas làm công cụ nạp dữ liệu chính.

## 2. Kiểm tra chất lượng dữ liệu raw

Kết quả kiểm tra 10.000 dòng raw:

| Chỉ số | Kết quả |
|---|---:|
| Tổng số dòng | 10.000 |
| Dòng trùng `order_id` | 25 |
| Dòng thiếu `order_date` | 20 |
| Dòng có `quantity <= 0` | 20 |
| Dòng có `unit_price < 0` | 20 |
| Dòng có trạng thái chưa chuẩn hóa | 30 |

Dữ liệu raw được bổ sung metadata gồm `source_file`, `processed_by`, `member_id`, `machine_name` và `processed_at`, sau đó lưu tại `output/bronze/orders` dưới định dạng Parquet. Tầng Bronze giữ nguyên 10.000 dòng để bảo toàn dữ liệu nguồn và phục vụ đối chiếu.

## 3. Làm sạch và biến đổi

Quy trình Silver thực hiện lần lượt:

1. Xóa khoảng trắng trong các trường mã.
2. Chuyển `order_date` từ chuỗi sang kiểu ngày.
3. Chuẩn hóa `status` bằng `upper(trim(status))`.
4. Loại dòng thiếu khóa hoặc thiếu ngày.
5. Loại dòng có số lượng nhỏ hơn hoặc bằng 0.
6. Loại dòng có giá bán âm.
7. Giữ ba trạng thái `COMPLETED`, `CANCELLED`, `PROCESSING`.
8. Loại trùng `order_id` bằng Window và `row_number()` theo thứ tự xác định.
9. Tạo `revenue = quantity * unit_price`.
10. Tạo các cột `year`, `month` và `year_month`.

Sau làm sạch, dữ liệu giảm từ 10.000 xuống 9.915 dòng. Có 85 dòng bị loại, tương đương 0,85% dữ liệu raw. Toàn bộ chỉ số null, trùng khóa, số lượng âm, giá âm và trạng thái không hợp lệ sau làm sạch đều bằng 0.

Dữ liệu Silver được lưu tại `output/silver/orders`, định dạng Parquet và phân vùng theo `year_month`. Tổng cộng có 35 partition từ tháng 01/2024 đến tháng 11/2026.

## 4. Phân tích bằng Spark SQL

Thành Danh đăng ký dữ liệu Silver thành temporary view `orders_silver` và thực hiện bốn phân tích:

1. Thống kê số đơn, số sản phẩm và tổng giá trị theo trạng thái.
2. Phân tích doanh thu đơn hoàn thành theo tháng.
3. Tính các KPI tổng hợp của đơn hàng.
4. Xác định tháng có doanh thu cao nhất.

Kết quả chính:

| Chỉ số | Kết quả |
|---|---:|
| Tổng đơn sạch | 9.915 |
| Đơn hoàn thành | 8.869 |
| Đơn hủy | 928 |
| Đơn đang xử lý | 118 |
| Sản phẩm trong đơn hoàn thành | 12.870 |
| Doanh thu đơn hoàn thành | 26.769.103.000 đồng |
| Giá trị đơn hoàn thành trung bình | 3.018.277,48 đồng |
| Tháng có doanh thu cao nhất | 09/2026 |
| Doanh thu tháng cao nhất | 1.057.448.000 đồng |
| Số đơn hoàn thành tháng cao nhất | 287 |

Các kết quả phản ánh dữ liệu mô phỏng, được dùng để minh họa khả năng xử lý và phân tích của Spark SQL, không phải báo cáo giao dịch thực tế của doanh nghiệp.

## 5. Lưu trữ Gold

Kết quả phân tích được lưu thành bốn bộ Parquet:

| Kết quả | Đường dẫn | Số dòng |
|---|---|---:|
| Theo trạng thái | `output/gold/orders_by_status` | 3 |
| Doanh thu tháng | `output/gold/monthly_sales` | 35 |
| KPI đơn hàng | `output/gold/order_kpis` | 1 |
| Tháng doanh thu cao nhất | `output/gold/top_sales_month` | 1 |

Mỗi bộ dữ liệu đều được đọc lại sau khi ghi để xác nhận số dòng và khả năng sử dụng.

## 6. Kiểm thử

`tests/test_orders.py` kiểm tra hợp đồng dữ liệu raw, kết quả làm sạch, chuẩn hóa trạng thái, metadata file nguồn, đối soát doanh thu Silver–Gold, xử lý file thiếu và thao tác ghi đọc Gold. Kết quả cuối cùng là 11 kiểm thử thành công và coverage phần nghiệp vụ Thành Danh đạt 100%.

## 7. Hình ảnh cần chèn

| Tên file | Nội dung và chú thích đề xuất |
|---|---|
| `TD_07_silver_quality_summary.png` | Thành Danh kiểm tra chất lượng Silver: 9.915 dòng và toàn bộ lỗi còn lại bằng 0. |
| `TD_08_silver_partitions.png` | Dữ liệu Silver được phân vùng theo 35 giá trị `year_month`. |
| `TD_09_spark_sql_monthly_sales.png` | Kết quả Spark SQL phân tích doanh thu đơn hoàn thành theo tháng. |
| `TD_10_spark_sql_kpis_top_month.png` | KPI đơn hàng và tháng 09/2026 có doanh thu cao nhất. |
| `TD_11_gold_parquet_outputs.png` | Bốn thư mục kết quả Gold được lưu thành công dưới định dạng Parquet. |
| `TD_12_pytest_orders_11_passed.png` | 11 kiểm thử đơn hàng thành công, coverage nghiệp vụ đạt 100%. |
| `TD_13_git_log_orders.png` | Lịch sử commit của Thành Danh trên branch `feature/thanh-danh-orders`. |
| `TD_BIEUDO_01_doanh_thu_theo_thang.png` | Biểu đồ doanh thu đơn hàng hoàn thành theo tháng. |
| `TD_BIEUDO_02_so_don_theo_trang_thai.png` | Biểu đồ số đơn hàng theo trạng thái sau làm sạch. |
