# Nội dung báo cáo tích hợp JOIN ba nguồn

## 1. Mục tiêu

Tích hợp dữ liệu đơn hàng CSV của Thành Danh, khách hàng JSON của Hồng Vỹ và sản phẩm PostgreSQL của Quốc An. Các nguồn được làm sạch độc lập và lưu ở tầng Silver trước khi JOIN bằng Spark SQL.

## 2. Nguồn Silver

| Nguồn | Đường dẫn | Số dòng | Khóa JOIN |
|---|---|---:|---|
| Đơn hàng | `output/silver/orders` | 9.915 | `customer_id`, `product_id` |
| Khách hàng | `output/silver/customers` | 2.000 | `customer_id` |
| Sản phẩm | `output/silver/products` | 100 | `product_id` |

Đơn hàng được chọn làm bảng trung tâm. Pipeline sử dụng `LEFT JOIN` với khách hàng và sản phẩm để mọi đơn hàng đều được giữ lại, đồng thời giúp phát hiện khóa tham chiếu bị thiếu.

## 3. Kiểm tra chất lượng JOIN

| Chỉ số | Kết quả |
|---|---:|
| Dòng đơn hàng trước JOIN | 9.915 |
| Dòng sau JOIN | 9.915 |
| Khóa đơn hàng trùng sau JOIN | 0 |
| Khách hàng không khớp | 0 |
| Sản phẩm không khớp | 0 |
| Doanh thu hoàn tất trước JOIN | 26.769.103.000 VND |
| Doanh thu hoàn tất sau JOIN | 26.769.103.000 VND |

Kết quả chứng minh JOIN không làm mất hoặc nhân bản đơn hàng và không thay đổi doanh thu.

## 4. Biến đổi sau JOIN

Pipeline bổ sung vùng, phân khúc và thành phố của khách hàng; tên, danh mục, giá vốn và trạng thái tồn kho của sản phẩm. Hai cột tài chính được tính như sau:

```text
product_cost = quantity × cost_price
profit = revenue − product_cost
```

## 5. Phân tích Spark SQL

### 5.1. Doanh thu theo vùng

| Vùng | Đơn hoàn tất | Sản phẩm | Doanh thu (VND) |
|---|---:|---:|---:|
| CENTRAL | 3.185 | 4.630 | 9.340.684.000 |
| SOUTH | 2.899 | 4.214 | 8.721.698.000 |
| NORTH | 2.785 | 4.026 | 8.706.721.000 |

### 5.2. Doanh thu và lợi nhuận theo danh mục

| Danh mục | Đơn hoàn tất | Doanh thu (VND) | Lợi nhuận (VND) | Biên lợi nhuận |
|---|---:|---:|---:|---:|
| ÂM THANH | 2.184 | 6.844.937.000 | 5.102.577.000 | 74,55% |
| PHỤ KIỆN | 2.241 | 6.754.336.000 | 4.895.766.000 | 72,48% |
| LAPTOP | 2.283 | 6.679.525.000 | 4.054.515.000 | 60,70% |
| MÀN HÌNH | 2.161 | 6.490.305.000 | 4.552.515.000 | 70,14% |

## 6. Lưu trữ

- Silver tích hợp: `output/silver/integrated_orders`, phân vùng theo `year_month`.
- Gold theo vùng: `output/gold/sales_by_region`.
- Gold theo danh mục: `output/gold/sales_by_category`.
- Các bảng đều được ghi dưới định dạng Parquet và đọc lại để kiểm tra số dòng.

## 7. Kiểm thử

`tests/test_integration.py` kiểm tra số dòng trước/sau JOIN, tính duy nhất của `order_id`, khóa khách hàng và sản phẩm, công thức doanh thu–giá vốn–lợi nhuận, đối soát SQL và ghi/đọc Parquet. Kết quả: 9 kiểm thử thành công, coverage logic tích hợp đạt 100%.

## 8. Hình ảnh cần đưa vào Word

| Tên ảnh | Nội dung |
|---|---|
| `JOIN_01_quality_summary.png` | Tóm tắt JOIN: 9.915 dòng, khóa thiếu và khóa trùng bằng 0. |
| `JOIN_02_integrated_sample.png` | Mẫu dữ liệu có vùng, danh mục, doanh thu, giá vốn và lợi nhuận. |
| `JOIN_03_sales_by_region.png` | Bảng Spark SQL doanh thu theo vùng. |
| `JOIN_04_sales_profit_by_category.png` | Bảng Spark SQL doanh thu và lợi nhuận theo danh mục. |
| `JOIN_05_storage_outputs.png` | Các thư mục Silver tích hợp và Gold. |
| `JOIN_06_pytest_9_passed.png` | Kết quả 9 kiểm thử và coverage 100%. |
| `JOIN_07_git_log.png` | Nhánh `feature/integration-join` và commit tích hợp. |

Hai biểu đồ chèn trực tiếp:

- `INTEGRATION_BIEUDO_01_doanh_thu_theo_vung.png`.
- `INTEGRATION_BIEUDO_02_doanh_thu_loi_nhuan_theo_danh_muc.png`.
