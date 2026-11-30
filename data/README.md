# Phương pháp xây dựng dữ liệu mô phỏng

## Mục đích

Dữ liệu trong thư mục này là dữ liệu thương mại điện tử mô phỏng phục vụ bài tập Spark SQL. Dữ liệu không chứa tên, email, số điện thoại hoặc địa chỉ của khách hàng thật.

## Quy mô và tính tái lập

- Seed cố định: `20261130`.
- Đơn hàng: đúng 10.000 dòng.
- Khách hàng tham chiếu: 2.000 mã từ `C00001` đến `C02000`.
- Sản phẩm tham chiếu: 100 mã từ `P001` đến `P100`.
- Thời gian: từ 01/01/2024 đến 29/11/2026.
- Chạy lại bằng: `python scripts/generate_sample_data.py`.

## Mô hình thực tế được sử dụng

- Giá nền theo từng nhóm hàng công nghệ, phụ kiện và gia dụng.
- Sản phẩm giá trị cao thường có số lượng mua bằng 1.
- Phụ kiện giá thấp có thể mua từ 2 đến 5 sản phẩm.
- Khách hàng có hành vi mua lặp lại, nhưng không phân bố đồng đều.
- Cuối tuần có nhu cầu cao hơn ngày thường.
- Các dịp Tết và tháng 12 có nhu cầu cao hơn.
- Ngày đôi có giảm giá và số lượng đơn cao hơn.
- Các chiến dịch 9.9, 11.11 và 12.12 có hệ số nhu cầu lớn nhất.
- Đơn gần ngày kết thúc dữ liệu có xác suất ở trạng thái `PROCESSING` cao hơn.

## Lỗi được đưa vào có chủ đích

Trong đúng 10.000 dòng có:

| Loại lỗi | Số dòng |
|---|---:|
| `order_id` trùng | 25 |
| Thiếu `order_date` | 20 |
| `quantity` bằng 0 hoặc âm | 20 |
| `unit_price` âm | 20 |
| `status` sai kiểu chữ hoặc thừa khoảng trắng | 30 |

Các nhóm lỗi được đặt ở những dòng khác nhau để việc đếm trước và sau làm sạch rõ ràng.

## Nguồn tham khảo xây dựng mô hình

Giá và tên sản phẩm chỉ được dùng làm tham chiếu để xây dựng dữ liệu mô phỏng, không phải bản sao dữ liệu giao dịch của các website:

- Thế Giới Di Động – danh mục laptop và khoảng giá: <https://www.thegioididong.com/laptop>
- FPT Shop – danh mục và giá phụ kiện: <https://fptshop.com.vn/phu-kien>
- Shopee Việt Nam – lịch sale ngày đôi: <https://shopee.vn/blog/khi-nao-shopee-sale/>
- Shopee Việt Nam – chiến dịch 11.11: <https://shopee.vn/m/11-11>
- Shopee Việt Nam – chiến dịch 12.12: <https://shopee.vn/m/12-12-sale-sinh-nhat>

## Lưu ý sử dụng

`data/reference/products_reference.csv` là bảng tham chiếu chung để bảo đảm `product_id` và mức giá thống nhất. Quốc An sẽ dùng bảng này để chuẩn bị dữ liệu raw trong PostgreSQL. Hồng Vỹ sẽ tạo dữ liệu khách hàng có đầy đủ các mã `customer_id` mà đơn hàng sử dụng.

