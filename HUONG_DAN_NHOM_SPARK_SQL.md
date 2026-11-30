# HƯỚNG DẪN THỰC HIỆN BÀI TẬP NHÓM SPARK SQL TRONG 3 NGÀY

## 1. Thông tin đề tài

**Tên đề tài:** Xây dựng quy trình trích xuất – biến đổi – nạp và phân tích dữ liệu bằng Spark SQL.

**Thành viên:**

1. Thành Danh.
2. Hồng Vỹ.
3. Quốc An.

**Thời gian thực hiện:** 3 ngày.

**Kết quả phải nộp:**

1. Một thư mục mã nguồn chung.
2. Một file Word báo cáo.
3. Một thư mục chứa hình ảnh minh chứng của từng thành viên.
4. Dữ liệu đầu vào CSV, JSON và PostgreSQL.
5. Dữ liệu đầu ra định dạng Parquet.
6. Kết quả phân tích bằng Spark SQL.
7. Kết quả kiểm tra chất lượng dữ liệu.
8. Lịch sử Git thể hiện đóng góp của từng thành viên.

---

## 2. Bài toán minh họa

Nhóm xây dựng quy trình ETL cho dữ liệu bán hàng thương mại điện tử.

Ba nguồn dữ liệu được sử dụng:

| Thành viên phụ trách | Nguồn dữ liệu | Định dạng | Khóa chính |
|---|---|---|---|
| Thành Danh | Đơn hàng | `orders.csv` | `order_id` |
| Hồng Vỹ | Khách hàng | `customers.json` | `customer_id` |
| Quốc An | Sản phẩm | PostgreSQL qua JDBC | `product_id` |

`product_id` là khóa nghiệp vụ dùng để kiểm tra chất lượng dữ liệu. Bảng raw `products` không đặt ràng buộc `PRIMARY KEY` để có thể chứa một số dòng trùng phục vụ minh họa bước làm sạch. Sau khi làm sạch, `product_id` bắt buộc phải duy nhất.

Ba bảng liên kết như sau:

```text
customers.customer_id
        │
        └──── orders.customer_id
                    │
                    └──── orders.product_id ──── products.product_id
```

Các trường dữ liệu chính:

### 2.1. `orders.csv`

```text
order_id,customer_id,product_id,order_date,quantity,unit_price,status
```

### 2.2. `customers.json`

```text
customer_id,full_name,email,city,region,signup_date
```

### 2.3. Bảng PostgreSQL `products`

```text
product_id,product_name,category,cost_price,stock_quantity
```

---

## 3. Nguyên tắc chia công việc

Mỗi thành viên phải tự thực hiện đầy đủ các bước sau đối với nguồn dữ liệu được giao:

1. Cài môi trường trên máy cá nhân.
2. Thiết lập tên cá nhân trong Git.
3. Thiết lập tên cá nhân trong chương trình Spark.
4. Nạp nguồn dữ liệu được giao.
5. In schema dữ liệu gốc.
6. Đếm số dòng dữ liệu gốc.
7. Phát hiện lỗi dữ liệu.
8. Làm sạch dữ liệu.
9. Biến đổi dữ liệu.
10. Thêm metadata người thực hiện.
11. Tạo temporary view.
12. Viết truy vấn Spark SQL.
13. Lưu dữ liệu Silver.
14. Lưu kết quả Gold.
15. Đọc lại dữ liệu đã lưu.
16. Kiểm tra dữ liệu sau khi đọc lại.
17. Chạy kiểm thử.
18. Chụp hình minh chứng.
19. Viết phần báo cáo được giao.
20. Commit bằng tài khoản Git cá nhân.

Không giao một người chỉ viết báo cáo. Không giao một người làm toàn bộ code. Không dùng chung tài khoản Git.

---

## 4. Cấu trúc thư mục bắt buộc

```text
th-bigdata/
├── README.md
├── requirements.txt
├── docker-compose.yml
├── .gitignore
├── config/
│   └── .env.example
├── data/
│   └── raw/
│       ├── orders.csv
│       └── customers.json
├── database/
│   └── init.sql
├── src/
│   ├── common/
│   │   ├── spark_session.py
│   │   └── metadata.py
│   ├── jobs/
│   │   ├── orders_thanh_danh.py
│   │   ├── customers_hong_vy.py
│   │   ├── products_quoc_an.py
│   │   └── integrated_analysis.py
│   └── main.py
├── sql/
│   ├── sales_by_month.sql
│   ├── sales_by_region.sql
│   └── sales_by_category.sql
├── tests/
│   ├── test_orders.py
│   ├── test_customers.py
│   ├── test_products.py
│   └── test_integration.py
├── output/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── by_member/
└── report/
    ├── images/
    │   ├── thanh_danh/
    │   ├── hong_vy/
    │   └── quoc_an/
    └── Bao_cao_Spark_SQL.docx
```

---

## 5. Hướng dẫn cài đặt trên cả ba máy

Ba thành viên thực hiện riêng từng bước dưới đây trên máy cá nhân.

### 5.1. Cài phần mềm

#### Bước 1: Cài Java 17

```powershell
winget install EclipseAdoptium.Temurin.17.JDK
```

#### Bước 2: Đóng cửa sổ PowerShell

#### Bước 3: Mở cửa sổ PowerShell mới

#### Bước 4: Kiểm tra Java

```powershell
java -version
```

#### Bước 5: Cài Python 3.11

```powershell
winget install Python.Python.3.11
```

#### Bước 6: Đóng cửa sổ PowerShell

#### Bước 7: Mở cửa sổ PowerShell mới

#### Bước 8: Kiểm tra Python

```powershell
py -3.11 --version
```

#### Bước 9: Cài Git

```powershell
winget install Git.Git
```

#### Bước 10: Kiểm tra Git

```powershell
git --version
```

#### Bước 11: Cài Visual Studio Code

```powershell
winget install Microsoft.VisualStudioCode
```

#### Bước 12: Cài Docker Desktop

```powershell
winget install Docker.DockerDesktop
```

#### Bước 13: Khởi động Docker Desktop

#### Bước 14: Chờ Docker Desktop hiển thị trạng thái đang chạy

#### Bước 15: Kiểm tra Docker

```powershell
docker --version
```

#### Bước 16: Kiểm tra Docker Compose

```powershell
docker compose version
```

### 5.2. Lấy mã nguồn

#### Bước 17: Mở PowerShell tại thư mục muốn lưu dự án

#### Bước 18: Clone repository

```powershell
git clone <URL_REPOSITORY>
```

#### Bước 19: Đi vào thư mục dự án

```powershell
cd th-bigdata
```

#### Bước 20: Kiểm tra nhánh hiện tại

```powershell
git branch --show-current
```

### 5.3. Tạo môi trường Python

#### Bước 21: Tạo virtual environment

```powershell
py -3.11 -m venv .venv
```

#### Bước 22: Cho phép kích hoạt script trong phiên PowerShell hiện tại

```powershell
Set-ExecutionPolicy -Scope Process Bypass
```

#### Bước 23: Kích hoạt virtual environment

```powershell
.\.venv\Scripts\Activate.ps1
```

#### Bước 24: Nâng cấp `pip`

```powershell
python -m pip install --upgrade pip
```

#### Bước 25: Cài các thư viện

```powershell
pip install -r requirements.txt
```

#### Bước 26: Lưu danh sách thư viện

```powershell
pip freeze > requirements-lock.txt
```

#### Bước 27: Kiểm tra phiên bản PySpark

```powershell
python -c "import pyspark; print(pyspark.__version__)"
```

#### Bước 28: Kiểm tra hostname

```powershell
hostname
```

#### Bước 29: Kiểm tra tài khoản Windows

```powershell
whoami
```

### 5.4. Khởi động PostgreSQL

#### Bước 30: Khởi động database

```powershell
docker compose up -d
```

#### Bước 31: Kiểm tra container

```powershell
docker ps
```

#### Bước 32: Kiểm tra log PostgreSQL

```powershell
docker compose logs postgres
```

#### Bước 33: Xác nhận log có dòng báo database sẵn sàng nhận kết nối

### 5.5. Cài Hadoop native cho Windows

PySpark 4.3.0 sử dụng Hadoop 3.5.0. Windows cần `winutils.exe` và `hadoop.dll` tương thích để ghi dữ liệu Parquet.

#### Bước 34: Chạy script cài Hadoop native

```powershell
.\scripts\setup_hadoop_windows.ps1
```

Script tải gói Hadoop 3.5.0 native, kiểm tra SHA-256 trước khi giải nén và đặt tại `tools/hadoop-3.5.0`.

#### Bước 35: Thiết lập môi trường dự án

```powershell
.\scripts\setup_windows.ps1
```

#### Bước 36: Kiểm tra `HADOOP_HOME`

```powershell
[Environment]::GetEnvironmentVariable("HADOOP_HOME", "User")
```

### 5.6. Chạy thử Spark

#### Bước 37: Chạy lệnh kiểm tra toàn bộ môi trường

```powershell
.\scripts\verify_setup.ps1
```

Script phải hiển thị `SETUP : OK` và `PARQUET_ROWS= 1`.

#### Bước 38: Chụp hình cửa sổ hiển thị phiên bản Spark

#### Bước 39: Chụp hình dòng `PARQUET_ROWS= 1`

#### Bước 40: Lưu hình vào thư mục ảnh của đúng thành viên

---

## 6. Thiết lập danh tính riêng trên từng máy

### 6.1. Thành Danh

#### Bước 1: Thiết lập tên Git

```powershell
git config user.name "Thanh Danh"
```

#### Bước 2: Thiết lập email Git

```powershell
git config user.email "EMAIL_CUA_DANH"
```

#### Bước 3: Tạo nhánh cá nhân

```powershell
git switch -c feature/thanh-danh-orders
```

#### Bước 4: Thiết lập mã thành viên trong phiên PowerShell

```powershell
$env:MEMBER_ID = "thanh_danh"
```

#### Bước 5: Thiết lập tên thành viên trong phiên PowerShell

```powershell
$env:MEMBER_NAME = "Thành Danh"
```

### 6.2. Hồng Vỹ

#### Bước 1: Thiết lập tên Git

```powershell
git config user.name "Hong Vy"
```

#### Bước 2: Thiết lập email Git

```powershell
git config user.email "EMAIL_CUA_VY"
```

#### Bước 3: Tạo nhánh cá nhân

```powershell
git switch -c feature/hong-vy-customers
```

#### Bước 4: Thiết lập mã thành viên trong phiên PowerShell

```powershell
$env:MEMBER_ID = "hong_vy"
```

#### Bước 5: Thiết lập tên thành viên trong phiên PowerShell

```powershell
$env:MEMBER_NAME = "Hồng Vỹ"
```

### 6.3. Quốc An

#### Bước 1: Thiết lập tên Git

```powershell
git config user.name "Quoc An"
```

#### Bước 2: Thiết lập email Git

```powershell
git config user.email "EMAIL_CUA_AN"
```

#### Bước 3: Tạo nhánh cá nhân

```powershell
git switch -c feature/quoc-an-products
```

#### Bước 4: Thiết lập mã thành viên trong phiên PowerShell

```powershell
$env:MEMBER_ID = "quoc_an"
```

#### Bước 5: Thiết lập tên thành viên trong phiên PowerShell

```powershell
$env:MEMBER_NAME = "Quốc An"
```

### 6.4. Kiểm tra danh tính trước mỗi lần chạy

Mỗi thành viên chạy riêng từng lệnh sau:

#### Bước 1: Kiểm tra mã thành viên

```powershell
$env:MEMBER_ID
```

#### Bước 2: Kiểm tra tên thành viên

```powershell
$env:MEMBER_NAME
```

#### Bước 3: Kiểm tra tên Git

```powershell
git config user.name
```

#### Bước 4: Kiểm tra nhánh Git

```powershell
git branch --show-current
```

#### Bước 5: Kiểm tra hostname

```powershell
hostname
```

#### Bước 6: Chụp một hình chứa kết quả của các lệnh trên

---

## 7. Metadata bắt buộc trong chương trình

Mỗi kết quả Silver và Gold phải có các cột sau:

| Cột | Ý nghĩa |
|---|---|
| `processed_by` | Tên thành viên thực hiện |
| `member_id` | Mã thành viên |
| `machine_name` | Tên máy thực hiện |
| `processed_at` | Thời điểm xử lý |

Ví dụ:

```python
import os
import socket
from pyspark.sql.functions import current_timestamp, lit

member_id = os.environ["MEMBER_ID"]
member_name = os.environ["MEMBER_NAME"]
machine_name = socket.gethostname()

result = (
    result
    .withColumn("processed_by", lit(member_name))
    .withColumn("member_id", lit(member_id))
    .withColumn("machine_name", lit(machine_name))
    .withColumn("processed_at", current_timestamp())
)
```

Tên Spark application phải chứa mã thành viên:

```python
spark = (
    SparkSession.builder
    .master("local[*]")
    .appName(f"SparkSQL-ETL-{member_id}")
    .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    .getOrCreate()
)
```

---

## 8. Công việc chi tiết của Thành Danh

### 8.1. Ngày 1 – Cài đặt và nạp dữ liệu đơn hàng

1. Thực hiện toàn bộ phần cài đặt tại Mục 5.
2. Thực hiện toàn bộ phần danh tính tại Mục 6.1.
3. Chạy các lệnh kiểm tra tại Mục 6.4.
4. Đọc phương pháp tạo dữ liệu tại `data/README.md`.
5. Chạy `python scripts/generate_sample_data.py`.
6. Kiểm tra file `data/raw/orders.csv` đã được tạo.
7. Kiểm tra file có đúng 10.000 dòng dữ liệu, không tính header.
8. Kiểm tra bảng tham chiếu có đúng 100 sản phẩm từ `P001` đến `P100`.
9. Kiểm tra đơn hàng sử dụng mã khách hàng từ `C00001` đến `C02000`.
10. Xác nhận có đúng 25 dòng trùng `order_id`.
11. Xác nhận có đúng 20 dòng thiếu `order_date`.
12. Xác nhận có đúng 20 dòng có `quantity` nhỏ hơn hoặc bằng 0.
13. Xác nhận có đúng 20 dòng có `unit_price` âm.
14. Xác nhận có đúng 30 trạng thái sai kiểu chữ hoặc thừa khoảng trắng.
15. Tạo file `src/jobs/orders_thanh_danh.py`.
16. Khởi tạo SparkSession với app name `SparkSQL-ETL-thanh_danh`.
17. Khai báo schema tường minh cho dữ liệu đơn hàng.
18. Đọc file CSV bằng schema đã khai báo.
19. In schema dữ liệu đơn hàng.
20. Hiển thị 20 dòng đầu tiên.
21. Đếm tổng số dòng dữ liệu gốc.
22. Đếm số `order_id` bị trùng.
23. Đếm số dòng thiếu `order_date`.
24. Đếm số dòng có `quantity` không hợp lệ.
25. Đếm số dòng có `unit_price` không hợp lệ.
26. Đếm số trạng thái chưa chuẩn hóa.
27. Lưu bản dữ liệu gốc vào `output/bronze/orders`.
28. Chụp hình schema dữ liệu gốc.
29. Chụp hình số lượng lỗi dữ liệu gốc.
30. Commit dữ liệu mẫu và phần nạp dữ liệu.
31. Push nhánh `feature/thanh-danh-orders`.

### 8.2. Ngày 2 – Làm sạch và biến đổi đơn hàng

1. Chuyển `order_date` sang kiểu ngày.
2. Chuyển `quantity` sang kiểu số nguyên.
3. Chuyển `unit_price` sang kiểu số thực hoặc decimal.
4. Loại bỏ dòng thiếu `order_id`.
5. Loại bỏ dòng thiếu `customer_id`.
6. Loại bỏ dòng thiếu `product_id`.
7. Loại bỏ dòng có ngày không hợp lệ.
8. Loại bỏ dòng có `quantity` nhỏ hơn hoặc bằng 0.
9. Loại bỏ dòng có `unit_price` âm.
10. Loại bỏ bản ghi trùng theo `order_id`.
11. Xóa khoảng trắng thừa trong `status`.
12. Chuyển `status` thành chữ in hoa.
13. Chuẩn hóa trạng thái về `COMPLETED`, `CANCELLED` hoặc `PROCESSING`.
14. Tạo cột `revenue` bằng `quantity * unit_price`.
15. Tạo cột `year` từ `order_date`.
16. Tạo cột `month` từ `order_date`.
17. Tạo cột `year_month` từ `order_date`.
18. Thêm cột `processed_by`.
19. Thêm cột `member_id`.
20. Thêm cột `machine_name`.
21. Thêm cột `processed_at`.
22. In schema sau biến đổi.
23. Đếm số dòng sau làm sạch.
24. Kiểm tra lại số khóa trùng.
25. Kiểm tra lại số lượng không hợp lệ.
26. Kiểm tra lại giá bán không hợp lệ.
27. Lưu dữ liệu vào `output/silver/orders`.
28. Phân vùng dữ liệu theo `year_month`.
29. Tạo file `tests/test_orders.py`.
30. Viết kiểm tra `order_id` không null.
31. Viết kiểm tra `order_id` không trùng.
32. Viết kiểm tra `quantity > 0`.
33. Viết kiểm tra `unit_price >= 0`.
34. Viết kiểm tra `revenue >= 0`.
35. Chạy `pytest tests/test_orders.py -v`.
36. Chụp hình dữ liệu sau làm sạch.
37. Chụp hình kết quả kiểm thử.
38. Commit phần làm sạch và kiểm thử.
39. Push nhánh cá nhân.

### 8.3. Ngày 3 – Spark SQL, lưu kết quả và báo cáo

1. Đăng ký `orders_clean` thành temporary view `orders`.
2. Viết truy vấn đếm số đơn theo trạng thái.
3. Viết truy vấn tính doanh thu theo tháng.
4. Viết truy vấn tính giá trị đơn hàng trung bình.
5. Viết truy vấn tìm tháng có doanh thu cao nhất.
6. Hiển thị kết quả của từng truy vấn.
7. Lưu doanh thu theo tháng vào `output/gold/monthly_sales`.
8. Đọc lại `output/silver/orders`.
9. So sánh số dòng trước và sau khi lưu.
10. Đọc lại `output/gold/monthly_sales`.
11. Kiểm tra kết quả Gold không rỗng.
12. Bổ sung hàm phân tích doanh thu theo tháng vào `integrated_analysis.py`.
13. Chạy toàn bộ pipeline bằng `src/main.py`.
14. Chụp hình Spark application có mã `thanh_danh`.
15. Chụp hình kết quả doanh thu theo tháng.
16. Chụp hình thư mục Parquet Silver.
17. Chụp hình thư mục Parquet Gold.
18. Chụp hình `git log` của Thành Danh.
19. Viết mục giới thiệu đề tài trong file Word.
20. Vẽ sơ đồ kiến trúc dữ liệu cho file Word.
21. Viết phần nạp dữ liệu đơn hàng trong file Word.
22. Viết phần làm sạch đơn hàng trong file Word.
23. Viết phần phân tích đơn hàng trong file Word.
24. Chèn hình của Thành Danh vào đúng phần.
25. Ghi chú thích dưới từng hình.
26. Commit lần cuối.
27. Push nhánh cá nhân.

---

## 9. Công việc chi tiết của Hồng Vỹ

### 9.1. Ngày 1 – Cài đặt và nạp dữ liệu khách hàng

1. Thực hiện toàn bộ phần cài đặt tại Mục 5.
2. Thực hiện toàn bộ phần danh tính tại Mục 6.2.
3. Chạy các lệnh kiểm tra tại Mục 6.4.
4. Tạo file `data/raw/customers.json`.
5. Tạo đủ 2.000 khách hàng hợp lệ từ `C00001` đến `C02000`.
6. Thêm tối thiểu 3 dòng bị trùng `customer_id`.
7. Thêm tối thiểu 2 dòng thiếu `full_name`.
8. Thêm tối thiểu 3 email sai định dạng.
9. Thêm tên tỉnh hoặc vùng viết không thống nhất.
10. Thêm tối thiểu 2 ngày đăng ký sai định dạng.
11. Tạo file `src/jobs/customers_hong_vy.py`.
12. Khởi tạo SparkSession với app name `SparkSQL-ETL-hong_vy`.
13. Khai báo schema tường minh cho dữ liệu khách hàng.
14. Đọc file JSON bằng schema đã khai báo.
15. In schema dữ liệu khách hàng.
16. Hiển thị 20 dòng đầu tiên.
17. Đếm tổng số dòng dữ liệu gốc.
18. Đếm số `customer_id` bị trùng.
19. Đếm số dòng thiếu tên.
20. Đếm số email sai định dạng.
21. Đếm số ngày đăng ký không hợp lệ.
22. Lưu bản dữ liệu gốc vào `output/bronze/customers`.
23. Chụp hình schema dữ liệu gốc.
24. Chụp hình số lượng lỗi dữ liệu gốc.
25. Commit dữ liệu mẫu và phần nạp dữ liệu.
26. Push nhánh `feature/hong-vy-customers`.

### 9.2. Ngày 2 – Làm sạch và biến đổi khách hàng

1. Xóa khoảng trắng thừa trong `full_name`.
2. Chuẩn hóa cách viết hoa `full_name`.
3. Xóa khoảng trắng thừa trong `email`.
4. Chuyển `email` thành chữ thường.
5. Xóa khoảng trắng thừa trong `city`.
6. Chuẩn hóa cách viết hoa `city`.
7. Xóa khoảng trắng thừa trong `region`.
8. Chuyển `region` thành chữ in hoa.
9. Chuyển `signup_date` sang kiểu ngày.
10. Loại bỏ dòng thiếu `customer_id`.
11. Loại bỏ dòng thiếu `full_name`.
12. Loại bỏ email sai định dạng.
13. Loại bỏ ngày đăng ký không hợp lệ.
14. Loại bỏ bản ghi trùng theo `customer_id`.
15. Chuẩn hóa vùng về danh sách giá trị thống nhất.
16. Tạo cột `signup_year`.
17. Tạo cột `customer_segment` theo quy tắc của nhóm.
18. Thêm cột `processed_by`.
19. Thêm cột `member_id`.
20. Thêm cột `machine_name`.
21. Thêm cột `processed_at`.
22. In schema sau biến đổi.
23. Đếm số dòng sau làm sạch.
24. Kiểm tra lại số khóa trùng.
25. Kiểm tra lại số email sai định dạng.
26. Kiểm tra lại số ngày không hợp lệ.
27. Lưu dữ liệu vào `output/silver/customers`.
28. Phân vùng dữ liệu theo `region`.
29. Tạo file `tests/test_customers.py`.
30. Viết kiểm tra `customer_id` không null.
31. Viết kiểm tra `customer_id` không trùng.
32. Viết kiểm tra `full_name` không rỗng.
33. Viết kiểm tra email đúng định dạng.
34. Viết kiểm tra `region` thuộc danh sách cho phép.
35. Chạy `pytest tests/test_customers.py -v`.
36. Chụp hình dữ liệu sau làm sạch.
37. Chụp hình kết quả kiểm thử.
38. Commit phần làm sạch và kiểm thử.
39. Push nhánh cá nhân.

### 9.3. Ngày 3 – Spark SQL, lưu kết quả và báo cáo

1. Đăng ký `customers_clean` thành temporary view `customers`.
2. Viết truy vấn đếm khách hàng theo vùng.
3. Viết truy vấn đếm khách hàng theo năm đăng ký.
4. Viết truy vấn đếm khách hàng theo phân khúc.
5. Hiển thị kết quả của từng truy vấn.
6. Lưu kết quả khách hàng theo vùng vào `output/gold/customer_analysis`.
7. Đọc lại `output/silver/customers`.
8. So sánh số dòng trước và sau khi lưu.
9. Đọc lại `output/gold/customer_analysis`.
10. Kiểm tra kết quả Gold không rỗng.
11. Bổ sung truy vấn JOIN tính doanh thu theo vùng vào `integrated_analysis.py`.
12. Chạy toàn bộ pipeline bằng `src/main.py`.
13. Chụp hình Spark application có mã `hong_vy`.
14. Chụp hình kết quả khách hàng theo vùng.
15. Chụp hình kết quả doanh thu theo vùng.
16. Chụp hình thư mục Parquet Silver.
17. Chụp hình thư mục Parquet Gold.
18. Chụp hình `git log` của Hồng Vỹ.
19. Viết phần mô tả nguồn dữ liệu trong file Word.
20. Tạo bảng từ điển dữ liệu trong file Word.
21. Viết phần nạp dữ liệu khách hàng trong file Word.
22. Viết phần làm sạch khách hàng trong file Word.
23. Viết phần phân tích khách hàng trong file Word.
24. Chèn hình của Hồng Vỹ vào đúng phần.
25. Ghi chú thích dưới từng hình.
26. Kiểm tra số thứ tự toàn bộ hình trong báo cáo.
27. Commit lần cuối.
28. Push nhánh cá nhân.

---

## 10. Công việc chi tiết của Quốc An

### 10.1. Ngày 1 – Cài đặt và nạp dữ liệu sản phẩm

1. Thực hiện toàn bộ phần cài đặt tại Mục 5.
2. Thực hiện toàn bộ phần danh tính tại Mục 6.3.
3. Chạy các lệnh kiểm tra tại Mục 6.4.
4. Tạo file `docker-compose.yml`.
5. Khai báo dịch vụ PostgreSQL trong `docker-compose.yml`.
6. Tạo file `database/init.sql`.
7. Tạo bảng `products` trong `init.sql`.
8. Không đặt ràng buộc `PRIMARY KEY` trên bảng raw `products`.
9. Thêm tối thiểu 100 sản phẩm hợp lệ.
10. Thêm tối thiểu 3 sản phẩm bị trùng mã trong dữ liệu chuẩn bị.
11. Thêm tối thiểu 2 sản phẩm thiếu tên.
12. Thêm tối thiểu 2 sản phẩm có giá vốn âm.
13. Thêm tối thiểu 2 sản phẩm có tồn kho âm.
14. Thêm danh mục viết không thống nhất.
15. Khởi động PostgreSQL bằng Docker Compose.
16. Kiểm tra container PostgreSQL.
17. Kiểm tra bảng `products` đã được tạo.
18. Tạo file `src/jobs/products_quoc_an.py`.
19. Khởi tạo SparkSession với app name `SparkSQL-ETL-quoc_an`.
20. Thêm PostgreSQL JDBC driver cho Spark.
21. Khai báo JDBC URL.
22. Khai báo tên bảng cần đọc.
23. Khai báo tài khoản kết nối.
24. Đọc bảng `products` bằng JDBC.
25. In schema dữ liệu sản phẩm.
26. Hiển thị 20 dòng đầu tiên.
27. Đếm tổng số dòng dữ liệu gốc.
28. Đếm số mã sản phẩm bị trùng.
29. Đếm số sản phẩm thiếu tên.
30. Đếm số sản phẩm có giá vốn không hợp lệ.
31. Đếm số sản phẩm có tồn kho không hợp lệ.
32. Lưu bản dữ liệu gốc vào `output/bronze/products`.
33. Chụp hình container PostgreSQL.
34. Chụp hình schema sản phẩm.
35. Chụp hình số lượng lỗi dữ liệu gốc.
36. Commit database và phần nạp dữ liệu.
37. Push nhánh `feature/quoc-an-products`.

### 10.2. Ngày 2 – Làm sạch và biến đổi sản phẩm

1. Xóa khoảng trắng thừa trong `product_name`.
2. Chuẩn hóa cách viết hoa `product_name`.
3. Xóa khoảng trắng thừa trong `category`.
4. Chuyển `category` thành chữ in hoa.
5. Chuyển `cost_price` sang kiểu decimal.
6. Chuyển `stock_quantity` sang kiểu số nguyên.
7. Loại bỏ dòng thiếu `product_id`.
8. Loại bỏ dòng thiếu `product_name`.
9. Loại bỏ dòng có `cost_price` âm.
10. Loại bỏ dòng có `stock_quantity` âm.
11. Loại bỏ bản ghi trùng theo `product_id`.
12. Chuẩn hóa danh mục sản phẩm.
13. Tạo cột `stock_status`.
14. Gán `OUT_OF_STOCK` khi tồn kho bằng 0.
15. Gán `LOW_STOCK` khi tồn kho lớn hơn 0 và nhỏ hơn 10.
16. Gán `AVAILABLE` khi tồn kho từ 10 trở lên.
17. Thêm cột `processed_by`.
18. Thêm cột `member_id`.
19. Thêm cột `machine_name`.
20. Thêm cột `processed_at`.
21. In schema sau biến đổi.
22. Đếm số dòng sau làm sạch.
23. Kiểm tra lại số khóa trùng.
24. Kiểm tra lại số giá vốn không hợp lệ.
25. Kiểm tra lại số tồn kho không hợp lệ.
26. Lưu dữ liệu vào `output/silver/products`.
27. Phân vùng dữ liệu theo `category`.
28. Tạo file `tests/test_products.py`.
29. Viết kiểm tra `product_id` không null.
30. Viết kiểm tra `product_id` không trùng.
31. Viết kiểm tra `product_name` không rỗng.
32. Viết kiểm tra `cost_price >= 0`.
33. Viết kiểm tra `stock_quantity >= 0`.
34. Chạy `pytest tests/test_products.py -v`.
35. Chụp hình dữ liệu sau làm sạch.
36. Chụp hình kết quả kiểm thử.
37. Commit phần làm sạch và kiểm thử.
38. Push nhánh cá nhân.

### 10.3. Ngày 3 – Spark SQL, lưu kết quả và báo cáo

1. Đăng ký `products_clean` thành temporary view `products`.
2. Viết truy vấn đếm sản phẩm theo danh mục.
3. Viết truy vấn tính giá vốn trung bình theo danh mục.
4. Viết truy vấn đếm sản phẩm theo trạng thái tồn kho.
5. Hiển thị kết quả của từng truy vấn.
6. Lưu kết quả theo danh mục vào `output/gold/product_analysis`.
7. Đọc lại `output/silver/products`.
8. So sánh số dòng trước và sau khi lưu.
9. Đọc lại `output/gold/product_analysis`.
10. Kiểm tra kết quả Gold không rỗng.
11. Bổ sung truy vấn JOIN tính doanh thu và lợi nhuận theo danh mục vào `integrated_analysis.py`.
12. Tạo file `tests/test_integration.py`.
13. Viết kiểm tra đơn hàng không bị mất khóa khách hàng sau JOIN.
14. Viết kiểm tra đơn hàng không bị mất khóa sản phẩm sau JOIN.
15. Viết kiểm tra doanh thu không âm.
16. Viết kiểm tra lợi nhuận có kiểu số hợp lệ.
17. Chạy `pytest tests/test_integration.py -v`.
18. Chạy toàn bộ pipeline bằng `src/main.py`.
19. Chụp hình Spark application có mã `quoc_an`.
20. Chụp hình kết quả phân tích sản phẩm.
21. Chụp hình kết quả lợi nhuận theo danh mục.
22. Chụp hình thư mục Parquet Silver.
23. Chụp hình thư mục Parquet Gold.
24. Chụp hình kết quả kiểm thử tích hợp.
25. Chụp hình `git log` của Quốc An.
26. Viết phần nạp dữ liệu PostgreSQL trong file Word.
27. Viết phần làm sạch sản phẩm trong file Word.
28. Viết phần phân tích sản phẩm trong file Word.
29. Viết phần lưu trữ dữ liệu trong file Word.
30. Viết phần kiểm tra chất lượng dữ liệu trong file Word.
31. Viết phần kết luận trong file Word.
32. Chèn hình của Quốc An vào đúng phần.
33. Ghi chú thích dưới từng hình.
34. Commit lần cuối.
35. Push nhánh cá nhân.

---

## 11. Công việc tích hợp cuối ngày 3

Chỉ thực hiện phần này sau khi ba nhánh cá nhân đã hoàn thành.

1. Thành Danh tạo pull request cho nhánh đơn hàng.
2. Hồng Vỹ đọc phần thay đổi trong pull request của Thành Danh.
3. Quốc An đọc phần thay đổi trong pull request của Thành Danh.
4. Hồng Vỹ tạo pull request cho nhánh khách hàng.
5. Thành Danh đọc phần thay đổi trong pull request của Hồng Vỹ.
6. Quốc An đọc phần thay đổi trong pull request của Hồng Vỹ.
7. Quốc An tạo pull request cho nhánh sản phẩm.
8. Thành Danh đọc phần thay đổi trong pull request của Quốc An.
9. Hồng Vỹ đọc phần thay đổi trong pull request của Quốc An.
10. Nhóm sửa các lỗi được phát hiện trong quá trình review.
11. Nhóm merge nhánh đơn hàng.
12. Nhóm merge nhánh khách hàng.
13. Nhóm merge nhánh sản phẩm.
14. Mỗi thành viên chuyển về nhánh chính.
15. Mỗi thành viên cập nhật mã nguồn mới nhất.
16. Mỗi thành viên thiết lập lại `MEMBER_ID` của mình.
17. Mỗi thành viên thiết lập lại `MEMBER_NAME` của mình.
18. Mỗi thành viên khởi động PostgreSQL trên máy mình.
19. Mỗi thành viên chạy `python src/main.py` trên máy mình.
20. Mỗi thành viên chạy `pytest -v` trên máy mình.
21. Mỗi thành viên chụp hình pipeline chạy thành công trên máy mình.
22. Mỗi thành viên chụp hình toàn bộ kiểm thử thành công trên máy mình.
23. Nhóm đối chiếu số dòng kết quả trên ba máy.
24. Nhóm đối chiếu kết quả SQL trên ba máy.
25. Nhóm sửa lỗi nếu kết quả giữa các máy không giống nhau.
26. Nhóm chạy lại pipeline sau khi sửa lỗi.
27. Nhóm chạy lại kiểm thử sau khi sửa lỗi.
28. Nhóm chốt commit cuối cùng dùng để nộp bài.

---

## 12. Bố cục file Word và hình ảnh cần có

File Word chỉ cần các mục dưới đây. Nội dung tập trung vào thao tác đã làm, kết quả và hình ảnh minh chứng.

### Trang bìa

Thông tin phải có:

1. Tên trường.
2. Tên khoa hoặc bộ môn.
3. Tên học phần.
4. Tên đề tài.
5. Tên giảng viên.
6. Tên ba thành viên.
7. Lớp.
8. Địa điểm và năm thực hiện.

Không cần hình ảnh kỹ thuật ở trang bìa.

### Danh sách thành viên và bảng phân công

Thông tin phải có:

1. Họ tên.
2. Mã số sinh viên.
3. Nguồn dữ liệu phụ trách.
4. File mã nguồn phụ trách.
5. Truy vấn SQL phụ trách.
6. File kiểm thử phụ trách.
7. Phần báo cáo phụ trách.
8. Tỷ lệ đóng góp.

Hình ảnh nên có:

1. Ảnh `git log` thể hiện commit của ba thành viên.
2. Ảnh danh sách ba nhánh cá nhân.

### 1. Môi trường và công nghệ sử dụng

Nội dung phải có:

1. Java.
2. Python.
3. PySpark.
4. Spark SQL.
5. PostgreSQL.
6. Docker.
7. Git.

Hình ảnh phải có:

1. Ảnh phiên bản Java trên máy Thành Danh.
2. Ảnh phiên bản Spark trên máy Thành Danh.
3. Ảnh phiên bản Java trên máy Hồng Vỹ.
4. Ảnh phiên bản Spark trên máy Hồng Vỹ.
5. Ảnh phiên bản Java trên máy Quốc An.
6. Ảnh phiên bản Spark trên máy Quốc An.
7. Ảnh container PostgreSQL đang chạy.

### 2. Kiến trúc quy trình ETL

Nội dung phải có:

1. Ba nguồn dữ liệu.
2. Tầng Bronze.
3. Tầng Silver.
4. Tầng Gold.
5. Spark SQL.
6. Đầu ra Parquet.

Hình ảnh phải có:

1. Sơ đồ tổng thể nguồn → Bronze → Silver → Gold.
2. Sơ đồ quan hệ `customers` → `orders` → `products`.

### 3. Nạp dữ liệu từ nhiều nguồn

Nội dung phải có:

1. Nạp `orders.csv`.
2. Nạp `customers.json`.
3. Nạp bảng `products` qua JDBC.
4. Schema của từng nguồn.
5. Số dòng của từng nguồn.

Hình ảnh phải có:

1. Ảnh nạp CSV của Thành Danh.
2. Ảnh schema đơn hàng.
3. Ảnh nạp JSON của Hồng Vỹ.
4. Ảnh schema khách hàng.
5. Ảnh nạp JDBC của Quốc An.
6. Ảnh schema sản phẩm.

### 4. Làm sạch và biến đổi dữ liệu

Nội dung phải có:

1. Các lỗi trong dữ liệu đơn hàng.
2. Cách làm sạch dữ liệu đơn hàng.
3. Các cột mới của dữ liệu đơn hàng.
4. Các lỗi trong dữ liệu khách hàng.
5. Cách làm sạch dữ liệu khách hàng.
6. Các cột mới của dữ liệu khách hàng.
7. Các lỗi trong dữ liệu sản phẩm.
8. Cách làm sạch dữ liệu sản phẩm.
9. Các cột mới của dữ liệu sản phẩm.
10. Bảng so sánh số dòng trước và sau làm sạch.

Hình ảnh phải có:

1. Ảnh lỗi đơn hàng trước làm sạch.
2. Ảnh đơn hàng sau làm sạch.
3. Ảnh lỗi khách hàng trước làm sạch.
4. Ảnh khách hàng sau làm sạch.
5. Ảnh lỗi sản phẩm trước làm sạch.
6. Ảnh sản phẩm sau làm sạch.
7. Ảnh các cột metadata có tên từng thành viên.

### 5. Phân tích bằng Spark SQL

Nội dung phải có:

1. Số đơn hàng theo trạng thái.
2. Doanh thu theo tháng.
3. Giá trị đơn hàng trung bình.
4. Số khách hàng theo vùng.
5. Số khách hàng theo phân khúc.
6. Số sản phẩm theo danh mục.
7. Trạng thái tồn kho.
8. Doanh thu theo vùng sau JOIN.
9. Doanh thu theo danh mục sau JOIN.
10. Lợi nhuận theo danh mục sau JOIN.

Hình ảnh phải có:

1. Ảnh kết quả SQL của Thành Danh.
2. Ảnh kết quả SQL của Hồng Vỹ.
3. Ảnh kết quả SQL của Quốc An.
4. Ảnh kết quả JOIN ba nguồn.
5. Biểu đồ doanh thu theo tháng.
6. Biểu đồ doanh thu theo vùng.
7. Biểu đồ doanh thu hoặc lợi nhuận theo danh mục.

### 6. Lưu trữ dữ liệu

Nội dung phải có:

1. Dữ liệu Bronze.
2. Dữ liệu Silver.
3. Dữ liệu Gold.
4. Định dạng Parquet.
5. Cách phân vùng dữ liệu.
6. Đường dẫn lưu kết quả.

Hình ảnh phải có:

1. Ảnh thư mục `output/bronze`.
2. Ảnh thư mục `output/silver`.
3. Ảnh thư mục `output/gold`.
4. Ảnh các thư mục partition.
5. Ảnh đọc lại dữ liệu Parquet thành công.

### 7. Kiểm tra chất lượng dữ liệu

Nội dung phải có:

1. Kiểm tra null.
2. Kiểm tra khóa trùng.
3. Kiểm tra số lượng âm.
4. Kiểm tra giá âm.
5. Kiểm tra email.
6. Kiểm tra khóa sau JOIN.
7. Kiểm tra số dòng sau khi lưu.
8. Kết quả kiểm thử của từng thành viên.

Hình ảnh phải có:

1. Ảnh `test_orders.py` chạy thành công.
2. Ảnh `test_customers.py` chạy thành công.
3. Ảnh `test_products.py` chạy thành công.
4. Ảnh `test_integration.py` chạy thành công.
5. Ảnh `pytest -v` chạy thành công trên cả ba máy.

### 8. Kết quả đóng góp của từng thành viên

Nội dung phải có:

1. Công việc Thành Danh đã hoàn thành.
2. Công việc Hồng Vỹ đã hoàn thành.
3. Công việc Quốc An đã hoàn thành.
4. Danh sách file mỗi người phụ trách.
5. Danh sách commit của mỗi người.
6. Xác nhận cả ba máy chạy được pipeline.

Hình ảnh phải có:

1. Ảnh pipeline chạy trên máy Thành Danh.
2. Ảnh pipeline chạy trên máy Hồng Vỹ.
3. Ảnh pipeline chạy trên máy Quốc An.
4. Ảnh Git branch của Thành Danh.
5. Ảnh Git branch của Hồng Vỹ.
6. Ảnh Git branch của Quốc An.

### 9. Kết luận

Nội dung phải có:

1. Các yêu cầu đã hoàn thành.
2. Kết quả ETL đạt được.
3. Kết quả phân tích chính.
4. Hạn chế của bài làm.
5. Hướng mở rộng.

Không bắt buộc có hình ảnh trong phần kết luận.

---

## 13. Quy tắc đặt tên hình ảnh

### Thành Danh

```text
TD_01_cai_dat_spark.png
TD_02_danh_tinh_may.png
TD_03_schema_orders.png
TD_04_loi_orders.png
TD_05_orders_clean.png
TD_06_sql_monthly_sales.png
TD_07_luu_parquet.png
TD_08_pytest.png
TD_09_git_log.png
```

### Hồng Vỹ

```text
HV_01_cai_dat_spark.png
HV_02_danh_tinh_may.png
HV_03_schema_customers.png
HV_04_loi_customers.png
HV_05_customers_clean.png
HV_06_sql_region.png
HV_07_luu_parquet.png
HV_08_pytest.png
HV_09_git_log.png
```

### Quốc An

```text
QA_01_cai_dat_spark.png
QA_02_danh_tinh_may.png
QA_03_postgresql.png
QA_04_schema_products.png
QA_05_loi_products.png
QA_06_products_clean.png
QA_07_sql_category.png
QA_08_luu_parquet.png
QA_09_pytest.png
QA_10_git_log.png
```

Mỗi hình phải hiển thị rõ nội dung. Mỗi hình phải có chú thích trong Word. Không dùng lại cùng một ảnh để chứng minh cho nhiều thành viên.

---

## 14. Checklist trước khi nộp

### 14.1. Mã nguồn

- [ ] Có file nạp CSV.
- [ ] Có file nạp JSON.
- [ ] Có file nạp PostgreSQL qua JDBC.
- [ ] Có schema tường minh.
- [ ] Có xử lý null.
- [ ] Có xử lý trùng khóa.
- [ ] Có chuẩn hóa chuỗi.
- [ ] Có chuyển đổi ngày.
- [ ] Có tạo cột mới.
- [ ] Có metadata người thực hiện.
- [ ] Có temporary view.
- [ ] Có truy vấn Spark SQL.
- [ ] Có JOIN ba nguồn.
- [ ] Có lưu Bronze.
- [ ] Có lưu Silver.
- [ ] Có lưu Gold.
- [ ] Có đọc lại Parquet.
- [ ] Có kiểm thử riêng từng nguồn.
- [ ] Có kiểm thử tích hợp.

### 14.2. Minh chứng thành viên

- [ ] Có tên Thành Danh trong Spark application.
- [ ] Có tên Hồng Vỹ trong Spark application.
- [ ] Có tên Quốc An trong Spark application.
- [ ] Có hostname máy Thành Danh.
- [ ] Có hostname máy Hồng Vỹ.
- [ ] Có hostname máy Quốc An.
- [ ] Có Git branch của Thành Danh.
- [ ] Có Git branch của Hồng Vỹ.
- [ ] Có Git branch của Quốc An.
- [ ] Có commit riêng của Thành Danh.
- [ ] Có commit riêng của Hồng Vỹ.
- [ ] Có commit riêng của Quốc An.
- [ ] Cả ba máy đều chạy được `src/main.py`.
- [ ] Cả ba máy đều chạy được `pytest -v`.

### 14.3. File Word

- [ ] Có trang bìa.
- [ ] Có danh sách thành viên.
- [ ] Có bảng phân công.
- [ ] Có mục môi trường.
- [ ] Có mục kiến trúc ETL.
- [ ] Có mục nạp dữ liệu.
- [ ] Có mục làm sạch và biến đổi.
- [ ] Có mục Spark SQL.
- [ ] Có mục lưu trữ.
- [ ] Có mục kiểm tra dữ liệu.
- [ ] Có mục đóng góp của thành viên.
- [ ] Có kết luận.
- [ ] Mọi hình đều có số thứ tự.
- [ ] Mọi hình đều có chú thích.
- [ ] Hình ảnh không bị mờ.
- [ ] Hình ảnh không bị cắt mất tên thành viên.

---

## 15. Tiêu chí hoàn thành trong 3 ngày

Bài được xem là hoàn thành khi đáp ứng đồng thời các điều kiện sau:

1. Ba nguồn dữ liệu đều được nạp thành công.
2. Ba nguồn dữ liệu đều được làm sạch.
3. Ba nguồn dữ liệu đều có bước biến đổi.
4. Ba nguồn dữ liệu đều được đăng ký temporary view.
5. Ba thành viên đều có truy vấn Spark SQL riêng.
6. Ba nguồn dữ liệu được JOIN thành công.
7. Dữ liệu được lưu thành Bronze, Silver và Gold.
8. Dữ liệu Parquet được đọc lại thành công.
9. Tất cả kiểm thử đều đạt.
10. Cả ba máy đều chạy được pipeline cuối cùng.
11. File Word có đủ các mục tại Mục 12.
12. File Word có hình ảnh của cả ba thành viên.
13. Git có commit độc lập của cả ba thành viên.

