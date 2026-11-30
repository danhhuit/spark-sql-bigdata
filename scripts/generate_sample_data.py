"""Generate deterministic, realistic Vietnamese e-commerce sample data.

The script intentionally injects a small, documented set of quality issues so
the Spark ETL job can demonstrate detection and cleaning. It always writes
exactly 10,000 order rows and uses only synthetic customer identifiers.
"""

from __future__ import annotations

import csv
import math
import random
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path


SEED = 20261130
ORDER_COUNT = 10_000
CUSTOMER_COUNT = 2_000
START_DATE = date(2024, 1, 1)
END_DATE = date(2026, 11, 29)

DUPLICATE_ID_COUNT = 25
MISSING_DATE_COUNT = 20
INVALID_QUANTITY_COUNT = 20
NEGATIVE_PRICE_COUNT = 20
INCONSISTENT_STATUS_COUNT = 30

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ORDERS_PATH = PROJECT_ROOT / "data" / "raw" / "orders.csv"
PRODUCT_REFERENCE_PATH = PROJECT_ROOT / "data" / "reference" / "products_reference.csv"


@dataclass(frozen=True)
class Product:
    product_id: str
    product_name: str
    category: str
    list_price: int


PRODUCT_DEFINITIONS: list[tuple[str, str, int]] = [
    # Điện thoại (12)
    ("iPhone 13 128GB", "DIEN_THOAI", 12_990_000),
    ("iPhone 15 128GB", "DIEN_THOAI", 17_990_000),
    ("Samsung Galaxy A16 128GB", "DIEN_THOAI", 4_490_000),
    ("Samsung Galaxy A56 5G 256GB", "DIEN_THOAI", 10_990_000),
    ("Samsung Galaxy S25 256GB", "DIEN_THOAI", 22_990_000),
    ("Xiaomi Redmi Note 14 128GB", "DIEN_THOAI", 4_990_000),
    ("POCO X7 5G 256GB", "DIEN_THOAI", 7_490_000),
    ("OPPO Reno13 F 256GB", "DIEN_THOAI", 9_990_000),
    ("vivo V50 Lite 256GB", "DIEN_THOAI", 8_490_000),
    ("realme 14 5G 256GB", "DIEN_THOAI", 8_990_000),
    ("HONOR X8c 256GB", "DIEN_THOAI", 6_990_000),
    ("Nokia 3210 4G", "DIEN_THOAI", 1_590_000),
    # Laptop (12)
    ("HP 240 G10 Core i5 16GB 512GB", "LAPTOP", 16_990_000),
    ("HP 15 Ryzen 5 16GB 512GB", "LAPTOP", 15_990_000),
    ("ASUS Vivobook 14 Core i5 16GB 512GB", "LAPTOP", 17_490_000),
    ("ASUS Zenbook 14 OLED 16GB 512GB", "LAPTOP", 25_990_000),
    ("Dell Inspiron 15 Core i5 16GB 512GB", "LAPTOP", 18_990_000),
    ("Dell Latitude 3450 Core i5 16GB 512GB", "LAPTOP", 21_490_000),
    ("MacBook Air 13 M2 16GB 256GB", "LAPTOP", 22_490_000),
    ("MacBook Air 13 M4 16GB 512GB", "LAPTOP", 31_990_000),
    ("Acer Aspire Lite 14 Ryzen 7 16GB 512GB", "LAPTOP", 16_490_000),
    ("MSI Modern 15 Core i5 16GB 512GB", "LAPTOP", 18_990_000),
    ("Lenovo IdeaPad Slim 3 Core i5 16GB 512GB", "LAPTOP", 17_990_000),
    ("Lenovo LOQ Gaming RTX 4050 24GB 512GB", "LAPTOP", 25_990_000),
    # Máy tính bảng (6)
    ("iPad Gen 10 WiFi 64GB", "MAY_TINH_BANG", 8_990_000),
    ("iPad Air M2 WiFi 128GB", "MAY_TINH_BANG", 15_990_000),
    ("Samsung Galaxy Tab A9 WiFi 64GB", "MAY_TINH_BANG", 3_490_000),
    ("Samsung Galaxy Tab S9 FE 128GB", "MAY_TINH_BANG", 9_990_000),
    ("Xiaomi Pad 7 128GB", "MAY_TINH_BANG", 8_490_000),
    ("Lenovo Tab M11 128GB", "MAY_TINH_BANG", 5_490_000),
    # Phụ kiện (22)
    ("Chuột có dây Logitech M90", "PHU_KIEN", 109_000),
    ("Chuột không dây Logitech M196", "PHU_KIEN", 239_000),
    ("Chuột không dây Rapoo 1620", "PHU_KIEN", 159_000),
    ("Chuột gaming Logitech G102", "PHU_KIEN", 399_000),
    ("Bàn phím Logitech K120", "PHU_KIEN", 189_000),
    ("Bàn phím cơ DareU EK87", "PHU_KIEN", 649_000),
    ("Bàn phím không dây Logitech K380", "PHU_KIEN", 749_000),
    ("Cáp USB-C 1m Anker", "PHU_KIEN", 189_000),
    ("Cáp Lightning 1m MFi", "PHU_KIEN", 249_000),
    ("Củ sạc nhanh USB-C 20W", "PHU_KIEN", 349_000),
    ("Củ sạc GaN 65W", "PHU_KIEN", 790_000),
    ("Pin sạc dự phòng 10000mAh", "PHU_KIEN", 459_000),
    ("Pin sạc dự phòng 20000mAh", "PHU_KIEN", 749_000),
    ("Giá đỡ laptop nhôm", "PHU_KIEN", 299_000),
    ("Balo laptop 15.6 inch", "PHU_KIEN", 499_000),
    ("Túi chống sốc laptop 14 inch", "PHU_KIEN", 199_000),
    ("Webcam Logitech C270", "PHU_KIEN", 549_000),
    ("Hub USB-C 5 trong 1", "PHU_KIEN", 699_000),
    ("Ổ cắm điện chống quá tải", "PHU_KIEN", 289_000),
    ("Đế tản nhiệt laptop", "PHU_KIEN", 359_000),
    ("Bút cảm ứng cho máy tính bảng", "PHU_KIEN", 890_000),
    ("Miếng lót chuột cỡ lớn", "PHU_KIEN", 129_000),
    # Âm thanh (10)
    ("Tai nghe Bluetooth Redmi Buds 6", "AM_THANH", 790_000),
    ("Tai nghe Samsung Galaxy Buds FE", "AM_THANH", 1_590_000),
    ("Apple AirPods 4", "AM_THANH", 3_490_000),
    ("Tai nghe chụp tai Sony WH-CH520", "AM_THANH", 1_190_000),
    ("Tai nghe gaming HyperX Cloud Stinger 2", "AM_THANH", 1_290_000),
    ("Loa Bluetooth JBL Go 4", "AM_THANH", 1_090_000),
    ("Loa Bluetooth JBL Flip 6", "AM_THANH", 2_490_000),
    ("Loa Bluetooth Sony SRS-XB100", "AM_THANH", 1_290_000),
    ("Micro không dây mini USB-C", "AM_THANH", 549_000),
    ("Soundbar Samsung 2.1 kênh", "AM_THANH", 3_990_000),
    # Màn hình và TV (10)
    ("Màn hình LG 24 inch Full HD 100Hz", "MAN_HINH_TV", 2_590_000),
    ("Màn hình Samsung 24 inch Full HD 100Hz", "MAN_HINH_TV", 2_690_000),
    ("Màn hình Dell 27 inch QHD", "MAN_HINH_TV", 6_490_000),
    ("Màn hình ASUS 27 inch Gaming 180Hz", "MAN_HINH_TV", 5_490_000),
    ("Màn hình Xiaomi 34 inch Ultrawide", "MAN_HINH_TV", 8_490_000),
    ("Google TV TCL 43 inch 4K", "MAN_HINH_TV", 6_490_000),
    ("Smart TV Samsung 50 inch 4K", "MAN_HINH_TV", 9_990_000),
    ("Google TV Sony 55 inch 4K", "MAN_HINH_TV", 15_990_000),
    ("Smart TV LG OLED 55 inch", "MAN_HINH_TV", 27_990_000),
    ("Máy chiếu mini Full HD", "MAN_HINH_TV", 3_490_000),
    # Gia dụng (16)
    ("Nồi cơm điện Sharp 1.8 lít", "GIA_DUNG", 890_000),
    ("Nồi chiên không dầu Philips 4.1 lít", "GIA_DUNG", 2_290_000),
    ("Máy xay sinh tố Panasonic", "GIA_DUNG", 1_190_000),
    ("Ấm siêu tốc inox 1.7 lít", "GIA_DUNG", 399_000),
    ("Bếp từ đơn Sunhouse", "GIA_DUNG", 899_000),
    ("Quạt đứng Asia Vina", "GIA_DUNG", 790_000),
    ("Máy lọc không khí Xiaomi", "GIA_DUNG", 2_990_000),
    ("Robot hút bụi lau nhà Xiaomi", "GIA_DUNG", 5_990_000),
    ("Máy hút bụi cầm tay Deerma", "GIA_DUNG", 1_190_000),
    ("Lò vi sóng Sharp 20 lít", "GIA_DUNG", 1_790_000),
    ("Máy giặt Samsung Inverter 9kg", "GIA_DUNG", 7_990_000),
    ("Tủ lạnh Panasonic Inverter 251 lít", "GIA_DUNG", 9_990_000),
    ("Máy lạnh Daikin Inverter 1 HP", "GIA_DUNG", 10_490_000),
    ("Máy nước nóng trực tiếp Ariston", "GIA_DUNG", 2_790_000),
    ("Máy sấy tóc ion âm Philips", "GIA_DUNG", 890_000),
    ("Bàn ủi hơi nước Tefal", "GIA_DUNG", 1_290_000),
    # Thiết bị mạng (6)
    ("Router WiFi 6 TP-Link AX1500", "THIET_BI_MANG", 990_000),
    ("Router WiFi 6 ASUS AX1800", "THIET_BI_MANG", 1_690_000),
    ("Bộ Mesh WiFi TP-Link Deco 2 pack", "THIET_BI_MANG", 2_290_000),
    ("USB WiFi băng tần kép", "THIET_BI_MANG", 299_000),
    ("Switch mạng Gigabit 8 cổng", "THIET_BI_MANG", 599_000),
    ("Camera WiFi trong nhà 2K", "THIET_BI_MANG", 749_000),
    # Thiết bị lưu trữ (6)
    ("USB 3.2 64GB", "LUU_TRU", 179_000),
    ("USB 3.2 128GB", "LUU_TRU", 299_000),
    ("Thẻ nhớ microSD 128GB", "LUU_TRU", 329_000),
    ("SSD SATA 512GB", "LUU_TRU", 990_000),
    ("SSD NVMe 1TB", "LUU_TRU", 1_790_000),
    ("Ổ cứng di động 2TB", "LUU_TRU", 2_190_000),
]

CATEGORY_POPULARITY = {
    "DIEN_THOAI": 1.25,
    "LAPTOP": 0.70,
    "MAY_TINH_BANG": 0.65,
    "PHU_KIEN": 2.20,
    "AM_THANH": 1.45,
    "MAN_HINH_TV": 0.55,
    "GIA_DUNG": 1.15,
    "THIET_BI_MANG": 0.85,
    "LUU_TRU": 1.15,
}


def build_products() -> list[Product]:
    if len(PRODUCT_DEFINITIONS) != 100:
        raise ValueError(f"Expected 100 products, got {len(PRODUCT_DEFINITIONS)}")
    return [
        Product(f"P{index:03d}", name, category, price)
        for index, (name, category, price) in enumerate(PRODUCT_DEFINITIONS, start=1)
    ]


def is_tet_period(value: date) -> bool:
    periods = (
        (date(2024, 1, 25), date(2024, 2, 9)),
        (date(2025, 1, 13), date(2025, 1, 28)),
        (date(2026, 2, 1), date(2026, 2, 16)),
    )
    return any(start <= value <= end for start, end in periods)


def is_major_campaign(value: date) -> bool:
    return value.month in {9, 11, 12} and abs(value.day - value.month) <= 2


def build_calendar() -> tuple[list[date], list[float]]:
    values: list[date] = []
    weights: list[float] = []
    current = START_DATE
    while current <= END_DATE:
        weight = 1.0
        if current.weekday() >= 5:
            weight *= 1.15
        if current.day == current.month:
            weight *= 1.65
        if is_major_campaign(current):
            weight *= 2.80
        if is_tet_period(current):
            weight *= 1.75
        if current.month == 12:
            weight *= 1.20
        values.append(current)
        weights.append(weight)
        current += timedelta(days=1)
    return values, weights


def product_weight(product: Product) -> float:
    affordability = max(0.40, min(2.50, (1_500_000 / product.list_price) ** 0.22))
    return CATEGORY_POPULARITY[product.category] * affordability


def choose_quantity(rng: random.Random, product: Product) -> int:
    if product.list_price >= 5_000_000:
        return rng.choices([1, 2, 3], weights=[93, 6, 1], k=1)[0]
    if product.list_price >= 1_000_000:
        return rng.choices([1, 2, 3, 4], weights=[80, 15, 4, 1], k=1)[0]
    return rng.choices([1, 2, 3, 4, 5], weights=[61, 24, 10, 4, 1], k=1)[0]


def choose_status(rng: random.Random, order_date: date) -> str:
    age = (END_DATE - order_date).days
    if age <= 7:
        return rng.choices(
            ["COMPLETED", "CANCELLED", "PROCESSING"], weights=[68, 7, 25], k=1
        )[0]
    return rng.choices(
        ["COMPLETED", "CANCELLED", "PROCESSING"], weights=[89, 10, 1], k=1
    )[0]


def selling_price(rng: random.Random, product: Product, order_date: date) -> int:
    if is_major_campaign(order_date):
        factor = rng.uniform(0.78, 0.94)
    elif order_date.day == order_date.month:
        factor = rng.uniform(0.84, 0.96)
    elif order_date.weekday() >= 5:
        factor = rng.uniform(0.92, 1.00)
    else:
        factor = rng.uniform(0.95, 1.02)
    return max(10_000, int(round(product.list_price * factor / 1_000) * 1_000))


def generate_orders(products: list[Product]) -> list[dict[str, object]]:
    rng = random.Random(SEED)
    calendar, calendar_weights = build_calendar()
    product_weights = [product_weight(product) for product in products]
    customer_ids = [f"C{index:05d}" for index in range(1, CUSTOMER_COUNT + 1)]
    customer_weights = [1 / math.pow(index, 0.32) for index in range(1, CUSTOMER_COUNT + 1)]

    generated: list[dict[str, object]] = []
    for _ in range(ORDER_COUNT):
        order_date = rng.choices(calendar, weights=calendar_weights, k=1)[0]
        product = rng.choices(products, weights=product_weights, k=1)[0]
        generated.append(
            {
                "customer_id": rng.choices(customer_ids, weights=customer_weights, k=1)[0],
                "product_id": product.product_id,
                "order_date": order_date,
                "quantity": choose_quantity(rng, product),
                "unit_price": selling_price(rng, product, order_date),
                "status": choose_status(rng, order_date),
            }
        )

    generated.sort(key=lambda row: (row["order_date"], row["customer_id"], row["product_id"]))
    for index, row in enumerate(generated, start=1):
        row["order_id"] = f"O{index:05d}"

    indices = list(range(ORDER_COUNT))
    rng.shuffle(indices)
    cursor = 0

    duplicate_indices = indices[cursor : cursor + DUPLICATE_ID_COUNT]
    cursor += DUPLICATE_ID_COUNT
    missing_date_indices = indices[cursor : cursor + MISSING_DATE_COUNT]
    cursor += MISSING_DATE_COUNT
    invalid_quantity_indices = indices[cursor : cursor + INVALID_QUANTITY_COUNT]
    cursor += INVALID_QUANTITY_COUNT
    negative_price_indices = indices[cursor : cursor + NEGATIVE_PRICE_COUNT]
    cursor += NEGATIVE_PRICE_COUNT
    inconsistent_status_indices = indices[cursor : cursor + INCONSISTENT_STATUS_COUNT]

    for index in duplicate_indices:
        source_index = index - 1 if index > 0 else 1
        generated[index]["order_id"] = generated[source_index]["order_id"]
    for index in missing_date_indices:
        generated[index]["order_date"] = ""
    for position, index in enumerate(invalid_quantity_indices):
        generated[index]["quantity"] = 0 if position % 2 == 0 else -1
    for index in negative_price_indices:
        generated[index]["unit_price"] = -abs(int(generated[index]["unit_price"]))

    status_variants = {
        "COMPLETED": ["completed", "Completed", " COMPLETED "],
        "CANCELLED": ["cancelled", "Cancelled", " CANCELLED "],
        "PROCESSING": ["processing", "Processing", " PROCESSING "],
    }
    for index in inconsistent_status_indices:
        canonical = str(generated[index]["status"])
        generated[index]["status"] = rng.choice(status_variants[canonical])

    for row in generated:
        if isinstance(row["order_date"], date):
            row["order_date"] = row["order_date"].isoformat()

    return generated


def write_product_reference(products: list[Product]) -> None:
    PRODUCT_REFERENCE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with PRODUCT_REFERENCE_PATH.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "product_id",
                "product_name",
                "category",
                "list_price",
                "popularity_weight",
            ],
        )
        writer.writeheader()
        for product in products:
            writer.writerow(
                {
                    "product_id": product.product_id,
                    "product_name": product.product_name,
                    "category": product.category,
                    "list_price": product.list_price,
                    "popularity_weight": f"{product_weight(product):.4f}",
                }
            )


def write_orders(orders: list[dict[str, object]]) -> None:
    ORDERS_PATH.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "order_id",
        "customer_id",
        "product_id",
        "order_date",
        "quantity",
        "unit_price",
        "status",
    ]
    with ORDERS_PATH.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(orders)


def summarize(orders: list[dict[str, object]]) -> dict[str, int]:
    order_ids = [str(row["order_id"]) for row in orders]
    canonical_statuses = {"COMPLETED", "CANCELLED", "PROCESSING"}
    return {
        "rows": len(orders),
        "unique_order_ids": len(set(order_ids)),
        "duplicate_order_rows": len(order_ids) - len(set(order_ids)),
        "missing_dates": sum(not row["order_date"] for row in orders),
        "invalid_quantities": sum(int(row["quantity"]) <= 0 for row in orders),
        "negative_prices": sum(int(row["unit_price"]) < 0 for row in orders),
        "inconsistent_statuses": sum(
            str(row["status"]) not in canonical_statuses for row in orders
        ),
    }


def validate(summary: dict[str, int]) -> None:
    expected = {
        "rows": ORDER_COUNT,
        "unique_order_ids": ORDER_COUNT - DUPLICATE_ID_COUNT,
        "duplicate_order_rows": DUPLICATE_ID_COUNT,
        "missing_dates": MISSING_DATE_COUNT,
        "invalid_quantities": INVALID_QUANTITY_COUNT,
        "negative_prices": NEGATIVE_PRICE_COUNT,
        "inconsistent_statuses": INCONSISTENT_STATUS_COUNT,
    }
    if summary != expected:
        raise ValueError(f"Generated data validation failed: expected {expected}, got {summary}")


def main() -> None:
    products = build_products()
    orders = generate_orders(products)
    summary = summarize(orders)
    validate(summary)
    write_product_reference(products)
    write_orders(orders)

    print(f"Generated product reference: {PRODUCT_REFERENCE_PATH}")
    print(f"Generated orders: {ORDERS_PATH}")
    for key, value in summary.items():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()

