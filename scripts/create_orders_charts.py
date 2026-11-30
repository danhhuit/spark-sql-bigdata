"""Create report-ready charts from Thành Danh's Gold Parquet outputs."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.ticker import FuncFormatter


PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOLD_ROOT = PROJECT_ROOT / "output" / "gold"
IMAGE_ROOT = PROJECT_ROOT / "report" / "images" / "thanh_danh"

MONTHLY_CHART_PATH = IMAGE_ROOT / "TD_BIEUDO_01_doanh_thu_theo_thang.png"
STATUS_CHART_PATH = IMAGE_ROOT / "TD_BIEUDO_02_so_don_theo_trang_thai.png"


def billion_vnd(value: float, _position: int) -> str:
    """Format an axis value as billions of Vietnamese đồng."""
    return f"{value / 1_000_000_000:.1f}"


def create_monthly_revenue_chart() -> Path:
    """Render completed monthly revenue as a line chart."""
    monthly = pd.read_parquet(GOLD_ROOT / "monthly_sales").sort_values("sales_month")
    if monthly.empty:
        raise ValueError("monthly_sales Gold output is empty")

    fig, axis = plt.subplots(figsize=(16, 9))
    axis.plot(
        monthly["sales_month"],
        monthly["total_revenue"],
        color="#1565C0",
        linewidth=2.5,
        marker="o",
        markersize=4,
    )
    axis.fill_between(
        monthly["sales_month"],
        monthly["total_revenue"],
        color="#90CAF9",
        alpha=0.25,
    )
    axis.set_title("Doanh thu đơn hàng hoàn thành theo tháng", fontsize=20, weight="bold")
    axis.set_xlabel("Tháng", fontsize=13)
    axis.set_ylabel("Doanh thu (tỷ đồng)", fontsize=13)
    axis.yaxis.set_major_formatter(FuncFormatter(billion_vnd))
    axis.tick_params(axis="x", rotation=55, labelsize=9)
    axis.grid(axis="y", alpha=0.25)

    top_row = monthly.loc[monthly["total_revenue"].idxmax()]
    axis.annotate(
        f"Cao nhất: {top_row['sales_month']}\n{top_row['total_revenue'] / 1_000_000_000:.3f} tỷ đồng",
        xy=(top_row["sales_month"], top_row["total_revenue"]),
        xytext=(10, 25),
        textcoords="offset points",
        arrowprops={"arrowstyle": "->", "color": "#C62828"},
        fontsize=11,
        color="#C62828",
        weight="bold",
    )
    fig.text(
        0.01,
        0.01,
        "Nguồn: dữ liệu thương mại điện tử mô phỏng – xử lý Spark SQL bởi Thành Danh",
        fontsize=9,
        color="#555555",
    )
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    IMAGE_ROOT.mkdir(parents=True, exist_ok=True)
    fig.savefig(MONTHLY_CHART_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)
    return MONTHLY_CHART_PATH


def create_status_chart() -> Path:
    """Render order counts grouped by normalized status."""
    status = pd.read_parquet(GOLD_ROOT / "orders_by_status").sort_values("status")
    if status.empty:
        raise ValueError("orders_by_status Gold output is empty")

    colors = {
        "COMPLETED": "#2E7D32",
        "CANCELLED": "#C62828",
        "PROCESSING": "#EF6C00",
    }
    bar_colors = [colors.get(value, "#546E7A") for value in status["status"]]

    fig, axis = plt.subplots(figsize=(12, 7))
    bars = axis.bar(status["status"], status["total_orders"], color=bar_colors)
    axis.set_title("Số đơn hàng sau làm sạch theo trạng thái", fontsize=20, weight="bold")
    axis.set_xlabel("Trạng thái", fontsize=13)
    axis.set_ylabel("Số đơn hàng", fontsize=13)
    axis.grid(axis="y", alpha=0.25)
    axis.bar_label(bars, labels=[f"{value:,}" for value in status["total_orders"]], padding=5)
    fig.text(
        0.01,
        0.01,
        "Nguồn: dữ liệu thương mại điện tử mô phỏng – xử lý Spark SQL bởi Thành Danh",
        fontsize=9,
        color="#555555",
    )
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    IMAGE_ROOT.mkdir(parents=True, exist_ok=True)
    fig.savefig(STATUS_CHART_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)
    return STATUS_CHART_PATH


def main() -> None:
    monthly_path = create_monthly_revenue_chart()
    status_path = create_status_chart()
    print(f"MONTHLY_CHART={monthly_path}")
    print(f"STATUS_CHART={status_path}")
    print("CHART_CREATION_STATUS=OK")


if __name__ == "__main__":
    main()
