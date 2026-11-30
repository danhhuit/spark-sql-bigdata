"""Create report-ready charts from the integrated Gold Parquet outputs."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOLD_ROOT = PROJECT_ROOT / "output" / "gold"
IMAGE_ROOT = PROJECT_ROOT / "report" / "images" / "integration"


def _annotate_bars(axis, bars) -> None:
    for bar in bars:
        value = bar.get_height()
        axis.annotate(
            f"{value:.2f}",
            (bar.get_x() + bar.get_width() / 2, value),
            textcoords="offset points",
            xytext=(0, 4),
            ha="center",
            fontsize=9,
        )


def main() -> None:
    IMAGE_ROOT.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "figure.dpi": 140})
    region_data = pd.read_parquet(GOLD_ROOT / "sales_by_region").sort_values(
        "total_revenue", ascending=False
    )
    category_data = pd.read_parquet(GOLD_ROOT / "sales_by_category").sort_values(
        "total_revenue", ascending=False
    )
    if region_data.empty or category_data.empty:
        raise ValueError("Integrated Gold outputs must not be empty")

    regions = region_data["region"].tolist()
    region_revenue = (region_data["total_revenue"] / 1_000_000_000).tolist()
    figure, axis = plt.subplots(figsize=(8.5, 5.2))
    bars = axis.bar(regions, region_revenue, color=["#2563EB", "#16A34A", "#F59E0B"])
    _annotate_bars(axis, bars)
    axis.set_title("Doanh thu hoàn tất theo vùng sau JOIN")
    axis.set_ylabel("Tỷ VND")
    axis.set_xlabel("Vùng khách hàng")
    axis.grid(axis="y", alpha=0.25)
    figure.text(0.01, 0.01, "Nguồn: Gold sales_by_region – Spark SQL", fontsize=8)
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    region_path = IMAGE_ROOT / "INTEGRATION_BIEUDO_01_doanh_thu_theo_vung.png"
    figure.savefig(region_path, bbox_inches="tight")
    plt.close(figure)

    categories = category_data["category"].tolist()
    revenue = (category_data["total_revenue"] / 1_000_000_000).tolist()
    profit = [float(value) / 1_000_000_000 for value in category_data["total_profit"]]
    positions = list(range(len(categories)))
    width = 0.36
    figure, axis = plt.subplots(figsize=(9.5, 5.5))
    revenue_bars = axis.bar(
        [position - width / 2 for position in positions],
        revenue,
        width,
        label="Doanh thu",
        color="#2563EB",
    )
    profit_bars = axis.bar(
        [position + width / 2 for position in positions],
        profit,
        width,
        label="Lợi nhuận",
        color="#16A34A",
    )
    _annotate_bars(axis, revenue_bars)
    _annotate_bars(axis, profit_bars)
    axis.set_xticks(positions, categories)
    axis.set_title("Doanh thu và lợi nhuận theo danh mục sau JOIN")
    axis.set_ylabel("Tỷ VND")
    axis.set_xlabel("Danh mục sản phẩm")
    axis.legend()
    axis.grid(axis="y", alpha=0.25)
    figure.text(0.01, 0.01, "Nguồn: Gold sales_by_category – Spark SQL", fontsize=8)
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    category_path = (
        IMAGE_ROOT
        / "INTEGRATION_BIEUDO_02_doanh_thu_loi_nhuan_theo_danh_muc.png"
    )
    figure.savefig(category_path, bbox_inches="tight")
    plt.close(figure)

    print(f"CREATED={region_path}")
    print(f"CREATED={category_path}")


if __name__ == "__main__":
    main()
