"""Build the final Word report from verified project results and evidence images."""

from __future__ import annotations

from pathlib import Path

from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor


ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "report"
OUTPUT = REPORT / "BAO_CAO_SPARK_SQL_ETL_NHOM.docx"

NAVY = "17365D"
PALE_BLUE = "EAF2F8"
LIGHT_GRAY = "D9D9D9"
WHITE = "FFFFFF"
BLACK = RGBColor(0, 0, 0)


def set_cell_shading(cell, fill: str) -> None:
    properties = cell._tc.get_or_add_tcPr()
    shading = properties.find(qn("w:shd"))
    if shading is None:
        shading = OxmlElement("w:shd")
        properties.append(shading)
    shading.set(qn("w:fill"), fill)


def set_cell_borders(cell, color: str = LIGHT_GRAY, size: str = "6") -> None:
    properties = cell._tc.get_or_add_tcPr()
    borders = properties.find(qn("w:tcBorders"))
    if borders is None:
        borders = OxmlElement("w:tcBorders")
        properties.append(borders)
    for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
        element = borders.find(qn(f"w:{edge}"))
        if element is None:
            element = OxmlElement(f"w:{edge}")
            borders.append(element)
        element.set(qn("w:val"), "single")
        element.set(qn("w:sz"), size)
        element.set(qn("w:color"), color)


def set_cell_margins(cell, top=100, start=110, bottom=100, end=110) -> None:
    properties = cell._tc.get_or_add_tcPr()
    margins = properties.first_child_found_in("w:tcMar")
    if margins is None:
        margins = OxmlElement("w:tcMar")
        properties.append(margins)
    for name, value in (("top", top), ("start", start), ("bottom", bottom), ("end", end)):
        node = margins.find(qn(f"w:{name}"))
        if node is None:
            node = OxmlElement(f"w:{name}")
            margins.append(node)
        node.set(qn("w:w"), str(value))
        node.set(qn("w:type"), "dxa")


def set_repeat_table_header(row) -> None:
    properties = row._tr.get_or_add_trPr()
    header = OxmlElement("w:tblHeader")
    header.set(qn("w:val"), "true")
    properties.append(header)


def set_font(run, size: float = 12, bold: bool = False, color=BLACK) -> None:
    run.font.name = "Times New Roman"
    run._element.get_or_add_rPr().rFonts.set(qn("w:ascii"), "Times New Roman")
    run._element.get_or_add_rPr().rFonts.set(qn("w:hAnsi"), "Times New Roman")
    run._element.get_or_add_rPr().rFonts.set(qn("w:eastAsia"), "Times New Roman")
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = color


def add_page_number(paragraph) -> None:
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = paragraph.add_run()
    begin = OxmlElement("w:fldChar")
    begin.set(qn("w:fldCharType"), "begin")
    instruction = OxmlElement("w:instrText")
    instruction.set(qn("xml:space"), "preserve")
    instruction.text = " PAGE "
    separate = OxmlElement("w:fldChar")
    separate.set(qn("w:fldCharType"), "separate")
    end = OxmlElement("w:fldChar")
    end.set(qn("w:fldCharType"), "end")
    run._r.extend([begin, instruction, separate, end])
    set_font(run, 10)


def configure_styles(document: Document) -> None:
    styles = document.styles
    normal = styles["Normal"]
    normal.font.name = "Times New Roman"
    normal._element.rPr.rFonts.set(qn("w:ascii"), "Times New Roman")
    normal._element.rPr.rFonts.set(qn("w:hAnsi"), "Times New Roman")
    normal._element.rPr.rFonts.set(qn("w:eastAsia"), "Times New Roman")
    normal.font.size = Pt(12)
    normal.paragraph_format.space_after = Pt(6)
    normal.paragraph_format.line_spacing = 1.15

    title = styles["Title"]
    title.font.name = "Times New Roman"
    title._element.rPr.rFonts.set(qn("w:ascii"), "Times New Roman")
    title._element.rPr.rFonts.set(qn("w:hAnsi"), "Times New Roman")
    title.font.size = Pt(22)
    title.font.bold = True
    title.font.color.rgb = BLACK

    for name, size in (("Heading 1", 16), ("Heading 2", 14), ("Heading 3", 12)):
        style = styles[name]
        style.font.name = "Times New Roman"
        style._element.rPr.rFonts.set(qn("w:ascii"), "Times New Roman")
        style._element.rPr.rFonts.set(qn("w:hAnsi"), "Times New Roman")
        style.font.size = Pt(size)
        style.font.bold = True
        style.font.color.rgb = BLACK
        style.paragraph_format.space_before = Pt(10)
        style.paragraph_format.space_after = Pt(6)
        style.paragraph_format.keep_with_next = True


def add_cover(document: Document) -> None:
    for text, size, bold, spacing in (
        ("TRƯỜNG  ........................................................................", 13, True, 2),
        ("KHOA  ...........................................................................", 13, True, 20),
        ("BÁO CÁO BÀI TẬP NHÓM", 18, True, 8),
        ("XÂY DỰNG QUY TRÌNH TRÍCH XUẤT BIẾN ĐỔI NẠP", 18, True, 2),
        ("VÀ PHÂN TÍCH DỮ LIỆU BẰNG SPARK SQL", 18, True, 24),
        ("Học phần  ......................................................................", 13, False, 4),
        ("Giảng viên  ....................................................................", 13, False, 18),
    ):
        paragraph = document.add_paragraph()
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        paragraph.paragraph_format.space_after = Pt(spacing)
        run = paragraph.add_run(text)
        set_font(run, size, bold)

    table = document.add_table(rows=4, cols=3)
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    set_repeat_table_header(table.rows[0])
    widths = (Inches(0.6), Inches(3.1), Inches(2.0))
    values = [
        ("STT", "Thành viên", "MSSV"),
        ("1", "Thành Danh", "........................"),
        ("2", "Hồng Vỹ", "........................"),
        ("3", "Quốc An", "........................"),
    ]
    for row_index, row in enumerate(table.rows):
        for column_index, cell in enumerate(row.cells):
            cell.width = widths[column_index]
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
            set_cell_borders(cell)
            set_cell_margins(cell)
            if row_index == 0:
                set_cell_shading(cell, NAVY)
            paragraph = cell.paragraphs[0]
            paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
            run = paragraph.add_run(values[row_index][column_index])
            set_font(run, 11, row_index == 0, RGBColor(255, 255, 255) if row_index == 0 else BLACK)

    paragraph = document.add_paragraph()
    paragraph.paragraph_format.space_before = Pt(26)
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = paragraph.add_run("Lớp  ..............................................................................")
    set_font(run, 13)
    paragraph = document.add_paragraph()
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = paragraph.add_run("TP Hồ Chí Minh năm 2026")
    set_font(run, 13, True)
    document.add_page_break()


def add_heading(document: Document, text: str, level: int = 1) -> None:
    document.add_heading(text, level=level)


def add_body(document: Document, text: str, bold_lead: str | None = None) -> None:
    paragraph = document.add_paragraph()
    paragraph.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
    if bold_lead and text.startswith(bold_lead):
        lead = paragraph.add_run(bold_lead)
        set_font(lead, 12, True)
        rest = paragraph.add_run(text[len(bold_lead) :])
        set_font(rest, 12)
    else:
        run = paragraph.add_run(text)
        set_font(run, 12)


def add_bullets(document: Document, items: list[str]) -> None:
    for item in items:
        paragraph = document.add_paragraph(style="List Bullet")
        run = paragraph.add_run(item)
        set_font(run, 12)


def add_contents_list(document: Document, items: list[str]) -> None:
    """Add stable one-item-per-line contents entries without Word list reflow."""
    for item in items:
        paragraph = document.add_paragraph()
        paragraph.paragraph_format.left_indent = Inches(0.25)
        paragraph.paragraph_format.space_after = Pt(2)
        run = paragraph.add_run(item)
        set_font(run, 12)


def add_table(document: Document, headers: list[str], rows: list[list[str]], widths=None) -> None:
    table = document.add_table(rows=1, cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    header_row = table.rows[0]
    set_repeat_table_header(header_row)
    for index, (cell, text) in enumerate(zip(header_row.cells, headers)):
        if widths:
            cell.width = widths[index]
        cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
        set_cell_shading(cell, NAVY)
        set_cell_borders(cell)
        set_cell_margins(cell)
        paragraph = cell.paragraphs[0]
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        run = paragraph.add_run(text)
        set_font(run, 10.5, True, RGBColor(255, 255, 255))
    for row_index, values in enumerate(rows):
        cells = table.add_row().cells
        for column_index, (cell, text) in enumerate(zip(cells, values)):
            if widths:
                cell.width = widths[column_index]
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
            set_cell_borders(cell)
            set_cell_margins(cell)
            if row_index % 2 == 1:
                set_cell_shading(cell, PALE_BLUE)
            paragraph = cell.paragraphs[0]
            paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER if column_index == 0 else WD_ALIGN_PARAGRAPH.LEFT
            run = paragraph.add_run(str(text))
            set_font(run, 10.5)
    document.add_paragraph().paragraph_format.space_after = Pt(2)


def add_figure(document: Document, path: Path, caption: str, number: int) -> int:
    if not path.is_file():
        return number
    paragraph = document.add_paragraph()
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    paragraph.paragraph_format.keep_with_next = True
    run = paragraph.add_run()
    picture = run.add_picture(str(path), width=Inches(6.45))
    picture._inline.docPr.set("descr", caption)
    caption_paragraph = document.add_paragraph()
    caption_paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    caption_paragraph.paragraph_format.space_after = Pt(8)
    caption_run = caption_paragraph.add_run(f"Hình {number}  {caption}")
    set_font(caption_run, 10, False)
    caption_run.font.italic = True
    return number + 1


def add_evidence_section(document: Document, title: str, figures, start_number: int) -> int:
    document.add_page_break()
    add_heading(document, title, 1)
    number = start_number
    for index, (path, caption) in enumerate(figures):
        if index:
            document.add_page_break()
        number = add_figure(document, path, caption, number)
    return number


def build_report() -> Path:
    document = Document()
    configure_styles(document)
    section = document.sections[0]
    section.page_width = Inches(8.5)
    section.page_height = Inches(11)
    section.top_margin = Inches(0.75)
    section.bottom_margin = Inches(0.7)
    section.left_margin = Inches(0.85)
    section.right_margin = Inches(0.75)
    add_page_number(section.footer.paragraphs[0])

    add_cover(document)

    add_heading(document, "Danh sách thành viên và phân công", 1)
    add_table(
        document,
        ["STT", "Thành viên", "Nguồn dữ liệu", "Nhiệm vụ chính"],
        [
            ["1", "Thành Danh", "Đơn hàng CSV", "Tạo 10.000 đơn hàng, Bronze, Silver, Spark SQL, kiểm thử và tích hợp JOIN"],
            ["2", "Hồng Vỹ", "Khách hàng JSON", "Tạo khách hàng, làm sạch, phân tích vùng và phân khúc, lưu Silver và Gold"],
            ["3", "Quốc An", "Sản phẩm PostgreSQL", "Nạp JDBC, làm sạch sản phẩm, phân tích danh mục và tồn kho, kiểm thử"],
        ],
        [Inches(0.45), Inches(1.2), Inches(1.35), Inches(3.5)],
    )

    add_heading(document, "Mục lục nội dung", 1)
    add_contents_list(
        document,
        [
            "1  Tổng quan đề tài và kiến trúc dữ liệu",
            "2  Nạp dữ liệu từ nhiều nguồn",
            "3  Làm sạch và biến đổi dữ liệu",
            "4  Phân tích bằng Spark SQL",
            "5  Tích hợp JOIN ba nguồn",
            "6  Lưu trữ dữ liệu",
            "7  Kiểm tra chất lượng dữ liệu",
            "8  Kết luận",
            "9  Hình ảnh minh chứng",
        ],
    )

    add_heading(document, "1  Tổng quan đề tài và kiến trúc dữ liệu", 1)
    add_body(
        document,
        "Nhóm xây dựng quy trình ETL bán hàng bằng PySpark và Spark SQL. Dữ liệu được nạp từ CSV, JSON và PostgreSQL qua JDBC; sau đó được lưu theo kiến trúc Bronze, Silver và Gold dưới định dạng Parquet. Kết quả cuối cùng cho phép phân tích độc lập từng nguồn và phân tích tích hợp sau JOIN.",
    )
    add_table(
        document,
        ["Tầng", "Vai trò", "Đầu ra chính"],
        [
            ["Bronze", "Lưu dữ liệu gần với nguồn gốc", "orders, customers, products"],
            ["Silver", "Làm sạch, chuẩn hóa và bổ sung metadata", "Ba bảng sạch và integrated_orders"],
            ["Gold", "Lưu kết quả phân tích", "Theo tháng, trạng thái, vùng và danh mục"],
        ],
        [Inches(1.0), Inches(2.8), Inches(2.6)],
    )

    add_heading(document, "2  Nạp dữ liệu từ nhiều nguồn", 1)
    add_body(document, "Ba nguồn có định dạng và cách kết nối khác nhau, qua đó đáp ứng yêu cầu nạp dữ liệu đa nguồn của đề tài.")
    add_table(
        document,
        ["Thành viên", "Nguồn", "Công nghệ", "Số dòng raw"],
        [
            ["Thành Danh", "data/raw/orders.csv", "Spark CSV reader", "10.000"],
            ["Hồng Vỹ", "data/raw/customers.json", "Spark JSON reader", "2.050"],
            ["Quốc An", "public.products", "PostgreSQL JDBC", "120"],
        ],
        [Inches(1.2), Inches(2.1), Inches(2.0), Inches(1.1)],
    )

    add_heading(document, "3  Làm sạch và biến đổi dữ liệu", 1)
    add_body(document, "Đơn hàng được loại bản ghi trùng, ngày thiếu, số lượng không hợp lệ, giá âm và trạng thái không thống nhất. Khách hàng được chuẩn hóa tên, email, thành phố, vùng và ngày đăng ký. Sản phẩm được chuẩn hóa tên, danh mục, giá vốn, tồn kho và trạng thái tồn kho.")
    add_table(
        document,
        ["Bảng", "Raw", "Silver", "Kết quả chất lượng"],
        [
            ["Đơn hàng", "10.000", "9.915", "Không còn khóa trùng, null bắt buộc, số lượng sai hoặc giá âm"],
            ["Khách hàng", "2.050", "2.000", "Không còn khóa trùng, tên rỗng, email sai hoặc vùng ngoài danh sách"],
            ["Sản phẩm", "120", "100", "Không còn khóa trùng, tên thiếu, giá vốn âm hoặc tồn kho âm"],
        ],
        [Inches(1.1), Inches(0.8), Inches(0.8), Inches(3.7)],
    )
    add_bullets(
        document,
        [
            "Metadata gồm processed_by, member_id, machine_name và processed_at.",
            "Silver đơn hàng và Silver tích hợp được phân vùng theo year_month.",
            "Silver khách hàng được phân vùng theo region; Silver sản phẩm được phân vùng theo category.",
        ],
    )

    add_heading(document, "4  Phân tích bằng Spark SQL", 1)
    add_body(document, "Mỗi DataFrame Silver được đăng ký thành temporary view và truy vấn bằng Spark SQL. Kết quả quan trọng gồm số đơn theo trạng thái, doanh thu theo tháng, KPI đơn hàng, khách hàng theo vùng, khách hàng theo phân khúc, sản phẩm theo danh mục và trạng thái tồn kho.")
    add_table(
        document,
        ["Chỉ số", "Kết quả"],
        [
            ["Đơn hàng sạch", "9.915"],
            ["Đơn hoàn tất", "8.869"],
            ["Doanh thu hoàn tất", "26.769.103.000 VND"],
            ["Tháng doanh thu cao nhất", "2026-09 với 1.057.448.000 VND"],
            ["Khách hàng theo vùng", "CENTRAL 718, SOUTH 662, NORTH 620"],
            ["Sản phẩm theo danh mục", "Mỗi danh mục 25 sản phẩm"],
        ],
        [Inches(2.6), Inches(3.8)],
    )

    add_heading(document, "5  Tích hợp JOIN ba nguồn", 1)
    add_body(document, "Đơn hàng là bảng trung tâm. Pipeline sử dụng LEFT JOIN với khách hàng theo customer_id và với sản phẩm theo product_id. Cách JOIN này giữ lại toàn bộ đơn hàng và cho phép phát hiện khóa tham chiếu bị thiếu.")
    add_table(
        document,
        ["Chỉ số kiểm tra", "Kết quả"],
        [
            ["Đơn hàng trước JOIN", "9.915"],
            ["Dòng sau JOIN", "9.915"],
            ["Đơn hàng trùng sau JOIN", "0"],
            ["Khách hàng không khớp", "0"],
            ["Sản phẩm không khớp", "0"],
            ["Doanh thu trước và sau JOIN", "26.769.103.000 VND"],
        ],
        [Inches(3.5), Inches(2.9)],
    )
    add_body(document, "Giá vốn và lợi nhuận được tính theo công thức product_cost = quantity × cost_price và profit = revenue − product_cost.")
    add_table(
        document,
        ["Vùng", "Đơn hoàn tất", "Doanh thu VND"],
        [
            ["CENTRAL", "3.185", "9.340.684.000"],
            ["SOUTH", "2.899", "8.721.698.000"],
            ["NORTH", "2.785", "8.706.721.000"],
        ],
        [Inches(1.8), Inches(1.8), Inches(2.8)],
    )
    figure_number = 1
    figure_number = add_figure(
        document,
        REPORT / "images" / "integration" / "INTEGRATION_BIEUDO_01_doanh_thu_theo_vung.png",
        "Doanh thu hoàn tất theo vùng sau JOIN",
        figure_number,
    )
    figure_number = add_figure(
        document,
        REPORT / "images" / "integration" / "INTEGRATION_BIEUDO_02_doanh_thu_loi_nhuan_theo_danh_muc.png",
        "Doanh thu và lợi nhuận theo danh mục sau JOIN",
        figure_number,
    )

    add_heading(document, "6  Lưu trữ dữ liệu", 1)
    add_body(document, "Dữ liệu được ghi bằng chế độ overwrite và đọc lại để đối chiếu số dòng. Parquet giúp lưu schema, hỗ trợ đọc cột và phù hợp với xử lý phân tán trong Spark.")
    add_table(
        document,
        ["Tầng", "Đường dẫn tiêu biểu"],
        [
            ["Bronze", "output/bronze/orders, customers, products"],
            ["Silver", "output/silver/orders, customers, products, integrated_orders"],
            ["Gold", "output/gold/monthly_sales, customer_analysis, product_analysis, sales_by_region, sales_by_category"],
        ],
        [Inches(1.2), Inches(5.2)],
    )

    add_heading(document, "7  Kiểm tra chất lượng dữ liệu", 1)
    add_body(document, "Bộ kiểm thử pytest xác nhận hợp đồng raw, quy tắc làm sạch, metadata, khóa JOIN, công thức tài chính, đối soát doanh thu và khả năng ghi đọc Parquet. Bản cuối trên nhánh main đạt 31 kiểm thử thành công.")
    add_table(
        document,
        ["Nhóm kiểm thử", "Số kiểm thử", "Kết quả"],
        [
            ["Khách hàng", "5", "Đạt"],
            ["Đơn hàng", "11", "Đạt"],
            ["Sản phẩm", "6", "Đạt"],
            ["Tích hợp JOIN", "9", "Đạt và coverage 100%"],
            ["Toàn dự án", "31", "Đạt"],
        ],
        [Inches(2.6), Inches(1.4), Inches(2.4)],
    )

    add_heading(document, "8  Kết luận", 1)
    add_body(document, "Nhóm đã hoàn thành quy trình ETL và phân tích dữ liệu bằng Spark SQL với ba nguồn khác nhau. Dữ liệu được làm sạch, lưu theo ba tầng, phân tích độc lập và tích hợp mà không mất khóa hoặc thay đổi doanh thu. Mã nguồn, SQL và kiểm thử được quản lý bằng các nhánh Git riêng của từng thành viên trước khi hợp nhất vào main.")

    td = REPORT / "images" / "thanh_danh"
    qa = REPORT / "images" / "quoc_an"
    join = REPORT
    figure_number = add_evidence_section(
        document,
        "9  Hình ảnh minh chứng Thành Danh",
        [
            (td / "TD_01_cai_dat_spark.png", "Cài đặt Spark trên máy Thành Danh"),
            (td / "TD_02_danh_tinh_git_branch_may.png", "Danh tính Git branch và máy Thành Danh"),
            (td / "TD_03_tao_du_lieu_orders_10000_dong.png", "Tạo dữ liệu đơn hàng 10.000 dòng"),
            (td / "TD_05_schema_va_loi_orders.png", "Schema và thống kê lỗi đơn hàng raw"),
            (td / "TD_07_silver_quality_summary.png", "Kết quả chất lượng Silver đơn hàng"),
            (td / "TD_09_spark_sql_monthly_sales.png", "Phân tích doanh thu theo tháng bằng Spark SQL"),
            (td / "TD_12_pytest_orders_11_passed.png", "Kiểm thử đơn hàng thành công"),
            (td / "TD_13_git_log_orders.png", "Lịch sử Git phần Thành Danh"),
        ],
        figure_number,
    )
    figure_number = add_evidence_section(
        document,
        "10  Hình ảnh minh chứng Quốc An",
        [
            (qa / "QA_01_cai_dat_spark.png", "Cài đặt Spark trên máy Quốc An"),
            (qa / "QA_02_danh_tinh_git_branch_may.png", "Danh tính Git branch và máy Quốc An"),
            (qa / "QA_03_postgresql_products.png", "Dữ liệu sản phẩm trong PostgreSQL"),
            (qa / "QA_04_schema_va_loi_products.png", "Schema và thống kê lỗi sản phẩm"),
            (qa / "QA_06_products_clean.png", "Dữ liệu sản phẩm sau làm sạch"),
            (qa / "QA_07_sql_category.png", "Phân tích sản phẩm theo danh mục"),
            (qa / "QA_09_pytest.png", "Kiểm thử sản phẩm thành công"),
            (qa / "QA_10_git_log.png", "Lịch sử Git phần Quốc An"),
        ],
        figure_number,
    )
    add_evidence_section(
        document,
        "11  Hình ảnh minh chứng JOIN",
        [
            (join / "JOIN_01_quality_summary.png", "Tóm tắt chất lượng JOIN ba nguồn"),
            (join / "JOIN_02_integrated_sample.png", "Mẫu dữ liệu sau JOIN"),
            (join / "JOIN_03_sales_by_region.png", "Doanh thu theo vùng sau JOIN"),
            (join / "JOIN_04_sales_profit_by_category.png", "Doanh thu và lợi nhuận theo danh mục"),
            (join / "JOIN_05_storage_outputs.png", "Đầu ra Silver và Gold của pipeline tích hợp"),
            (join / "JOIN_06_pytest_9_passed.png", "Chín kiểm thử tích hợp và coverage 100 phần trăm"),
            (join / "JOIN_07_git_log.png", "Lịch sử Git nhánh tích hợp"),
            (join / "JOIN_08_all_tests_31_passed.png", "Toàn bộ 31 kiểm thử thành công"),
        ],
        figure_number,
    )

    document.core_properties.title = "Báo cáo quy trình ETL và phân tích dữ liệu bằng Spark SQL"
    document.core_properties.subject = "Bài tập nhóm Spark SQL"
    document.core_properties.author = "Thành Danh, Hồng Vỹ, Quốc An"
    document.core_properties.keywords = "Spark SQL, ETL, PySpark, Parquet, PostgreSQL"
    document.save(OUTPUT)
    return OUTPUT


if __name__ == "__main__":
    print(build_report())
