"""Danh mục sản phẩm mô phỏng (thương hiệu là tên hư cấu).

Danh mục cố định 60 sản phẩm / 6 nhóm hàng; chỉ độ phổ biến được xáo trộn nhẹ theo seed.
Thiết kế có chủ đích:
  * Vài sản phẩm rẻ, rất phổ biến  -> dẫn đầu theo SỐ LƯỢNG nhưng không theo doanh thu.
  * Vài sản phẩm đắt, phổ biến vừa -> dẫn đầu theo DOANH THU dù bán ít.
  * Các cặp sản phẩm hay mua cùng nhau (CO_PURCHASE_PAIRS) để khai phá luật kết hợp.
"""
import csv
import random

# (product_id, product_name, category, brand, list_price_vnd, popularity_boost)
_PRODUCTS = [
    # Điện tử
    ("P001", "Điện thoại Nova X5", "Điện tử", "Novatech", 9_490_000, 1.2),
    ("P002", "Ốp lưng Nova X5", "Điện tử", "Shieldo", 190_000, 1.0),
    ("P003", "Laptop Aero 15", "Điện tử", "Novatech", 14_990_000, 0.9),
    ("P004", "Chuột không dây M3", "Điện tử", "Clicko", 350_000, 1.0),
    ("P005", "Tai nghe Bluetooth Pods", "Điện tử", "Sonica", 590_000, 1.4),
    ("P006", "Sạc nhanh 25W", "Điện tử", "Voltix", 290_000, 1.0),
    ("P007", "Màn hình 27 inch", "Điện tử", "Viewmax", 5_490_000, 0.6),
    ("P008", "Bàn phím cơ K8", "Điện tử", "Clicko", 1_990_000, 0.7),
    ("P009", "Vòng đeo tay thông minh", "Điện tử", "Sonica", 890_000, 0.9),
    ("P010", "Cáp USB-C 1m", "Điện tử", "Voltix", 120_000, 3.0),
    # Thời trang
    ("P011", "Áo thun cotton basic", "Thời trang", "Mộc Mạc", 99_000, 4.5),
    ("P012", "Quần jean slim", "Thời trang", "Mộc Mạc", 450_000, 1.2),
    ("P013", "Giày chạy bộ Swift", "Thời trang", "Runa", 1_290_000, 1.1),
    ("P014", "Tất thể thao (3 đôi)", "Thời trang", "Runa", 79_000, 1.5),
    ("P015", "Áo khoác gió", "Thời trang", "Gió Bấc", 590_000, 0.8),
    ("P016", "Váy liền hoa nhí", "Thời trang", "Hoa Mai", 390_000, 0.9),
    ("P017", "Túi tote vải", "Thời trang", "Hoa Mai", 150_000, 1.3),
    ("P018", "Mũ lưỡi trai", "Thời trang", "Gió Bấc", 120_000, 1.0),
    ("P019", "Thắt lưng da", "Thời trang", "Mộc Mạc", 290_000, 0.6),
    ("P020", "Áo sơ mi công sở", "Thời trang", "Hoa Mai", 350_000, 0.9),
    # Gia dụng
    ("P021", "Nồi chiên không dầu 5L", "Gia dụng", "Bếp Việt", 1_890_000, 1.2),
    ("P022", "Robot hút bụi R9", "Gia dụng", "Sạch Nhà", 6_990_000, 0.7),
    ("P023", "Bình giữ nhiệt 500ml", "Gia dụng", "Bếp Việt", 220_000, 1.6),
    ("P024", "Bộ nồi inox 5 món", "Gia dụng", "Bếp Việt", 890_000, 0.7),
    ("P025", "Chảo chống dính 26cm", "Gia dụng", "Bếp Việt", 320_000, 1.0),
    ("P026", "Máy xay sinh tố", "Gia dụng", "Sạch Nhà", 750_000, 0.8),
    ("P027", "Đèn bàn LED", "Gia dụng", "Sáng Tạo", 250_000, 0.9),
    ("P028", "Khăn tắm cotton", "Gia dụng", "Mộc Mạc", 89_000, 1.8),
    ("P029", "Bộ dao nhà bếp", "Gia dụng", "Bếp Việt", 450_000, 0.6),
    ("P030", "Hộp đựng thực phẩm (set 5)", "Gia dụng", "Sạch Nhà", 159_000, 1.4),
    # Sách
    ("P031", "Nhập môn Python", "Sách", "NXB Tri Thức Trẻ", 159_000, 1.3),
    ("P032", "Xử lý dữ liệu lớn với Spark", "Sách", "NXB Tri Thức Trẻ", 229_000, 0.9),
    ("P033", "Tiểu thuyết Mùa gió", "Sách", "NXB Sông Hồng", 119_000, 1.1),
    ("P034", "Sổ tay nấu ăn gia đình", "Sách", "NXB Sông Hồng", 99_000, 0.9),
    ("P035", "Truyện tranh Phiêu lưu ký - Tập 1", "Sách", "NXB Măng Non", 35_000, 2.0),
    ("P036", "Truyện tranh Phiêu lưu ký - Tập 2", "Sách", "NXB Măng Non", 35_000, 1.2),
    ("P037", "Kỹ năng quản lý thời gian", "Sách", "NXB Tri Thức Trẻ", 129_000, 0.8),
    ("P038", "Từ điển Anh - Việt", "Sách", "NXB Sông Hồng", 189_000, 0.5),
    ("P039", "Lịch sử thế giới tóm tắt", "Sách", "NXB Sông Hồng", 249_000, 0.5),
    ("P040", "Sách tô màu thư giãn", "Sách", "NXB Măng Non", 69_000, 1.0),
    # Làm đẹp
    ("P041", "Sữa rửa mặt dịu nhẹ", "Làm đẹp", "Lá Xanh", 129_000, 3.5),
    ("P042", "Kem chống nắng SPF50", "Làm đẹp", "Lá Xanh", 249_000, 1.8),
    ("P043", "Dầu gội thảo mộc", "Làm đẹp", "Bồ Kết", 159_000, 1.4),
    ("P044", "Dầu xả thảo mộc", "Làm đẹp", "Bồ Kết", 159_000, 0.7),
    ("P045", "Son môi lì", "Làm đẹp", "Hồng Đào", 199_000, 1.2),
    ("P046", "Serum vitamin C", "Làm đẹp", "Lá Xanh", 399_000, 0.9),
    ("P047", "Mặt nạ giấy (hộp 10)", "Làm đẹp", "Hồng Đào", 99_000, 2.2),
    ("P048", "Nước tẩy trang 400ml", "Làm đẹp", "Lá Xanh", 149_000, 1.3),
    ("P049", "Kem dưỡng ẩm", "Làm đẹp", "Hồng Đào", 299_000, 0.9),
    ("P050", "Máy sấy tóc mini", "Làm đẹp", "Voltix", 459_000, 0.6),
    # Thể thao
    ("P051", "Thảm tập yoga", "Thể thao", "Năng Động", 250_000, 1.2),
    ("P052", "Tạ tay 5kg (cặp)", "Thể thao", "Năng Động", 350_000, 0.8),
    ("P053", "Xe đạp tập tại nhà", "Thể thao", "Năng Động", 4_990_000, 0.5),
    ("P054", "Bình nước thể thao", "Thể thao", "Runa", 89_000, 1.5),
    ("P055", "Dây kháng lực", "Thể thao", "Năng Động", 120_000, 1.0),
    ("P056", "Vợt cầu lông Pro", "Thể thao", "Cánh Én", 690_000, 0.9),
    ("P057", "Ống cầu lông (12 quả)", "Thể thao", "Cánh Én", 210_000, 0.8),
    ("P058", "Bóng đá số 5", "Thể thao", "Runa", 290_000, 0.7),
    ("P059", "Găng tay tập gym", "Thể thao", "Năng Động", 150_000, 0.8),
    ("P060", "Băng đô thể thao", "Thể thao", "Runa", 59_000, 0.9),
]

# Khi khách thêm sản phẩm bên trái vào giỏ, có xác suất cao thêm luôn sản phẩm bên phải.
CO_PURCHASE_PAIRS = [
    ("P001", "P002"),  # điện thoại -> ốp lưng
    ("P003", "P004"),  # laptop -> chuột
    ("P013", "P014"),  # giày chạy -> tất
    ("P043", "P044"),  # dầu gội -> dầu xả
    ("P056", "P057"),  # vợt -> ống cầu lông
    ("P035", "P036"),  # truyện tập 1 -> tập 2
    ("P031", "P032"),  # sách Python -> sách Spark
]

CATEGORIES = sorted({p[2] for p in _PRODUCTS})

CSV_FIELDS = ["product_id", "product_name", "category", "brand", "list_price", "popularity"]


def build_catalog(seed):
    """Trả về list dict sản phẩm; độ phổ biến = boost * nhiễu(seed)."""
    rng = random.Random(f"catalog-{seed}")
    catalog = []
    for pid, name, cat, brand, price, boost in _PRODUCTS:
        catalog.append({
            "product_id": pid,
            "product_name": name,
            "category": cat,
            "brand": brand,
            "list_price": price,
            "popularity": round(boost * rng.uniform(0.8, 1.25), 4),
        })
    return catalog


def write_catalog_csv(catalog, path):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        for p in catalog:
            w.writerow({k: p[k] for k in CSV_FIELDS})
