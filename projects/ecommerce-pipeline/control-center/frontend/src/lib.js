// Gọi API + định dạng số kiểu Việt Nam

export async function api(path, body) {
  const r = await fetch(path, body === undefined ? {} : {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.detail ? (typeof data.detail === "string" ? data.detail : JSON.stringify(data.detail)) : `HTTP ${r.status}`);
  return data;
}

const nf = new Intl.NumberFormat("vi-VN");
const nf1 = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });

export const num = (v) => (v === null || v === undefined ? "—" : nf.format(v));
export const rate = (v) => (v === null || v === undefined ? "—" : `${nf1.format(v)}/s`);
export const vnd = (v) => (v === null || v === undefined ? "—" : `${nf.format(Math.round(v))} đ`);

// Gọn cho ô nhỏ trên bản đồ: 4,4 tỷ đ / 12,3 triệu đ
export function vndShort(v) {
  if (v === null || v === undefined) return "—";
  if (Math.abs(v) >= 1e9) return `${nf1.format(v / 1e9)} tỷ đ`;
  if (Math.abs(v) >= 1e6) return `${nf1.format(v / 1e6)} triệu đ`;
  return vnd(v);
}

export function bytes(b) {
  if (b === null || b === undefined) return "—";
  const u = ["B", "KB", "MB", "GB"];
  let i = 0;
  while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
  return `${nf1.format(b)} ${u[i]}`;
}

// Trạng thái bộ sinh (job gửi từ trang) và tổng bản ghi thật trong topic (mọi nguồn, mọi lần chạy)
export const genStatus = (g) => (g?.job?.running
  ? { on: true, text: `Đang gửi ${g.job.rate ? `${nf1.format(g.job.rate)}/s` : "nhanh nhất"}` }
  : { on: false, text: "Đang dừng" });
export const kafkaTotal = (k) => (k?.ok && k.exists ? k.partitions.reduce((a, p) => a + p.end, 0) : null);

export const time = (iso) => (iso ? new Date(iso).toLocaleTimeString("vi-VN") : "—");

// Lý do không hợp lệ (README, mục F3)
export const REASONS = {
  malformed_json: "JSON sai định dạng",
  missing_required_field: "Thiếu trường bắt buộc",
  invalid_event_type: "Loại sự kiện lạ",
  invalid_timestamp: "Thời gian sai",
  wrong_run: "Sai lần chạy",
  missing_product_id: "Thiếu mã sản phẩm",
  unknown_product: "Sản phẩm không có trong danh mục",
  missing_order_id: "Thiếu mã đơn",
  invalid_quantity: "Số lượng sai",
  invalid_price: "Đơn giá sai",
  invalid_discount: "Giảm giá sai",
  invalid_order_status: "Trạng thái đơn sai",
  invalid_payment_status: "Trạng thái thanh toán sai",
  missing_payment_method: "Thiếu phương thức thanh toán",
};
