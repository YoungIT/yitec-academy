import { useEffect, useRef, useState } from "react";
import { num } from "./lib.js";

// Đặt ngay sau một con số: khi giá trị đổi giữa hai lần thăm dò, hiện "▲ +12" (xanh) hoặc "▼ −3" (đỏ)
// nổi lên rồi mờ dần trong ~2 giây. Bỏ qua lần hiển thị đầu và giá trị không phải số ("—", "chưa đọc").
// `min`: bỏ qua thay đổi nhỏ hơn mức này (vd. 0.1 cho tốc độ). Badge định vị tuyệt đối nên không xô lệch bố cục.
export default function Delta({ value, format = num, min = 0 }) {
  const prev = useRef(undefined);
  const [d, setD] = useState(null);   // {delta, id}
  useEffect(() => {
    const isNum = typeof value === "number" && Number.isFinite(value);
    const p = prev.current;
    if (isNum && p !== undefined && value !== p && Math.abs(value - p) >= min) setD({ delta: value - p, id: Date.now() });
    prev.current = isNum ? value : undefined;
  }, [value, min]);
  useEffect(() => {
    if (!d) return;
    const t = setTimeout(() => setD(null), 2000);
    return () => clearTimeout(t);
  }, [d]);
  if (!d) return null;
  const up = d.delta > 0;
  return (
    <span className="delta-anchor">
      <span key={d.id} className={`delta ${up ? "up" : "down"}`}>{up ? "▲ +" : "▼ −"}{format(Math.abs(d.delta))}</span>
    </span>
  );
}
