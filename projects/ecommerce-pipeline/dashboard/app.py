"""Dashboard phân tích bán hàng thương mại điện tử (V1–V8).

Đọc tầng phục vụ PostgreSQL mà Spark Structured Streaming cập nhật sau mỗi micro-batch.
Chạy: streamlit run app.py   (trong docker compose: http://localhost:26501)
"""
import datetime as dt
import json
import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

import queries as dq

st.set_page_config(page_title="Phân tích bán hàng TMĐT", layout="wide")

REFRESH = int(os.getenv("REFRESH_SECONDS", "10"))
DATA_DIR = os.getenv("DATA_DIR", "/data")
UTC = dt.timezone.utc

# Bảng màu phân loại (thứ tự cố định, đã kiểm định CVD — xem README). Màu đi theo NHÓM HÀNG, không theo thứ hạng.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
PRIMARY = SERIES[0]
STATUS = {"success": "#0aac23", "failed": "#dc3c3d"}
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
ORDER_STATUS_VI = {"placed": "Hợp lệ (placed)", "cancelled": "Đã hủy (cancelled)"}
PAY_STATUS_VI = {"success": "Thành công", "failed": "Thất bại"}
PAY_METHOD_VI = {"cod": "COD", "card": "Thẻ", "e_wallet": "Ví điện tử", "bank_transfer": "Chuyển khoản"}


# ------------------------------------------------------------------ định dạng số kiểu Việt Nam
def fmt_int(v):
    return "–" if v is None or pd.isna(v) else f"{int(round(float(v))):,}".replace(",", ".")


def fmt_money(v):
    return "–" if v is None or pd.isna(v) else fmt_int(v) + " ₫"


def fmt_money_short(v):
    if v is None or pd.isna(v):
        return "–"
    v = float(v)
    for div, unit in ((1e9, " tỷ ₫"), (1e6, " tr ₫"), (1e3, " nghìn ₫")):
        if abs(v) >= div:
            return f"{v / div:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".") + unit
    return fmt_money(v)


def fmt_pct(v, d=1):
    return "–" if v is None or pd.isna(v) else f"{float(v) * 100:.{d}f}%".replace(".", ",")


def fmt_ts(ts):
    if ts is None or pd.isna(ts):
        return "–"
    return pd.Timestamp(ts).tz_convert("UTC").strftime("%d/%m %H:%M:%S UTC")


def style(fig, height=380, legend=True):
    fig.update_layout(
        height=height, margin=dict(l=8, r=8, t=36, b=8), separators=",.",
        paper_bgcolor="#ffffff", plot_bgcolor="#ffffff", font=dict(color=INK, size=13),
        hoverlabel=dict(bgcolor="#ffffff", font_color=INK), showlegend=legend,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, font=dict(color=INK2)),
    )
    fig.update_xaxes(gridcolor=GRID, linecolor=AXIS, tickfont=dict(color=INK2), title_font=dict(color=INK2))
    fig.update_yaxes(gridcolor=GRID, linecolor=AXIS, tickfont=dict(color=INK2), title_font=dict(color=INK2))
    return fig


def empty(msg="Chưa có dữ liệu trong phạm vi lọc hiện tại."):
    st.info(msg)


# ------------------------------------------------------------------ kết nối
@st.cache_resource
def _conn():
    return dq.connect()


def conn():
    c = _conn()
    try:
        with c.cursor() as cur:
            cur.execute("SELECT 1")
    except Exception:
        _conn.clear()
        c = _conn()
    return c


# ------------------------------------------------------------------ bộ lọc (thanh bên)
FILTER_KEYS = ["f_period", "f_range", "f_cats", "f_prods", "f_ostat", "f_pstat", "cat_chart"]


def reset_filters():
    for k in FILTER_KEYS:
        st.session_state.pop(k, None)


def sidebar():
    try:
        runs = dq.runs(conn())
    except Exception as e:
        st.error(f"Không kết nối được PostgreSQL: {e}")
        st.stop()
    if runs.empty:
        st.title("Phân tích bán hàng thương mại điện tử")
        empty("Chưa có lần chạy nào. Chạy `make demo` (hoặc `make prepare stream send`) để bắt đầu.")
        st.stop()

    # Lựa chọn từ biểu đồ nhóm hàng (V4) được áp dụng TRƯỚC khi vẽ widget
    if "pending_cats" in st.session_state:
        st.session_state["f_cats"] = st.session_state.pop("pending_cats")

    sb = st.sidebar
    sb.header("Bộ lọc")
    run_id = sb.selectbox("Lần chạy", runs["run_id"].tolist(), key="f_run",
                          help="Mỗi lần chạy có topic Kafka, checkpoint và dữ liệu riêng.")
    measure = sb.radio("Thước đo doanh thu", list(dq.MEASURES), key="f_measure",
                       format_func=lambda m: dq.MEASURES[m][1],
                       help="Gộp = SL × đơn giá · Sau giảm giá = gộp − giảm giá · "
                            "Đã thanh toán = sau giảm giá của đơn có thanh toán thành công.")

    c = conn()
    t_min, t_max = dq.time_bounds(c, run_id)
    period = sb.radio("Khoảng thời gian", ["all", "custom"], key="f_period", horizontal=True,
                      format_func=lambda p: "Toàn kỳ" if p == "all" else "Tùy chọn")
    t_from = t_to = None
    if period == "custom" and t_min is not None:
        lo = t_min.floor("5min").to_pydatetime().replace(tzinfo=None)
        hi = (t_max.ceil("5min") + pd.Timedelta(minutes=5 if t_max == t_max.ceil("5min") else 0)) \
            .to_pydatetime().replace(tzinfo=None)
        cur = st.session_state.get("f_range")
        if not cur or cur[0] < lo or cur[1] > hi or cur[0] >= cur[1]:
            st.session_state["f_range"] = (lo, hi)
        a, b = sb.slider("Thời gian mô phỏng (UTC)", min_value=lo, max_value=hi, key="f_range",
                         step=dt.timedelta(minutes=5), format="DD/MM HH:mm")
        t_from, t_to = a.replace(tzinfo=UTC), b.replace(tzinfo=UTC)

    prods = dq.products(c, run_id)
    cats = sorted(prods["category"].unique().tolist())
    sel_cats = sb.multiselect("Nhóm hàng", cats, key="f_cats", placeholder="Tất cả nhóm hàng")
    pool = prods[prods["category"].isin(sel_cats)] if sel_cats else prods
    names = dict(zip(prods["product_id"], prods["product_name"]))
    st.session_state["f_prods"] = [p for p in st.session_state.get("f_prods", []) if p in set(pool["product_id"])]
    sel_prods = sb.multiselect("Sản phẩm", pool["product_id"].tolist(), key="f_prods",
                               format_func=lambda p: f"{p} · {names.get(p, p)}", placeholder="Tất cả sản phẩm")
    ostat = sb.multiselect("Trạng thái đơn", ["placed", "cancelled"], default=["placed"], key="f_ostat",
                           format_func=ORDER_STATUS_VI.get,
                           help="Mặc định chỉ tính đơn hợp lệ. Chọn 'Đã hủy' để phân tích riêng đơn hủy.")
    pstat = sb.multiselect("Trạng thái thanh toán (V6)", ["success", "failed"], key="f_pstat",
                           format_func=PAY_STATUS_VI.get, placeholder="Tất cả")
    sb.button("↺ Về toàn bộ dữ liệu", on_click=reset_filters, use_container_width=True)
    sb.divider()
    auto = sb.toggle(f"Tự động làm mới ({REFRESH} giây)", value=True, key="f_auto")

    f = dq.Filters(run_id=run_id, t_from=t_from, t_to=t_to, categories=sel_cats, products=sel_prods,
                   order_statuses=ostat or ["placed"], payment_statuses=pstat, measure=measure)
    color_map = {cat: SERIES[i % len(SERIES)] for i, cat in enumerate(cats)}
    return f, auto, color_map, names


# ------------------------------------------------------------------ V1
def kpi_row(c, f):
    k = dq.kpis(c, f)
    whole = dq.kpis(c, f.overall()) if f.is_filtered() else None
    cols = st.columns(5)
    aov_label = "Giá trị đơn TB (AOV)" + (" · đơn đã TT" if f.measure == "paid" else "")
    items = [
        (f.revenue_label, fmt_money_short(k["revenue"]), fmt_money(k["revenue"]), whole and fmt_money_short(whole["revenue"])),
        ("Số đơn hợp lệ" if f.order_statuses == ["placed"] else "Số đơn", fmt_int(k["orders"]), None,
         whole and fmt_int(whole["orders"])),
        ("Số sản phẩm đã bán", fmt_int(k["units"]), None, whole and fmt_int(whole["units"])),
        (aov_label, fmt_money_short(k["aov"]), fmt_money(k["aov"]), whole and fmt_money_short(whole["aov"])),
        ("Số phiên mua sắm", fmt_int(k["sessions"]), None, whole and fmt_int(whole["sessions"])),
    ]
    for col, (label, value, exact, total) in zip(cols, items):
        col.metric(label, value, help=exact)
        col.caption(f"Toàn kỳ: {total}" if total else ("Toàn kỳ" if not f.is_filtered() else ""))
    return k


# ------------------------------------------------------------------ V2
def top_products_panel(c, f, color_map):
    st.subheader("Mặt hàng được mua nhiều")
    by = st.radio("Xếp hạng theo", ["units", "revenue"], horizontal=True, key="v2_by",
                  format_func=lambda b: "Số lượng bán" if b == "units" else f.revenue_label)
    top_u = dq.top_products(c, f, "units", 10)
    top_r = dq.top_products(c, f, "revenue", 10)
    if top_u.empty:
        return empty()
    a, b = top_u.iloc[0], top_r.iloc[0]
    st.markdown(f"**Bán nhiều nhất:** {a.product_name} — {fmt_int(a.units)} sản phẩm  \n"
                f"**Doanh thu cao nhất:** {b.product_name} — {fmt_money(b.revenue)}")
    df = (top_u if by == "units" else top_r).copy()
    df["units"] = df["units"].astype(float)
    df["revenue"] = df["revenue"].astype(float)
    df["rank"] = range(1, len(df) + 1)
    df["label"] = df["rank"].astype(str) + ". " + df["product_name"]
    df["revenue_m"] = df["revenue"] / 1e6
    xcol = "units" if by == "units" else "revenue_m"
    df["text"] = df[xcol].map(fmt_int if by == "units" else fmt_money_short)
    fig = px.bar(df, x=xcol, y="label", orientation="h", color="category", color_discrete_map=color_map,
                 text="text", custom_data=["product_name", "category", "units", "revenue", "orders"])
    fig.update_traces(textposition="outside", cliponaxis=False, marker_line_color="#ffffff", marker_line_width=2,
                      hovertemplate="<b>%{customdata[0]}</b><br>Nhóm: %{customdata[1]}<br>"
                                    "Số lượng: %{customdata[2]:,.0f}<br>" + f.revenue_label +
                                    ": %{customdata[3]:,.0f} ₫<br>Số đơn: %{customdata[4]:,.0f}<extra></extra>")
    fig.update_yaxes(categoryorder="array", categoryarray=df["label"].tolist()[::-1], title=None)
    fig.update_xaxes(title="Số lượng bán (sản phẩm)" if by == "units" else f"{f.revenue_label} (triệu ₫)",
                     range=[0, df[xcol].max() * 1.18], tickformat=",.0f")
    fig.update_layout(legend_title_text="Nhóm hàng")
    st.plotly_chart(style(fig, 420), use_container_width=True)
    st.caption("Quy tắc xếp hạng khi bằng nhau: theo số lượng → doanh thu → mã sản phẩm (tăng dần); "
               "theo doanh thu → số lượng → mã sản phẩm. Màu = nhóm hàng (có chú giải và trong bảng).")
    with st.expander("Bảng số liệu Top 10"):
        st.dataframe(pd.DataFrame({
            "Hạng": df["rank"], "Mã": df["product_id"], "Sản phẩm": df["product_name"], "Nhóm hàng": df["category"],
            "Số lượng": df["units"].map(fmt_int), f.revenue_label: df["revenue"].map(fmt_money),
            "Số đơn": df["orders"].map(fmt_int)}), hide_index=True, use_container_width=True)


# ------------------------------------------------------------------ V3
def trend_panel(c, f, status):
    st.subheader("Xu hướng bán hàng")
    unit = st.radio("Độ chi tiết", list(dq.TIME_UNITS), index=1, horizontal=True, key="v3_unit",
                    format_func=dq.TIME_UNITS.get)
    df = dq.trend(c, f, unit)
    if df.empty:
        return empty()
    df["revenue"] = df["revenue"].astype(float)
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.08,
                        subplot_titles=(f"{f.revenue_label} (triệu ₫)", "Số đơn"))
    fig.add_trace(go.Scatter(x=df["bucket"], y=df["revenue"] / 1e6, mode="lines+markers", name=f.revenue_label,
                             line=dict(color=PRIMARY, width=2), marker=dict(size=8), customdata=df["revenue"],
                             hovertemplate="%{x|%d/%m %H:%M}<br>%{customdata:,.0f} ₫<extra></extra>"), row=1, col=1)
    fig.add_trace(go.Scatter(x=df["bucket"], y=df["orders"], mode="lines+markers", name="Số đơn",
                             line=dict(color=PRIMARY, width=2), marker=dict(size=8),
                             hovertemplate="%{x|%d/%m %H:%M}<br>%{y:,.0f} đơn<extra></extra>"), row=2, col=1)
    wm = status.get("watermark")
    if wm is not None and not pd.isna(wm) and df["bucket"].max() >= wm:
        fig.add_vrect(x0=wm, x1=df["bucket"].max(), fillcolor="#efefef", opacity=0.7, line_width=0,
                      annotation_text="Chưa chốt (sau watermark)", annotation_position="top left",
                      annotation_font_color=INK2)
    fig.update_layout(hovermode="x unified")
    fig.update_yaxes(tickformat=",.0f")
    st.plotly_chart(style(fig, 460, legend=False), use_container_width=True)
    st.caption(f"Nguồn doanh thu: {df.attrs.get('source')} · Số đơn đếm từ order_lines. "
               f"Cửa sổ trước watermark ({fmt_ts(wm)}) đã chốt: sự kiện đến muộn hơn ngưỡng bị loại, "
               f"số liệu các kỳ đó không đổi. Cập nhật gần nhất: {fmt_ts(status.get('last_update'))}.")


# ------------------------------------------------------------------ V4
def category_panel(c, f, color_map):
    st.subheader("Đóng góp theo nhóm hàng")
    df = dq.by_category(c, f)
    if df.empty:
        return empty()
    df["revenue"] = df["revenue"].astype(float)
    df["text"] = df.apply(lambda r: f"{fmt_money_short(r.revenue)} · {fmt_pct(r.share)}", axis=1)
    df["revenue_m"] = df["revenue"] / 1e6
    fig = px.bar(df, x="revenue_m", y="category", orientation="h", color="category", color_discrete_map=color_map,
                 text="text", custom_data=["units", "share", "orders", "revenue"])
    fig.update_traces(textposition="outside", cliponaxis=False, marker_line_color="#ffffff", marker_line_width=2,
                      hovertemplate="<b>%{y}</b><br>" + f.revenue_label + ": %{customdata[3]:,.0f} ₫<br>"
                                    "Tỷ trọng: %{customdata[1]:.1%}<br>Số lượng: %{customdata[0]:,.0f}<br>"
                                    "Số đơn: %{customdata[2]:,.0f}<extra></extra>")
    fig.update_yaxes(categoryorder="total ascending", title=None)
    fig.update_xaxes(title=f"{f.revenue_label} (triệu ₫)", range=[0, df["revenue_m"].max() * 1.45],
                     tickformat=",.0f")
    event = st.plotly_chart(style(fig, 340, legend=False), use_container_width=True, key="cat_chart",
                            on_select="rerun", selection_mode="points")
    st.caption("Bấm vào một cột để lọc toàn bộ dashboard theo nhóm hàng đó (dùng nút ↺ để bỏ lọc).")
    pts = (event or {}).get("selection", {}).get("points", []) if isinstance(event, dict) else \
        (event.selection.points if event else [])
    if pts:
        cat = pts[0].get("y")
        if cat and [cat] != list(f.categories):
            st.session_state["pending_cats"] = [cat]
            st.rerun(scope="app")


# ------------------------------------------------------------------ V5
def funnel_panel(c, f):
    st.subheader("Phễu hành trình mua sắm")
    df = dq.funnel(c, f)
    if df["sessions"].iloc[0] == 0:
        return empty()
    fig = go.Figure(go.Funnel(y=df["label"], x=df["sessions"],
                              texttemplate="%{value:,.0f}<br>%{percentPrevious:.1%}",
                              marker=dict(color=PRIMARY, line=dict(color="#ffffff", width=2)),
                              connector=dict(fillcolor="#efefef"),
                              hovertemplate="%{y}: %{x:,.0f} phiên<br>%{percentPrevious:.1%} so với bước trước"
                                            "<br>%{percentInitial:.1%} so với bước đầu<extra></extra>"))
    st.plotly_chart(style(fig, 340, legend=False), use_container_width=True)
    steps = df.iloc[1:]
    worst = steps.loc[steps["drop"].idxmax()]
    prev_label = df.loc[worst.name - 1, "label"]
    st.warning(f"**Bước rời bỏ lớn nhất:** {prev_label} → {worst.label}: mất {fmt_pct(worst['drop'])} số phiên "
               f"({fmt_int(df.loc[worst.name - 1, 'sessions'] - worst.sessions)} phiên).", )
    st.dataframe(pd.DataFrame({
        "Bước": df["label"], "Số phiên": df["sessions"].map(fmt_int),
        "Chuyển đổi từ bước trước": df["conversion"].map(fmt_pct),
        "Rời bỏ": df["drop"].map(fmt_pct)}), hide_index=True, use_container_width=True)
    st.caption("Đơn vị là **số phiên** (không phải số sự kiện). Phễu nghiêm ngặt: một phiên chỉ được tính ở "
               "bước k nếu đã qua mọi bước trước. Phạm vi: phiên có lượt xem trong khoảng thời gian (và thuộc nhóm "
               "hàng/sản phẩm nếu lọc); 'Thêm vào giỏ' và 'Thanh toán thành công' tính theo sản phẩm trong bộ lọc; "
               "'Thanh toán thành công' = đơn hợp lệ có thanh toán status=success.")


# ------------------------------------------------------------------ V6
def payment_panel(c, f):
    st.subheader("Phân tích thanh toán")
    df = dq.payments(c, f)
    if df.empty:
        return empty()
    df["status_vi"] = df["status"].map(PAY_STATUS_VI).fillna(df["status"])
    df["method_vi"] = df["payment_method"].map(PAY_METHOD_VI).fillna(df["payment_method"])
    total = int(df["payments"].sum())
    ok = int(df.loc[df["status"] == "success", "payments"].sum())
    paid = float(df.loc[df["status"] == "success", "amount"].astype(float).sum())
    a, b, c2, d = st.columns(4)
    a.metric("Số giao dịch", fmt_int(total))
    b.metric("Tỷ lệ thành công", fmt_pct(ok / total if total else None))
    c2.metric("Tỷ lệ thất bại", fmt_pct((total - ok) / total if total else None))
    d.metric("Doanh thu đã thanh toán", fmt_money_short(paid), help=fmt_money(paid))
    fig = px.bar(df, x="method_vi", y="payments", color="status_vi", pattern_shape="status_vi", barmode="group",
                 color_discrete_map={PAY_STATUS_VI[k]: v for k, v in STATUS.items()},
                 pattern_shape_map={"Thành công": "", "Thất bại": "/"}, text="payments",
                 labels={"method_vi": "Phương thức", "payments": "Số giao dịch", "status_vi": "Trạng thái"})
    fig.update_traces(marker_line_color="#ffffff", marker_line_width=2, textposition="outside", cliponaxis=False,
                      texttemplate="%{y:,.0f}",
                      hovertemplate="%{x}<br>%{y:,.0f} giao dịch<extra>%{fullData.name}</extra>")
    fig.update_yaxes(range=[0, df["payments"].max() * 1.15])
    st.plotly_chart(style(fig, 340), use_container_width=True)
    st.caption("Thanh toán thất bại là trạng thái nghiệp vụ, không phải lỗi hệ thống (HTTP 5xx). "
               "Trạng thái được phân biệt bằng cả màu, hoa văn sọc và nhãn.")


# ------------------------------------------------------------------ V7
def rules_panel(c, f, names):
    st.subheader("Sản phẩm thường được mua cùng nhau")
    meta = dq.rules_meta(c, f.run_id)
    if not meta["n"]:
        return empty(f"Chưa có kết quả luật kết hợp cho lần chạy này. Chạy `make rules RUN_ID={f.run_id}`.")
    s1, s2, s3, s4 = st.columns(4)
    ms = s1.slider("Support tối thiểu", float(meta["min_support"]), 0.2, float(meta["min_support"]), 0.001,
                   format="%.3f", key="v7_s")
    mc = s2.slider("Confidence tối thiểu", float(meta["min_confidence"]), 1.0, max(0.2, float(meta["min_confidence"])),
                   0.01, key="v7_c")
    ml = s3.slider("Lift tối thiểu", 0.0, 10.0, 1.0, 0.1, key="v7_l")
    n = s4.number_input("Số luật hiển thị", 5, 100, 15, key="v7_n")
    pf = list(f.products) or None
    if f.categories and not pf:
        allp = dq.products(c, f.run_id)
        pf = allp.loc[allp["category"].isin(f.categories), "product_id"].tolist()
    df = dq.rules(c, f.run_id, ms, mc, ml, int(n), pf)
    st.caption(f"Khai phá bằng Spark MLlib FP-Growth trên {fmt_int(meta['n_baskets'])} đơn hợp lệ có ≥ 2 sản phẩm "
               f"(toàn kỳ của lần chạy) lúc {fmt_ts(meta['computed_at'])}; ngưỡng khi khai phá: "
               f"support ≥ {meta['min_support']}, confidence ≥ {meta['min_confidence']}.")
    if df.empty:
        return empty("Không có luật nào thỏa các ngưỡng đã chọn.")
    top = df.iloc[0]
    st.success(f"Trong dữ liệu đã chọn, các đơn chứa **{top.antecedent_names}** có tỷ lệ xuất hiện "
               f"**{top.consequent_names}** là **{fmt_pct(top.confidence)}** "
               f"(support {fmt_pct(top.support, 2)}, lift {f'{top.lift:.2f}'.replace('.', ',')}).")
    st.dataframe(pd.DataFrame({
        "Sản phẩm A (nếu mua)": df["antecedent_names"], "Sản phẩm B (thì mua)": df["consequent_names"],
        "Support": df["support"].map(lambda v: fmt_pct(v, 2)), "Confidence": df["confidence"].map(fmt_pct),
        "Lift": df["lift"].map(lambda v: f"{v:.2f}".replace(".", ","))}), hide_index=True, use_container_width=True)
    st.caption("Support = tỷ lệ đơn chứa cả A và B · Confidence = P(B | A) · Lift > 1: A và B xuất hiện cùng nhau "
               "nhiều hơn ngẫu nhiên. Luật kết hợp mô tả đồng xuất hiện, **không** phải quan hệ nhân quả.")


# ------------------------------------------------------------------ V8
def detail_panel(c, f):
    st.subheader("Bảng chi tiết theo sản phẩm")
    pt = dq.product_table(c, f)
    if pt.empty:
        return empty()
    st.dataframe(pd.DataFrame({
        "Mã": pt["product_id"], "Sản phẩm": pt["product_name"], "Nhóm hàng": pt["category"],
        "Số lượng": pt["units"].map(fmt_int), "Số đơn": pt["orders"].map(fmt_int),
        "Doanh thu gộp": pt["gross"].map(fmt_money), "Giảm giá": pt["discount"].map(fmt_money),
        "Doanh thu sau giảm giá": pt["net"].map(fmt_money)}), hide_index=True, use_container_width=True, height=320)
    st.download_button("Tải CSV theo sản phẩm", pt.to_csv(index=False).encode("utf-8"),
                       file_name=f"products_{f.run_id}.csv", mime="text/csv")
    st.subheader("Các đơn tạo nên một sản phẩm")
    pid = st.selectbox("Sản phẩm", pt["product_id"].tolist(), key="v8_pid",
                       format_func=lambda p: f"{p} · {pt.set_index('product_id').loc[p, 'product_name']}")
    od = dq.order_lines_detail(c, f, pid)
    st.dataframe(od, hide_index=True, use_container_width=True, height=300)
    st.download_button("Tải CSV các đơn", od.to_csv(index=False).encode("utf-8"),
                       file_name=f"orders_{f.run_id}_{pid}.csv", mime="text/csv")


# ------------------------------------------------------------------ kỹ thuật
def tech_panel(c, f, status):
    st.subheader("Tình trạng đường ống dữ liệu")
    lat = dq.latency(c, f.run_id)
    lat5 = dq.latency(c, f.run_id, since_minutes=5)
    a, b, c2, d, e, g = st.columns(6)
    a.metric("Cập nhật gần nhất", fmt_ts(status["last_update"]).split(" ")[1] if status["last_update"] else "–")
    b.metric("Độ trễ p50", f"{lat['p50'] / 1000:.1f} s".replace(".", ",") if lat["p50"] else "–",
             help="Từ sent_at (bộ sinh gửi) tới lúc micro-batch commit vào PostgreSQL. 5 phút gần nhất: "
                  + (f"{lat5['p50'] / 1000:.1f}s" if lat5["p50"] else "–"))
    c2.metric("Độ trễ p95", f"{lat['p95'] / 1000:.1f} s".replace(".", ",") if lat["p95"] else "–")
    d.metric("Bản ghi đã xử lý", fmt_int(status["rows_processed"]))
    e.metric("Trùng đã loại", fmt_int(status["spark_duplicates"] + status["pg_duplicates"]),
             help=f"Spark state: {fmt_int(status['spark_duplicates'])} · Khóa chính Postgres: {fmt_int(status['pg_duplicates'])}")
    g.metric("Đến muộn bị loại / Lỗi", f"{fmt_int(status['dropped_late'])} / {fmt_int(status['invalid'])}")
    st.caption(f"Watermark hiện tại: {fmt_ts(status['watermark'])}. Mục tiêu thiết kế: dashboard làm mới "
               f"5–10 giây (đang đặt {REFRESH} giây).")

    prog = dq.progress_series(c, f.run_id)
    if not prog.empty:
        p = prog[prog["num_input_rows"] > 0]
        col1, col2 = st.columns(2)
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=p["progress_ts"], y=p["input_rps"], name="Vào (bản ghi/giây)", mode="lines",
                                 line=dict(color=SERIES[0], width=2)))
        fig.add_trace(go.Scatter(x=p["progress_ts"], y=p["processed_rps"], name="Xử lý (bản ghi/giây)",
                                 mode="lines", line=dict(color=SERIES[1], width=2, dash="dot")))
        fig.update_layout(hovermode="x unified", yaxis_title="bản ghi/giây")
        col1.markdown("**Thông lượng theo micro-batch**")
        col1.plotly_chart(style(fig, 300), use_container_width=True)
        fig2 = px.bar(p, x="progress_ts", y="trigger_ms", labels={"progress_ts": "", "trigger_ms": "ms"})
        col2.markdown("**Thời gian xử lý mỗi micro-batch (ms)**")
        fig2.update_traces(marker_color=PRIMARY)
        col2.plotly_chart(style(fig2, 300, legend=False), use_container_width=True)

    inv = dq.invalid_by_reason(c, f.run_id)
    col1, col2 = st.columns(2)
    with col1:
        st.markdown("**Bản ghi bị cách ly theo lý do**")
        if inv.empty:
            st.caption("Không có bản ghi lỗi.")
        else:
            st.dataframe(inv.rename(columns={"reason": "Lý do", "n": "Số bản ghi"}), hide_index=True,
                         use_container_width=True)
    with col2:
        st.markdown("**Đối chiếu với đáp án đúng của bộ sinh dữ liệu**")
        path = os.path.join(DATA_DIR, "runs", f.run_id, "manifest.json")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as fh:
                m = json.load(fh)
            if m.get("sends"):
                s = m["sends"][-1]
                gt = s["ground_truth"]
                k = dq.kpis(c, dq.Filters(run_id=f.run_id))
                st.dataframe(pd.DataFrame({
                    "Chỉ số": ["Đơn hợp lệ", "Sản phẩm đã bán", "Doanh thu sau giảm giá"],
                    "Bộ sinh (đã gửi)": [fmt_int(gt["valid_orders"]), fmt_int(gt["units_sold"]), fmt_money(gt["net_revenue"])],
                    "Dashboard": [fmt_int(k["orders"]), fmt_int(k["units"]), fmt_money(k["net"])]}),
                    hide_index=True, use_container_width=True)
                st.caption(f"Bộ sinh: {fmt_int(s['messages_sent'])} bản ghi, tốc độ thực {s['actual_rate']}/giây, "
                           f"{fmt_int(gt['late_events_over_watermark'])} sự kiện trễ hơn ngưỡng watermark "
                           "(được phép lệch đúng phần này).")
            else:
                st.caption("Bộ sinh dữ liệu chưa gửi xong lần nào (manifest chưa có kết quả).")


# ------------------------------------------------------------------ trang
def main():
    f, auto, color_map, names = sidebar()

    @st.fragment(run_every=REFRESH if auto else None)
    def body():
        c = conn()
        status = dq.pipeline_status(c, f.run_id)
        st.title("Phân tích bán hàng thương mại điện tử")
        scope = "toàn kỳ" if not (f.t_from or f.t_to) else f"{fmt_ts(f.t_from)} → {fmt_ts(f.t_to)}"
        extra = []
        if f.categories:
            extra.append("nhóm: " + ", ".join(f.categories))
        if f.products:
            extra.append(f"{len(f.products)} sản phẩm")
        st.caption(f"Lần chạy **{f.run_id}** · Thước đo: **{f.revenue_label}** · Khoảng: **{scope}**"
                   + (" · " + " · ".join(extra) if extra else "")
                   + f" · Dữ liệu cập nhật lúc {fmt_ts(status['last_update'])}")
        if not status["last_update"] or pd.isna(status["last_update"]):
            empty("Dữ liệu chưa sẵn sàng: Spark chưa ghi micro-batch nào cho lần chạy này.")
            return

        t1, t2, t3, t4, t5 = st.tabs(["Tổng quan", "Phễu & thanh toán", "Mua cùng nhau",
                                      "Chi tiết", "Kỹ thuật"])
        with t1:
            kpi_row(c, f)
            left, right = st.columns([3, 2])
            with left:
                top_products_panel(c, f, color_map)
            with right:
                category_panel(c, f, color_map)
            trend_panel(c, f, status)
        with t2:
            left, right = st.columns(2)
            with left:
                funnel_panel(c, f)
            with right:
                payment_panel(c, f)
        with t3:
            rules_panel(c, f, names)
        with t4:
            detail_panel(c, f)
        with t5:
            tech_panel(c, f, status)

    body()


main()
