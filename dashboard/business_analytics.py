"""Gold-layer business KPIs and aggregate breakdowns."""
import pandas as pd
import plotly.express as px
import streamlit as st

COLORS = ["#087f8c", "#315eac", "#db9b45", "#8059aa", "#718096"]


def number(value, decimals=0):
    return "N/A" if pd.isna(value) else f"{float(value):,.{decimals}f}"


def money(value, currency):
    return "N/A" if pd.isna(value) else f"{currency} {float(value):,.2f}"


def percent(value):
    return number(value, 2) + "%" if pd.notna(value) else "N/A"


def row(frame):
    return frame.iloc[0].to_dict() if not frame.empty else {}


def filters(frame, columns, date_column, prefix):
    """Filter aggregate rows without changing the overall headline KPIs."""
    if frame.empty:
        return frame
    result = frame.copy()
    fields = st.columns(len(columns) + 1)
    for field, (column, label) in zip(fields, columns):
        options = sorted(frame[column].dropna().unique().tolist(), key=str)
        chosen = field.multiselect(label, options, key=f"{prefix}_{column}", placeholder="All")
        if chosen:
            result = result[result[column].isin(chosen)]
    dates = pd.to_datetime(frame[date_column], errors="coerce").dropna()
    if not dates.empty:
        start, end = dates.min().date(), dates.max().date()
        selection = fields[-1].date_input(
            "Date range", (start, end), min_value=start, max_value=end, key=f"{prefix}_dates"
        )
        if isinstance(selection, (list, tuple)) and len(selection) == 2:
            current = pd.to_datetime(result[date_column], errors="coerce").dt.date
            result = result[(current >= selection[0]) & (current <= selection[1])]
    return result


def bar(frame, category, measure, label, title):
    if frame.empty:
        st.info("No matching records.")
        return
    grouped = frame.groupby(category, dropna=False)[measure].sum(min_count=1).reset_index()
    grouped[measure] = pd.to_numeric(grouped[measure], errors="coerce")
    grouped = (grouped.sort_values(category) if category in ("batch_id", "production_date", "invoice_date")
               else grouped.sort_values(measure, ascending=False))
    fig = px.bar(grouped, x=category, y=measure, labels={measure: label, category: category.replace("_", " ").title()},
                 color_discrete_sequence=COLORS)
    fig.update_layout(title=title, margin=dict(l=10,r=10,t=48,b=10), height=310, showlegend=False)
    st.plotly_chart(fig, use_container_width=True)


def render(data):
    production = row(data["01_production_kpis"])
    sales = data["02_sales_kpis"]
    currencies = sales["currency"].dropna().astype(str).unique().tolist()
    currency = st.selectbox("Sales currency", sorted(currencies)) if currencies else None
    sale = row(sales[sales["currency"] == currency]) if currency else {}
    st.subheader("Current Gold snapshot")
    st.caption("Overall totals; sales figures are for the selected currency. Detail filters below do not change these cards.")
    a, b, c, d = st.columns(4)
    a.metric("Completed production orders", number(production.get("completed_orders")))
    b.metric("Vehicles produced (units)", number(production.get("production_units")))
    c.metric("Active invoice lines", number(sale.get("active_sales_lines")))
    d.metric("Net revenue", money(sale.get("net_revenue"), currency or ""))
    a, b, c, d = st.columns(4)
    a.metric("Hours per unit", number(production.get("avg_hours_per_unit"), 2))
    b.metric("Quality coverage", number(production.get("quality_coverage_pct"), 2) + "%" if pd.notna(production.get("quality_coverage_pct")) else "N/A")
    c.metric("First-pass yield (inspected)", number(production.get("first_pass_yield_pct_known"), 2) + "%" if pd.notna(production.get("first_pass_yield_pct_known")) else "N/A")
    d.metric("Average selling price", money(sale.get("avg_selling_price"), currency or ""))
    st.caption("First-pass yield uses only orders with supplied quality evidence; missing inspection data is not treated as a pass or failure.")

    with st.expander("Additional business KPIs", expanded=True):
        a, b, c, d = st.columns(4)
        a.metric("Gross revenue", money(sale.get("gross_revenue"), currency or ""))
        b.metric("Total discount", money(sale.get("total_discount"), currency or ""))
        c.metric("Discount rate", percent(sale.get("discount_rate_pct")))
        d.metric("Sales realization", percent(sale.get("sales_realization_pct")))
        a, b, c, d = st.columns(4)
        a.metric("Known defect count", number(production.get("known_defects")))
        b.metric("Known rework hours", number(production.get("known_rework_hours"), 2))
        c.metric("Defects / 100 inspected units", number(production.get("defects_per_100_inspected"), 2))
        d.metric("Rework hours / inspected unit", number(production.get("rework_per_inspected_vehicle"), 2))
        st.caption("All-production defect and rework rates: " +
                   number(production.get("defects_per_100_all"), 2) + " defects / 100 units, " +
                   number(production.get("rework_per_vehicle_all"), 2) +
                   " rework hours / unit. N/A means inspection coverage is incomplete or the denominator is empty.")
        operational = row(data["15_operational_kpis"])
        a, b, c, d = st.columns(4)
        a.metric("Average cycle hours (known)", number(production.get("avg_cycle_hours_known"), 2))
        b.metric("Average production-to-sale days", number(operational.get("avg_lead_days"), 2))
        c.metric("Unsold completed VINs", number(operational.get("unsold_vins")))
        d.metric("Average unsold aging (days)", number(operational.get("avg_unsold_age_days"), 2))
        st.caption("Cycle time includes " + number(production.get("cycle_hours_coverage_count")) +
                   " completed records with precise timestamps. Lead time includes " +
                   number(operational.get("matched_vins")) +
                   " matched VINs without returns. Aging is a proxy at the latest transaction date, not a live physical inventory count. These operational metrics span all supported currencies.")

    production_tab, sales_tab, history_tab = st.tabs(["Production", "Sales", "Batch progression"])
    with production_tab:
        detail = filters(data["03_production_breakdown"],
                         [("plant_name", "Plant"), ("model_name", "Model")],
                         "production_date", "production")
        left, right = st.columns(2)
        with left:
            bar(detail, "plant_name", "production_units", "Units", "Production by plant")
        with right:
            bar(detail, "model_name", "production_units", "Units", "Production by model")
        bar(detail, "production_date", "production_units", "Units", "Production by completion date")
        with st.expander("Production breakdown"):
            st.dataframe(detail, hide_index=True, use_container_width=True)
    with sales_tab:
        sales_detail = data["04_sales_breakdown"]
        sales_detail = sales_detail[sales_detail["currency"] == currency]
        detail = filters(sales_detail,
                         [("model_name", "Model"), ("dealer_name", "Dealer"), ("region", "Region")],
                         "invoice_date", "sales")
        left, right = st.columns(2)
        with left:
            bar(detail, "model_name", "net_revenue", currency or "Currency", "Revenue by model")
        with right:
            bar(detail, "dealer_name", "net_revenue", currency or "Currency", "Revenue by dealer")
        bar(detail, "invoice_date", "net_revenue", currency or "Currency", "Revenue by invoice date")
        with st.expander("Sales breakdown"):
            st.dataframe(detail, hide_index=True, use_container_width=True)
    with history_tab:
        st.caption("Each point is the first successful canonical snapshot of that batch, not daily transaction revenue. Replays do not change these historical points.")
        history = data["05_batch_progress"]
        prod = history.drop_duplicates("batch_id")
        sale_history = history[history["currency"] == currency].copy()
        left, right = st.columns(2)
        with left:
            bar(prod, "batch_id", "completed_orders", "Orders", "Completed orders after each batch")
        with right:
            bar(sale_history, "batch_id", "active_sales_lines", "Lines", "Active sales lines after each batch")
        if not sale_history.empty:
            sale_history["net_revenue"] = pd.to_numeric(sale_history["net_revenue"], errors="coerce")
            fig = px.line(sale_history.sort_values("batch_id"), x="batch_id", y="net_revenue", markers=True,
                          color_discrete_sequence=COLORS, labels={"batch_id": "Batch", "net_revenue": currency})
            fig.update_layout(height=310, title="Net revenue after each batch", margin=dict(l=10,r=10,t=48,b=10))
            st.plotly_chart(fig, use_container_width=True)
        st.dataframe(history, hide_index=True, use_container_width=True)
