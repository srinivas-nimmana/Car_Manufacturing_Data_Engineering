"""Control-layer monitoring and reconciliation evidence."""
import plotly.express as px
import streamlit as st

from business_analytics import number, row, COLORS


def table(data, empty="No records found."):
    if data.empty:
        st.info(empty)
    else:
        st.dataframe(data, hide_index=True, use_container_width=True)


def render(data, preview):
    latest = row(data["06_latest_attempt_status"])
    quarantine = row(data["10_quarantine_summary"])
    a, b, c = st.columns(3)
    a.metric("Latest recorded batch", latest.get("batch_id", "N/A"))
    b.metric("Reconciliation", latest.get("reconciliation_status", "N/A"))
    c.metric("Quarantined rows", number(quarantine.get("quarantined_rows")))
    checkpoint = latest.get("checkpoint_status", "No recorded checkpoint")
    if latest.get("reconciliation_status") == "PASS" and checkpoint == "SUCCESS":
        st.success(f"Latest recorded Silver attempt reconciled and checkpointed: {latest.get('run_id')}.")
    else:
        st.warning("Latest recorded attempt has no matching successful reconciliation/checkpoint.")
    st.caption("State as of: " + str(latest.get("state_as_of") or "N/A") +
               " | Attempt timestamp: " + str(latest.get("run_ts") or "N/A") +
               " | Checkpoint: " + checkpoint)
    if not preview:
        st.caption("This is recorded control-table evidence, not the Databricks job's live status. Check the actual job run separately.")

    cdc_tab, recon_tab, audit_tab, ref_tab = st.tabs(
        ["CDC accounting", "Reconciliation", "Audit & replay", "References & cleaning"]
    )
    with cdc_tab:
        st.subheader("Day-over-day CDC accounting")
        st.caption("Canonical first-load counts by source and load date. Repeated attempts are listed separately under Audit & replay.")
        cdc = data["07_cdc_operations"]
        sources = sorted(cdc["source"].dropna().unique().tolist())
        picked = st.multiselect("Source", sources, default=sources, key="cdc_sources")
        subset = cdc[cdc["source"].isin(picked)]
        if not subset.empty:
            operations = ["inserted", "updated", "deleted_cancelled", "quarantined", "skipped"]
            totals = subset.groupby("batch_id")[operations].sum().reset_index()
            chart = totals.melt(id_vars=["batch_id"], var_name="Operation", value_name="Records")
            fig = px.bar(chart, x="batch_id", y="Records", color="Operation",
                         barmode="stack", color_discrete_sequence=COLORS,
                         labels={"batch_id": "Batch"})
            fig.update_layout(height=350, margin=dict(l=10,r=10,t=10,b=10))
            st.plotly_chart(fig, use_container_width=True)
        table(subset)
    with recon_tab:
        st.subheader("Production: source → Silver → Gold")
        prod = data["08_latest_production_reconciliation"]
        p = row(prod)
        st.caption(f"Most recent reconciliation check: {p.get('checked_at', 'N/A')} | State: {p.get('state_as_of', 'N/A')}")
        a, b, c = st.columns(3)
        a.metric("Source completed orders", number(p.get("source_orders")))
        b.metric("Silver completed orders", number(p.get("silver_orders")))
        c.metric("Gold production orders", number(p.get("gold_orders")))
        table(prod)
        st.subheader("Sales: counts and monetary totals")
        st.caption("Compare source, Silver and Gold for every invoice date and currency; currencies are never combined.")
        sales = data["09_latest_sales_reconciliation"]
        table(sales)
    with audit_tab:
        st.subheader("Run-level audit attempts")
        st.caption("Every attempt has its own run ID. Skipped records show why reruns need not duplicate facts.")
        audit = data["11_audit_attempts"]
        ids = audit["run_id"].drop_duplicates().tolist()
        chosen = st.selectbox("Run", ["All attempts"] + ids)
        shown = audit if chosen == "All attempts" else audit[audit["run_id"] == chosen]
        table(shown)
    with ref_tab:
        st.subheader("Unresolved dimension and quality references")
        st.caption("Missing quality information is distinct from a missing dimension key.")
        table(data["12_reference_issues"])
        st.subheader("Controlled dimension backfill history")
        table(data["13_dimension_backfills"], "No recorded backfill events. The local reference preview does not simulate new dimension events." if preview else "No recorded backfill events.")
        st.subheader("Cloud cleaning evidence")
        table(data["14_cleaning_audit"], "Local preview does not execute Spark normalization; switch to Live Databricks after deployment." if preview else "No cleaning audit rows recorded.")
