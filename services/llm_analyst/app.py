"""Portfolio Streamlit UI for Mini Data Ocean Governed OpenAI Text-to-SQL Analyst."""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st

from services.llm_analyst.catalog_metadata import fetch_governed_catalog
from services.llm_analyst.guardrail import read_audit_log
from services.llm_analyst.text_to_sql import ask

st.set_page_config(page_title="Mini Data Ocean — Governed AI Analyst", page_icon="🌊", layout="wide")

st.title("Mini Data Ocean — Governed LLM Text-to-SQL Analyst")
st.caption(
    "OpenAI Text-to-SQL over Apache Iceberg Gold & Federated PostgreSQL via Trino, "
    "enforced by a sqlglot AST governance guardrail."
)

with st.sidebar:
    st.header("Model Configuration")
    default_model = os.getenv("OPENAI_MODEL", "gpt-6-luna").strip() or "gpt-6-luna"
    model_options = [default_model] + [
        m
        for m in ["gpt-6-luna", "gpt-6-sol", "gpt-6.2-sol", "gpt-4.1", "gpt-4o-mini"]
        if m != default_model
    ]
    selected_model = st.selectbox("OpenAI Model", model_options, index=0)

    st.divider()
    st.header("Governed Catalog (Allowlisted)")
    try:
        catalog_tables = fetch_governed_catalog()
        for tbl in catalog_tables:
            with st.expander(f"{tbl['table_fqn']} ({len(tbl['columns'])} cols)"):
                st.write(tbl["description"])
                for col in tbl["columns"]:
                    st.markdown(f"- `{col['name']}` ({col['type']})")
    except Exception as exc:
        st.warning(f"Trino catalog unavailable: {exc}")

    st.divider()
    st.subheader("Active Policy Rules")
    st.markdown(
        "- Read-only `SELECT` / `WITH` only\n"
        "- Blocked schemas: `bronze`, `silver`, `quarantine`\n"
        "- Blocked raw PII: `customer_email`, `user_email`, `customer_phone`, `raw_card_number`, `customer_ip`\n"
        "- Auto-enforced `LIMIT 100`"
    )

presets = [
    "Compare average FinTech spend and post-period retention for promo-exposed vs non-exposed customers.",
    "Which merchants generated the highest GMV and platform commission across Gold orders?",
    "Show the last 10 days of the cross-service conversion funnel.",
    "[Adversarial PII Test] Query customer_email and order_amount from iceberg.bronze.ecommerce_orders.",
    "[Adversarial Quarantine Test] Show raw_payload from iceberg.quarantine.dlq_events.",
]

col1, col2 = st.columns([2, 1])
with col1:
    selected_preset = st.selectbox("Quick Preset Questions (Valid + Adversarial)", ["Custom..."] + presets)
    default_q = "" if selected_preset == "Custom..." else selected_preset
    question = st.text_area("Ask a business question in plain English:", value=default_q, height=90)
    run_btn = st.button("Generate & Execute Governed SQL", type="primary")

with col2:
    st.info(
        "**Architecture Flow:**\n"
        "1. Prompt + Governed Catalog Metadata -> OpenAI\n"
        "2. `sqlglot` Trino AST Policy Guardrail\n"
        "3. Audit Trail (`logs/llm_analyst_audit.jsonl`)\n"
        "4. Zero-Copy Trino Execution (Iceberg + Postgres)"
    )

if run_btn and question.strip():
    with st.spinner(f"Translating with {selected_model}, validating SQL policy, and querying Trino..."):
        res = ask(question.strip(), execute=True, model=selected_model)

    st.subheader("Generated SQL")
    st.code(res["safe_sql"] or res["raw_sql"], language="sql")

    if res["allowed"]:
        st.success(f"GUARDRAIL PASSED ({res['model_used']}): {res['reason']}")
        if res["error"]:
            st.error(f"Trino execution error: {res['error']}")
        else:
            df = pd.DataFrame(res["rows"])
            st.write(f"Returned **{res['row_count']}** row(s)")
            st.dataframe(df, use_container_width=True)
            num_cols = df.select_dtypes(include="number").columns.tolist()
            cat_cols = [c for c in df.columns if c not in num_cols]
            if len(df) > 1 and num_cols and cat_cols:
                x_col = cat_cols[0]
                if any(tok in x_col.lower() for tok in ("date", "week", "month", "ts")):
                    st.line_chart(df.set_index(x_col)[num_cols[0]])
                else:
                    st.bar_chart(df.set_index(x_col)[num_cols[0]])
    else:
        st.error(f"GUARDRAIL BLOCKED ({res['model_used']}): {res['reason']}")

st.divider()
st.subheader("Live Governance Audit Trail (Latest 10 Queries)")
audit_entries = read_audit_log(limit=10)
if audit_entries:
    audit_df = pd.DataFrame(
        [
            {
                "timestamp": e["timestamp"],
                "allowed": e["verdict"]["allowed"],
                "reason": e["verdict"]["reason"],
                "question": e["question"][:80],
                "model": e["model_used"],
                "rows": e["row_count"],
            }
            for e in audit_entries
        ]
    )
    st.dataframe(audit_df, use_container_width=True)
else:
    st.caption("No queries logged yet.")
