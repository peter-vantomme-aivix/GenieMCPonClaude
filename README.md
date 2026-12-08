# Genie MCP on Claude: Olist demo

Demo assets for a blog post on connecting a Databricks Genie space to Claude over MCP, with use cases for lookups, comparisons, agentic analysis and reporting.

| Path | What |
|---|---|
| `notebooks/00_ingest_olist.py` | Kaggle Olist CSVs (in a UC volume) → `main.olist_raw` Delta tables |
| `notebooks/01_olist_genie_demo_generator.py` | `main.olist_demo`: Olist + `shipments` + `marketing_spend`, with planted anomalies A2 / A4 / A5, comments and PK/FK. Answer key in `main.olist_demo_private` |
| `notebooks/02_semantic_layer.py` | `order_facts` view and `sales_metrics` metric view (governed revenue, late delivery, review score) |
| `docs/genie_space_setup.md` | Genie space config, instructions, MCP connection, Claude "skeptical analyst" prompt, five "Claude corrects Genie" demos |

Import the notebooks into Databricks as source files (`File → Import`). Change `CATALOG` at the top of each notebook if you don't use `main`.

**Never** add `olist_demo_private` to the Genie space.
