"""Create (or update) the Olist Genie space from docs/genie_space_setup.md.

Usage:
    DATABRICKS_HOST=https://adb-....azuredatabricks.net DATABRICKS_TOKEN=... \
    python scripts/create_genie_space.py --catalog main --warehouse <id> [--space-id <id>] [--parent /Users/me/folder]

Instructions and trusted SQL are read from the setup guide, so the guide stays the single source of truth.
Credentials come from the environment only.
"""
import argparse, json, os, re, sys, uuid, urllib.request, urllib.error
from pathlib import Path

GUIDE = Path(__file__).resolve().parent.parent / "docs" / "genie_space_setup.md"
TABLES = ["sales_metrics", "order_facts", "orders", "order_items", "order_payments", "order_reviews",
          "customers", "sellers", "products", "shipments", "marketing_spend", "product_category_name_translation"]
SAMPLE_QUESTIONS = [
    "What was revenue by month in 2018?",
    "Which states have the highest late delivery rate?",
    "Show CPA by channel for MG in Q1 2018",
    "Which carrier had the most SLA breaches in May 2018?",
    "What is the average review score for late vs on-time orders?",
]


def section_code_blocks(md, heading_prefix):
    sec = md.split(heading_prefix, 1)[1].split("\n## ", 1)[0]
    return re.findall(r"```(?:\w+)?\n(.*?)```", sec, re.S)


def lines(text):
    return [l + "\n" for l in text.rstrip("\n").split("\n")]


def ids(n):
    return sorted(uuid.uuid4().hex for _ in range(n))


def build(catalog, md):
    instructions = section_code_blocks(md, "## 2.")[0]
    trusted = section_code_blocks(md, "## 4.")[0].replace("main.olist_demo", f"{catalog}.olist_demo")
    examples = []
    for block in [b.strip() for b in re.split(r"\n(?=-- )", trusted.strip()) if b.strip()]:
        title, sql = block.split("\n", 1)
        examples.append((title.lstrip("- ").strip(), sql.strip()))
    ex_ids, sq_ids = ids(len(examples)), ids(len(SAMPLE_QUESTIONS))
    return {
        "version": 2,
        "config": {"sample_questions": [{"id": i, "question": [q]} for i, q in zip(sq_ids, SAMPLE_QUESTIONS)]},
        "data_sources": {"tables": [{"identifier": f"{catalog}.olist_demo.{t}"} for t in sorted(TABLES)]},
        "instructions": {
            "text_instructions": [{"id": ids(1)[0], "content": lines(instructions)}],
            "example_question_sqls": [{"id": i, "question": [q], "sql": lines(s)}
                                      for i, (q, s) in zip(ex_ids, examples)],
        },
    }


def call(method, path, body=None):
    host, token = os.environ["DATABRICKS_HOST"].rstrip("/"), os.environ["DATABRICKS_TOKEN"]
    req = urllib.request.Request(host + path, method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    try:
        return json.load(urllib.request.urlopen(req))
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {path} -> {e.code}: {e.read().decode()[:1000]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", default="main")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--space-id")
    ap.add_argument("--parent")
    ap.add_argument("--title", default="Olist Marketplace Analytics")
    a = ap.parse_args()
    space = build(a.catalog, GUIDE.read_text())
    body = {"warehouse_id": a.warehouse, "title": a.title,
            "description": "Olist Brazilian e-commerce demo for Genie MCP + Claude. "
                           "Use sales_metrics for revenue, orders, late delivery rate and review score.",
            "serialized_space": json.dumps(space)}
    if a.parent:
        body["parent_path"] = a.parent
    r = call("PATCH", f"/api/2.0/genie/spaces/{a.space_id}", body) if a.space_id else call("POST", "/api/2.0/genie/spaces", body)
    print("space_id:", r["space_id"])
    print("url:", f"{os.environ['DATABRICKS_HOST'].rstrip('/')}/genie/rooms/{r['space_id']}")


if __name__ == "__main__":
    main()
