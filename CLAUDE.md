# Stan.ai Competitive Intelligence Dashboard

Competitive intelligence dashboard querying **Databricks** (Gong call data in `sales_intelligence.gong_raw`). Dark theme ("war room" styling).

## Pipeline

`fetch-stan-data.py` queries Databricks (5 queries) → dedup, snippet extraction, sentiment/theme classification → `data/stan-intel.json` → `generate-stan.js` injects JSON into `template.html` → `output/Stan_Intel_Dashboard.html`.

## Commands

```bash
# Full refresh:
npm run stan
# Or step by step:
python stan-dashboard/fetch-stan-data.py
python stan-dashboard/fetch-stan-data.py --months 6   # Custom lookback
node stan-dashboard/generate-stan.js
# Open in browser:
start stan-dashboard/output/Stan_Intel_Dashboard.html
```

## Key Files

| File | Role |
|------|------|
| `fetch-stan-data.py` | CLI with `--months` flag (default: 12). Reuses `execute_databricks_sql()` from `mcp-databricks-server/databricks_sdk_utils.py`. Merges tracker + keyword results, extracts ±3 sentence context snippets, classifies sentiment/themes, aggregates per-company profiles |
| `generate-stan.js` | Reads JSON + template, replaces `STAN_DATA = {}`, writes self-contained HTML |
| `template.html` | 5-tab React app: Executive Summary, Company Profiles, Theme & Objection Analysis, Win/Loss Deep Dive, Transcript Evidence |
| `stan-config.json` | Search terms, sentiment keywords, theme keyword lists, design tokens, Databricks schema config |

## Config

`stan-config.json` — Search terms (`stan.ai`, `stan ai`, etc.), sentiment keywords, theme keyword lists (pricing, multi-PMS, voice, chatbot, service, integration), design tokens (dark theme), Databricks schema config.

## Data Paths

| Path | Contents |
|------|----------|
| `data/stan-intel.json` | Generated payload (gitignored, may contain PII) |
| `output/Stan_Intel_Dashboard.html` | Generated dashboard (gitignored) |

## Dependencies

- `mcp-databricks-server/databricks_sdk_utils.py` — `execute_databricks_sql()` for Databricks queries
- Requires `DATABRICKS_HOST` and `DATABRICKS_TOKEN` env vars

## Gotchas

- Cross-reference: `SMS & Webchat/Kill_Stan_Campaign/` has manually maintained battlecard, win-back playbook, and pricing counter-strategy. This dashboard provides data-driven validation of those claims.
