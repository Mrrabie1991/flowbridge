# FlowBridge

**A config-driven data pipeline bot.** Read records from one place, clean and check them, write them to one or more other places, and get a clear report of what happened, on a schedule and without writing code for each new job.

[![CI](https://github.com/Mrrabie1991/flowbridge/actions/workflows/ci.yml/badge.svg)](https://github.com/Mrrabie1991/flowbridge/actions)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![Coverage](https://img.shields.io/badge/coverage-93%25-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

> 🇮🇷 راهنمای فارسی: [README.fa.md](README.fa.md)

```text
 ┌──────────────┐    ┌───────────────────────────────┐    ┌──────────────────┐
 │ CSV / Excel  │    │ strip → rename → cast →        │    │ SQL (upsert)     │
 │ REST API     │──▶ │ validate → dedupe → join →     │──▶ │ CSV / Excel/JSON │
 │ SQL / Sheets │    │ compute → filter → aggregate   │    │ REST API / Sheets│
 └──────────────┘    └───────────────┬───────────────┘    └──────────────────┘
                                     │ rejected rows + reasons
                                     ▼
                     HTML / JSON report · rejects.csv · Telegram / Slack / e-mail
```

![Run report](docs/images/report.png)

## Why it exists

Most "move data from A to B" jobs look the same: an export from one system, some cleaning, a lookup, a few rules, and an import into another system. Writing a new script each time means the same bugs each time: a typo in a number stops the whole import, a duplicate row creates a duplicate invoice, nobody notices that last night's run failed.

FlowBridge turns each of those jobs into a short YAML file and handles the boring, important parts the same way every time:

* **Bad rows don't stop the run.** Each rejected row is set aside with the step and the reason (`email: invalid email`, `quantity: below minimum 1`) and saved to a CSV you can fix and re-import.
* **Re-running is safe.** The SQL sink can `upsert` by key, so running a job twice never duplicates data.
* **Failures are visible.** Every run produces an HTML report and can message you on Telegram, Slack or e-mail; one broken target doesn't hide the results of the others.
* **Config, not code.** New jobs are a YAML file; secrets come from environment variables; mistakes in the config are reported before anything is read or written.
* **Real-world input.** Handles BOMs, blank lines, `1,250.00`, Persian/Arabic digits (`۳`), mixed date formats and stray whitespace out of the box.

## Quick start

```bash
git clone https://github.com/Mrrabie1991/flowbridge.git
cd flowbridge
pip install -e .

cd examples/demo
flowbridge run orders_pipeline.yml      # messy CSV + Excel → SQLite + clean CSV
flowbridge run daily_summary.yml        # SQLite → aggregated Excel + JSON
open output/reports/latest.html         # (xdg-open on Linux)
```

Output of the first run:

```text
✅ shop-orders-sync: SUCCESS
Run 20261216-190319-d8a377 · 0.2s
Read: 182
Wrote 156 → reporting-db
Wrote 156 → accounting-csv
Rejected: 5
  • unit_price: not a number: 'N/A' (1)
  • order_date: not a date: '2026-13-45' (1)
  • quantity: below minimum 1 (1)
  • email: invalid email (1)
  • no match in 'customers' for customer_id='C999' (1)
```

The demo data ([`make_data.py`](examples/demo/make_data.py)) is deliberately messy: mixed-case statuses, two date formats, a test order, a duplicate export, a Persian digit, an unknown customer and a few impossible values.

## Configuration

A pipeline is one YAML file. This is the full demo, trimmed:

```yaml
name: shop-orders-sync

source:
  type: csv
  path: data/orders_export.csv

lookups:                       # extra sources used by `join`
  customers: {type: excel, path: data/customers.xlsx}

transforms:
  - strip: true
  - rename: {Order ID: order_id, Qty: quantity, Unit Price: unit_price, ...}
  - name: drop test orders
    filter: "not contains(note, 'test order')"
  - cast: {order_date: date, quantity: int, unit_price: float:2}
  - validate:
      quantity: {required: true, min: 1, max: 100}
      email: {email: true}
  - dedupe: {keys: [order_id], keep: last}
  - join: {with: customers, on: {customer_id: Customer ID}, fields: [City], how: inner}
  - compute:
      net: round(quantity * unit_price * (1 - discount_pct / 100), 2)

sinks:
  - {name: reporting-db, type: sql, url: "sqlite:///output/shop.db", table: orders,
     mode: upsert, key: order_id}
  - {name: accounting-csv, type: csv, path: output/orders_clean.csv}

report:
  output_dir: output/reports
  notify_on: issues            # always | failure | issues
  notify:
    - {type: telegram, bot_token: "${TELEGRAM_BOT_TOKEN}", chat_id: "${TELEGRAM_CHAT_ID}"}

schedule:
  at: ["08:00", "20:00"]
  weekdays: [sat, sun, mon, tue, wed, thu]
  timezone: Asia/Tehran
```

* Paths are relative to the YAML file.
* `${VAR}` and `${VAR:-default}` are replaced from the environment; a `.env` file next to the config is read automatically.
* `fail_on_rejects: true` turns any reject into a failed run, for jobs where every row must load.

### Sources and sinks

| Type | Source | Sink | Notes |
|---|:-:|:-:|---|
| `csv` | ✅ | ✅ | delimiter, encoding, `mode: overwrite \| append` |
| `json` | ✅ | ✅ | arrays, nested `records_path: data.items`, JSON Lines |
| `excel` | ✅ | ✅ | sheet by name/index; styled header; `replace_sheet` keeps other sheets |
| `sql` | ✅ | ✅ | any SQLAlchemy URL (SQLite, PostgreSQL, MySQL, SQL Server); query with `:params` or table; `append \| replace \| upsert`; auto-creates tables |
| `rest_api` | ✅ | ✅ | bearer/basic/header/query auth; retries with backoff and `Retry-After`; `page`, `offset` and `next`-link pagination; batched POST |
| `google_sheets` | ✅ | ✅ | service-account auth; `replace \| append` |
| `console` | | ✅ | prints a table, useful while writing a config |

### Transform steps

| Step | Example | What it does |
|---|---|---|
| `strip` | `strip: true` | trims and collapses whitespace; blank strings become null |
| `rename` | `rename: {Old: new}` | renames fields |
| `select` / `drop` | `select: [a, b]` | keep and order / remove fields |
| `defaults` | `defaults: {discount: 0}` | fills empty values |
| `map_values` | `map_values: {status: {PAID: paid}}` | case-insensitive value mapping |
| `cast` | `cast: {d: "date:%d/%m/%Y", n: int}` | `int`, `float[:places]`, `bool`, `str`, `date`, `datetime`; unconvertible rows are rejected |
| `compute` | `compute: {total: qty * price}` | new fields from expressions |
| `filter` | `filter: "amount > 0"` | keeps matching rows (not counted as rejects) |
| `validate` | `validate: {email: {email: true}}` | `required`, `regex`, `email`, `min`, `max`, `in`, `min_length`, `max_length`, `unique`, row-level `_expr` |
| `dedupe` | `dedupe: {keys: [id], keep: last}` | removes duplicates |
| `join` | `join: {with: customers, on: id}` | enriches from a lookup; `how: inner` rejects rows with no match |
| `sort` | `sort: [date, -amount]` | multi-key sort, nulls last |
| `limit` | `limit: 100` | first N rows |
| `aggregate` | `aggregate: {group_by: [city], metrics: {rev: sum(net)}}` | `count`, `count_distinct`, `sum`, `avg`, `min`, `max`, `first`, `last` |

Any step can have a `name:` that is shown in logs and reports.

### Expressions

`filter`, `compute` and `validate._expr` use a small, safe expression language. It looks like Python but runs on an allow-list, so a config file can never execute code.

```text
amount > 0 and lower(status) in ['paid', 'shipped']
round(qty * price * (1 - discount / 100), 2)
'VIP' if total > 1000 else coalesce(segment, 'Retail')
days_between(field('Order Date'), today()) <= 30
```

Functions: `lower upper strip title replace contains startswith endswith matches concat len int float str bool abs round min max floor ceil coalesce is_null date today now days_between field`. A missing field is `null`; arithmetic with `null` gives `null`; comparing `null` with `<`/`>` is false.

## Command line

```bash
flowbridge run pipeline.yml [--dry-run] [--report-dir DIR] [--no-notify] [--env-file FILE]
flowbridge validate pipeline.yml     # check config and connector options; touches no data
flowbridge schedule pipeline.yml --now
flowbridge plugins                   # list every available source, sink, step and notifier
flowbridge init new_pipeline.yml     # starter file
```

Global options: `--log-level DEBUG`, `--log-file logs/run.log` (rotating JSON lines), `--log-json`.

Exit codes: `0` success, `1` failed or partial run, `2` configuration error. This makes FlowBridge easy to drive from cron, systemd timers, Airflow or CI.

## Reports and notifications

Every run writes to `report.output_dir`:

* `run-<id>.html`: summary cards, per-step in/out/rejected/time, reject reasons, sample rejects, output preview. `latest.html` always points at the newest one.
* `run-<id>.json`: the same data, machine-readable.
* `run-<id>-rejects.csv`: every rejected row with `_step` and `_reason` columns.

Old runs are pruned (`keep_last: 30`).

Notifiers: `telegram` (message + HTML report as a file), `webhook` (Slack, Mattermost, Discord with `text_key: content`), `email` (SMTP with the HTML report as the body). A notifier failing is logged and never fails the run.

**Telegram setup:** create a bot with [@BotFather](https://t.me/BotFather), send it a message, read your chat id from `https://api.telegram.org/bot<TOKEN>/getUpdates`, then put both in `.env` (see [`examples/demo/.env.example`](examples/demo/.env.example)).

## Scheduling and deployment

```yaml
schedule:
  every: 15m                  # or 30s, 2h, 1d, 1h30m
# or
schedule:
  at: ["08:00", "20:00"]
  weekdays: [mon, tue, wed, thu, fri]
  timezone: Europe/Berlin
```

`flowbridge schedule` re-reads the YAML before each run, so edits apply without a restart. It stops cleanly on Ctrl+C / SIGTERM, and an error in one run is logged without stopping the scheduler.

**Docker:**

```bash
docker build -t flowbridge .
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/examples/demo:/pipelines" flowbridge run orders_pipeline.yml
docker compose up -d          # scheduler for the demo, restarts automatically
```

Prefer cron? `0 8 * * * cd /srv/jobs && flowbridge run orders.yml --log-file logs/orders.log`.

## Extending

A new connector is a class with an options model; a new step is a function. Register them and use them in YAML immediately. See [`examples/custom_plugin`](examples/custom_plugin).

```python
from flowbridge.connectors.base import Options, Source
from flowbridge.registry import register_source

class CrmOptions(Options):
    api_key: str
    since_days: int = 1

@register_source("my_crm")
class CrmSource(Source):
    Options = CrmOptions          # unknown or missing options → clear config error

    def read(self):
        yield from fetch_contacts(self.opts.api_key, self.opts.since_days)
```

## Project layout

```text
src/flowbridge/
  config.py          YAML loading, ${ENV} substitution, pydantic validation
  pipeline.py        runner: extract → transform → load, per-step stats, RunResult
  expressions.py     safe expression evaluator (AST allow-list)
  registry.py        plugin registries
  scheduler.py       interval / daily scheduler
  connectors/        csv, json, excel, sql, rest_api, google_sheets, console
  transforms/        the 15 built-in steps
  reporting/         HTML/JSON reports, Telegram/webhook/e-mail notifiers
tests/               92 tests, 93% coverage, no network needed
examples/            demo data and pipelines, API→Sheets, Sheets→CRM, custom plugin
```

## Development

```bash
make install   # editable install with pytest + ruff
make test      # pytest with coverage
make lint      # ruff check + format check
make demo      # run both demo pipelines
```

CI runs lint and tests on Python 3.10, 3.12 and 3.13, then builds the Docker image and dry-runs the demo inside it.

## License

MIT
