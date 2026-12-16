# Changelog

## 1.0.0 — 2026-12-16

First public release.

- Sources: CSV, JSON / JSON Lines, Excel, REST API (auth, retries, 3 pagination styles), SQL (any SQLAlchemy database), Google Sheets.
- Sinks: the same set plus a console preview. SQL supports `append`, `replace` and `upsert`.
- 15 transform steps, including `validate` with per-row reject reasons, `join` against lookup sources and `aggregate`.
- Safe expression language for filters and computed fields.
- HTML / JSON run reports, rejects CSV, Telegram / webhook / e-mail notifications.
- Built-in scheduler (`every` or daily `at` times, weekdays, time zone).
- Docker image, docker-compose, GitHub Actions CI.
