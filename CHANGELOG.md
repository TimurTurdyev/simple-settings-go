# Changelog

## Unreleased

Initial release of Simple Settings for Go.

- Read typed settings from PostgreSQL, MySQL 8 or SQLite using an existing database pool.
- Load fields together with `LoadMany`. Save or reset them in one transaction with `Apply`.
- Detect stale edits per key and keep versions across resets.
- Cache groups in memory with a byte budget, idle expiry and a maximum age.
