-- Historical schema v2 from 076d17ba235dba7bf3d535741e5383c8ef10121c.
-- The two migration ledger hashes cover the original SQL strings, without trailing line breaks.
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS order_intents (
    account_id TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    cloid TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    side TEXT NOT NULL,
    qty TEXT NOT NULL,
    price TEXT,
    order_type TEXT NOT NULL,
    reduce_only INTEGER NOT NULL,
    client_id TEXT,
    order_json TEXT NOT NULL,
    PRIMARY KEY (account_id, client_order_id)
);
CREATE INDEX IF NOT EXISTS idx_order_intents_account_cloid
    ON order_intents (account_id, cloid COLLATE NOCASE);
CREATE TABLE IF NOT EXISTS account_risk_settings (
    account_id TEXT PRIMARY KEY,
    max_order_notional TEXT,
    max_market_exposure TEXT,
    paused INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS native_order_attempts (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    intent TEXT NOT NULL,
    venue_order_id TEXT,
    rejection TEXT,
    created_at_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_native_attempts_pending
    ON native_order_attempts (account_id, sequence)
    WHERE venue_order_id IS NULL AND rejection IS NULL;
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS db_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    owner_epoch INTEGER NOT NULL DEFAULT 1,
    restored_requires_reconcile INTEGER NOT NULL DEFAULT 0,
    last_backup_ms INTEGER,
    last_backup_path TEXT
);
INSERT OR IGNORE INTO db_meta (id, owner_epoch, restored_requires_reconcile)
VALUES (1, 1, 0);
CREATE TABLE IF NOT EXISTS nuke_tasks (
    task_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    state TEXT NOT NULL,
    force_close_all INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    report_json TEXT
);
INSERT INTO schema_migrations VALUES (1, 'b5ccc99f255092c16cefc6da846b232e72ff1f499dd97d4c5e4309a07703b31a', 1700000000000);
INSERT INTO schema_migrations VALUES (2, '2ea4779affc7acb01b1478006a1bba449d167957a20078bb56bdd41967bf1269', 1700000000000);
COMMIT;
