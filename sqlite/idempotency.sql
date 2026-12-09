CREATE TABLE IF NOT EXISTS {t} (
    idem_key     TEXT    PRIMARY KEY,
    fingerprint  TEXT    NOT NULL DEFAULT '',
    status       TEXT    NOT NULL,
    token        TEXT,
    response     BLOB,
    version      INTEGER NOT NULL DEFAULT 1,
    locked_until INTEGER,
    expires_at   INTEGER NOT NULL,
    created_at   INTEGER NOT NULL,
    completed_at INTEGER
);
CREATE INDEX IF NOT EXISTS {n}_expires_idx ON {t} (expires_at)
