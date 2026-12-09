CREATE TABLE IF NOT EXISTS {t} (
    idem_key     TEXT        PRIMARY KEY,
    fingerprint  TEXT        NOT NULL DEFAULT '',
    status       TEXT        NOT NULL,
    token        TEXT,
    response     BYTEA,
    version      BIGINT      NOT NULL DEFAULT 1,
    locked_until TIMESTAMPTZ,
    expires_at   TIMESTAMPTZ NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS {n}_expires_idx ON {t} (expires_at)
