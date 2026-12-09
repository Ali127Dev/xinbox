CREATE TABLE IF NOT EXISTS {t} (
    idem_key     VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    fingerprint  VARCHAR(255) NOT NULL DEFAULT '',
    status       VARCHAR(16)  NOT NULL,
    token        VARCHAR(64)  NULL,
    response     LONGBLOB     NULL,
    version      BIGINT       NOT NULL DEFAULT 1,
    locked_until DATETIME(6)  NULL,
    expires_at   DATETIME(6)  NOT NULL,
    created_at   DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
    completed_at DATETIME(6)  NULL,
    KEY {n}_expires_idx (expires_at)
) ENGINE = InnoDB
