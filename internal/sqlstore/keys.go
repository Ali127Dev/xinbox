package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Ali127Dev/xinbox/idempotency"
)

// Keys implements idempotency.Store on top of a Dialect.
type Keys struct {
	DB    *sql.DB
	Table string
	D     Dialect
}

// NewKeys builds a Keys store. Only WithTable applies (default
// "idempotency_keys"). It panics if db is nil.
func NewKeys(db *sql.DB, d Dialect, opts []Option) *Keys {
	if db == nil {
		panic("xinbox: nil *sql.DB")
	}
	cfg := Config{Table: "idempotency_keys"}
	for _, o := range opts {
		o(&cfg)
	}
	return &Keys{DB: db, Table: cfg.Table, D: d}
}

// Q expands a statement for the keys table.
func (k *Keys) Q(s string) string { return k.D.Expand(k.Table, s) }

// Acquire implements idempotency.Store.
func (k *Keys) Acquire(ctx context.Context, key, fingerprint string, lock, ttl time.Duration) (idempotency.Record, bool, error) {
	ins := k.Q(`INSERT INTO {t} (idem_key, fingerprint, status, token, version, locked_until, expires_at, created_at)
		VALUES (?, ?, 'in_progress', ?, 1, {now} + {dur}, {now} + {dur}, {now})` +
		strings.ReplaceAll(k.D.InsertIgnore, "{pk}", "idem_key"))
	takeover := k.Q(`UPDATE {t} SET fingerprint = ?, status = 'in_progress', token = ?, response = NULL,
		version = version + 1, locked_until = {now} + {dur}, expires_at = {now} + {dur}, created_at = {now},
		completed_at = NULL
		WHERE idem_key = ? AND (expires_at < {now}
		   OR (status = 'in_progress' AND locked_until < {now} AND fingerprint = ?))`)
	sel := k.Q(`SELECT fingerprint, status, response, ` + k.D.micros("created_at") + `, ` +
		k.D.micros("expires_at") + ` FROM {t} WHERE idem_key = ?`)

	owner := k.Q(`SELECT token FROM {t} WHERE idem_key = ?`)

	// The row can disappear between the statements (cleanup), so retry.
	for range 3 {
		token := idempotency.NewToken()
		acquired := idempotency.Record{Key: key, Fingerprint: fingerprint, Status: idempotency.StatusInProgress,
			Token: token, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(ttl)}

		n, err := affected(k.DB.ExecContext(ctx, ins, key, fingerprint, token, k.D.IntervalArg(lock), k.D.IntervalArg(ttl)))
		if err != nil {
			return idempotency.Record{}, false, err
		}
		if n == 1 && k.D.AmbiguousUpsert {
			// With clientFoundRows, a skipped duplicate also reports 1 row.
			var got sql.NullString
			if err := k.DB.QueryRowContext(ctx, owner, key).Scan(&got); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return idempotency.Record{}, false, err
			}
			if got.String != token {
				n = 0
			}
		}
		if n == 1 {
			return acquired, true, nil
		}
		n, err = affected(k.DB.ExecContext(ctx, takeover, fingerprint, token, k.D.IntervalArg(lock),
			k.D.IntervalArg(ttl), key, fingerprint))
		if err != nil {
			return idempotency.Record{}, false, err
		}
		if n == 1 {
			return acquired, true, nil
		}
		var (
			rec              idempotency.Record
			status           string
			created, expires int64
		)
		err = k.DB.QueryRowContext(ctx, sel, key).Scan(&rec.Fingerprint, &status, &rec.Response, &created, &expires)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return idempotency.Record{}, false, err
		}
		rec.Key, rec.Status = key, idempotency.Status(status)
		rec.CreatedAt, rec.ExpiresAt = time.UnixMicro(created), time.UnixMicro(expires)
		return rec, false, nil
	}
	return idempotency.Record{}, false, fmt.Errorf("idempotency: key %q changed concurrently, try again", key)
}

// Extend implements idempotency.Store.
func (k *Keys) Extend(ctx context.Context, key, token string, lock time.Duration) error {
	return lockLost(affected(k.DB.ExecContext(ctx, k.Q(`UPDATE {t} SET locked_until = {now} + {dur},
		version = version + 1 WHERE idem_key = ? AND token = ? AND status = 'in_progress'`),
		k.D.IntervalArg(lock), key, token)))
}

// Complete implements idempotency.Store.
func (k *Keys) Complete(ctx context.Context, key, token string, response []byte, ttl time.Duration) error {
	if response == nil {
		response = []byte{}
	}
	return lockLost(affected(k.DB.ExecContext(ctx, k.Q(`UPDATE {t} SET status = 'completed', response = ?,
		token = NULL, locked_until = NULL, completed_at = {now}, expires_at = {now} + {dur}, version = version + 1
		WHERE idem_key = ? AND token = ? AND status = 'in_progress'`),
		response, k.D.IntervalArg(ttl), key, token)))
}

// Release implements idempotency.Store.
func (k *Keys) Release(ctx context.Context, key, token string) error {
	_, err := k.DB.ExecContext(ctx, k.Q(`DELETE FROM {t} WHERE idem_key = ? AND token = ? AND status = 'in_progress'`),
		key, token)
	return err
}

// Cleanup deletes expired records in batches.
func (k *Keys) Cleanup(ctx context.Context) (int64, error) {
	return deleteAll(ctx, k.DB, k.Q(k.D.deleteLimit("idem_key", "expires_at < {now}")))
}

// Migrate creates the table and indexes if they do not exist.
func (k *Keys) Migrate(ctx context.Context) error { return migrate(ctx, k.DB, k.SchemaSQL()) }

// SchemaSQL returns the DDL for the configured table.
func (k *Keys) SchemaSQL() string { return k.Q(k.D.IdempotencySchema) }

func affected(res sql.Result, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func lockLost(n int64, err error) error {
	if err != nil {
		return err
	}
	if n != 1 {
		return idempotency.ErrLockLost
	}
	return nil
}
