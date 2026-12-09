// Package sqlstore holds the dialect-independent SQL implementation shared by
// the postgres, mysql and sqlite packages: the inbox store and the
// idempotency-key store.
package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Ali127Dev/xinbox"
)

// Dialect captures the SQL differences between databases. In every SQL string,
// {t} expands to the table name, {n} to its unqualified name, {now} to Now and
// {dur} to Interval; "?" placeholders are rewritten by Rebind.
type Dialect struct {
	Rebind      func(string) string
	Now         string                  // current timestamp expression
	Interval    string                  // duration expression with exactly one placeholder
	IntervalArg func(time.Duration) any // value bound to Interval
	// Micros converts the timestamp expression {x} to unix microseconds.
	Micros string
	// SecondsSince is the seconds elapsed since the timestamp expression {x}.
	SecondsSince string
	// DeleteLimit deletes up to BatchLimit rows matching {cond}; {pk} is the
	// table's primary key column.
	DeleteLimit string
	// InsertIgnore is the INSERT suffix that skips rows whose {pk} exists.
	InsertIgnore string
	// AmbiguousUpsert is true when an InsertIgnore that skipped a row may
	// still report one affected row (MySQL with clientFoundRows=true), so
	// callers that need to know must check who owns the row.
	AmbiguousUpsert bool
	// ForUpdate is the SELECT suffix that locks the selected row. Empty means
	// the database locks by writing (SQLite: one writer at a time).
	ForUpdate string
	// TxOptions are used for every transaction the store opens.
	TxOptions *sql.TxOptions
	// Notify is an optional statement with one placeholder (channel), run after Insert.
	Notify string
	// Schema and IdempotencySchema are DDL, statements separated by ";".
	Schema            string
	IdempotencySchema string
}

// BatchLimit bounds the rows touched by one statement (inserts, updates, deletes).
const BatchLimit = 1000

// maxErrorLen bounds the last_error column.
const maxErrorLen = 2000

var ident = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// ValidTable panics unless name is a plain or schema-qualified identifier,
// because the name is spliced into SQL.
func ValidTable(name string) {
	if !ident.MatchString(name) {
		panic("xinbox: invalid table name " + strconv.Quote(name))
	}
}

// Expand expands {t} {n} {now} {dur} for table and rebinds placeholders.
func (d Dialect) Expand(table, s string) string {
	name := table[strings.LastIndexByte(table, '.')+1:]
	return d.Rebind(strings.NewReplacer(
		"{t}", table, "{n}", name, "{now}", d.Now, "{dur}", d.Interval,
	).Replace(s))
}

func (d Dialect) micros(col string) string { return strings.ReplaceAll(d.Micros, "{x}", col) }

// Config is the inbox store configuration.
type Config struct {
	Table          string
	Ordered        bool
	MaxAttempts    int
	DiscardPayload bool
	Channel        string // notification channel (Dialect.Notify), empty = off
}

// Option configures a Base.
type Option func(*Config)

// WithTable sets the table name. It panics on anything but a plain or
// schema-qualified identifier.
func WithTable(name string) Option {
	ValidTable(name)
	return func(c *Config) { c.Table = name }
}

// WithOrdering enables strict per-key ordering.
func WithOrdering() Option { return func(c *Config) { c.Ordered = true } }

// WithMaxAttempts sets the default attempt limit for new messages. Values < 1 are ignored.
func WithMaxAttempts(n int) Option {
	return func(c *Config) {
		if n > 0 {
			c.MaxAttempts = n
		}
	}
}

// WithDiscardPayload empties payload and headers once a message is processed.
func WithDiscardPayload() Option { return func(c *Config) { c.DiscardPayload = true } }

// WithNotify makes Insert also send a notification on channel.
func WithNotify(channel string) Option { return func(c *Config) { c.Channel = channel } }

// Base implements the inbox store on top of a Dialect.
type Base struct {
	DB  *sql.DB
	Cfg Config
	D   Dialect
}

// New builds a Base. It panics if db is nil.
func New(db *sql.DB, d Dialect, opts []Option) *Base {
	if db == nil {
		panic("xinbox: nil *sql.DB")
	}
	b := &Base{DB: db, Cfg: Config{Table: "inbox", MaxAttempts: 10}, D: d}
	for _, o := range opts {
		o(&b.Cfg)
	}
	if b.Cfg.Channel != "" && d.Notify == "" {
		panic("xinbox: notifications are not supported by this database")
	}
	return b
}

// Q expands a statement for the inbox table.
func (b *Base) Q(s string) string { return b.D.Expand(b.Cfg.Table, s) }

// Cols is the column list returned by claims, matching Scan.
func (b *Base) Cols() string {
	return "seq, id, topic, partition_key, message_type, payload, headers, attempts, max_attempts, " +
		b.D.micros("received_at")
}

// Filter is the WHERE condition selecting claimable rows (table alias o).
func (b *Base) Filter() string {
	f := `((o.status = 'pending' AND o.available_at <= {now})
	   OR (o.status = 'processing' AND o.locked_until < {now} AND o.attempts < o.max_attempts))`
	if b.Cfg.Ordered {
		f += ` AND (o.partition_key = '' OR NOT EXISTS (
		SELECT 1 FROM {t} p WHERE p.partition_key = o.partition_key AND p.seq < o.seq
		AND p.status IN ('pending', 'processing')))`
	}
	return f
}

// Scan reads Cols rows sorted by seq.
func Scan(rows *sql.Rows) ([]xinbox.Message, error) {
	defer rows.Close()
	type row struct {
		seq int64
		m   xinbox.Message
	}
	var out []row
	for rows.Next() {
		var (
			r        row
			headers  sql.NullString
			received int64
		)
		if err := rows.Scan(&r.seq, &r.m.ID, &r.m.Topic, &r.m.Key, &r.m.Type, &r.m.Payload,
			&headers, &r.m.Attempts, &r.m.MaxAttempts, &received); err != nil {
			return nil, err
		}
		if headers.Valid && headers.String != "" {
			if err := json.Unmarshal([]byte(headers.String), &r.m.Headers); err != nil {
				return nil, fmt.Errorf("decode headers of %s: %w", r.m.ID, err)
			}
		}
		if r.m.Payload == nil {
			r.m.Payload = []byte{}
		}
		r.m.ReceivedAt = time.UnixMicro(received)
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b row) int { return cmp.Compare(a.seq, b.seq) })
	msgs := make([]xinbox.Message, len(out))
	for i, r := range out {
		msgs[i] = r.m
	}
	return msgs, nil
}

// Placeholders returns "?, ?, ..." with n entries.
func Placeholders(n int) string { return strings.TrimSuffix(strings.Repeat("?, ", n), ", ") }

const insertCols = "INSERT INTO {t} (id, topic, partition_key, message_type, payload, headers, max_attempts, available_at, received_at) VALUES "

const insertRow = "(?, ?, ?, ?, ?, ?, ?, {now} + {dur}, {now})"

func (b *Base) ignore() string { return strings.ReplaceAll(b.D.InsertIgnore, "{pk}", "id") }

// Insert stores msgs through ex, skipping IDs that already exist, and returns
// how many rows were inserted.
func (b *Base) Insert(ctx context.Context, ex xinbox.Execer, msgs ...xinbox.Message) (int64, error) {
	if ex == nil {
		return 0, errors.New("xinbox: insert: nil Execer")
	}
	var total int64
	for start := 0; start < len(msgs); start += BatchLimit {
		part := msgs[start:min(start+BatchLimit, len(msgs))]
		var sb strings.Builder
		sb.WriteString(insertCols)
		args := make([]any, 0, len(part)*8)
		for i, m := range part {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(insertRow)
			row, err := b.insertArgs(m)
			if err != nil {
				return total, err
			}
			args = append(args, row...)
		}
		sb.WriteString(b.ignore())
		res, err := ex.ExecContext(ctx, b.Q(sb.String()), args...)
		if err != nil {
			return total, fmt.Errorf("xinbox: insert: %w", err)
		}
		if res != nil {
			if n, err := res.RowsAffected(); err == nil {
				total += n
			}
		}
	}
	if b.Cfg.Channel != "" && total > 0 {
		if _, err := ex.ExecContext(ctx, b.Q(b.D.Notify), b.Cfg.Channel); err != nil {
			return total, fmt.Errorf("xinbox: notify: %w", err)
		}
	}
	return total, nil
}

// insertArgs returns the 8 bound values of one inserted row.
func (b *Base) insertArgs(m xinbox.Message) ([]any, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	if m.MaxAttempts <= 0 {
		m.MaxAttempts = b.Cfg.MaxAttempts
	}
	var headers sql.NullString
	if len(m.Headers) > 0 {
		h, err := json.Marshal(m.Headers)
		if err != nil {
			return nil, fmt.Errorf("xinbox: insert: encode headers of %s: %w", m.ID, err)
		}
		headers = sql.NullString{String: string(h), Valid: true}
	}
	var delay time.Duration
	if !m.AvailableAt.IsZero() {
		delay = max(time.Until(m.AvailableAt), 0)
	}
	return []any{m.ID, m.Topic, m.Key, m.Type, m.Payload, headers, m.MaxAttempts, b.D.IntervalArg(delay)}, nil
}

// processedSet is the SET clause that marks a row processed.
func (b *Base) processedSet() string {
	s := `status = 'processed', processed_at = {now}, locked_by = NULL, locked_until = NULL, last_error = NULL`
	if b.Cfg.DiscardPayload {
		s += `, payload = '', headers = NULL`
	}
	return s
}

func (b *Base) begin(ctx context.Context) (*sql.Tx, error) { return b.DB.BeginTx(ctx, b.D.TxOptions) }

// Complete runs fn in a transaction that also marks the message processed, if
// owner still holds the lease. The row stays locked while fn runs, so no other
// worker can claim the message even if the lease expires meanwhile.
func (b *Base) Complete(ctx context.Context, owner, id string, fn xinbox.TxFunc) (err error) {
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	if b.D.ForUpdate != "" {
		var one int
		err = tx.QueryRowContext(ctx, b.Q(`SELECT 1 FROM {t} WHERE id = ? AND locked_by = ?
			AND status = 'processing'`+b.D.ForUpdate), id, owner).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return xinbox.ErrLeaseLost
		}
		if err != nil {
			return err
		}
	} else if err = expectOne(tx.ExecContext(ctx, b.Q(`UPDATE {t} SET locked_by = locked_by
		WHERE id = ? AND locked_by = ? AND status = 'processing'`), id, owner)); err != nil {
		return err
	}

	if err = fn(ctx, tx); err != nil {
		return err
	}
	if err = expectOne(tx.ExecContext(ctx, b.Q(`UPDATE {t} SET `+b.processedSet()+`
		WHERE id = ? AND locked_by = ? AND status = 'processing'`), id, owner)); err != nil {
		return err
	}
	return tx.Commit()
}

// expectOne turns "no row matched" into ErrLeaseLost.
func expectOne(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return xinbox.ErrLeaseLost
	}
	return nil
}

// Process implements xinbox.DirectStore.
func (b *Base) Process(ctx context.Context, m xinbox.Message, fn xinbox.TxFunc) (out xinbox.Outcome, attempt, maxAttempts int, err error) {
	args, err := b.insertArgs(m)
	if err != nil {
		return 0, 0, 0, err
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// Inserting first takes the write lock (SQLite) or waits for a concurrent
	// transaction holding the same ID (PostgreSQL, MySQL), so two deliveries
	// of one message are serialized here.
	if _, err = tx.ExecContext(ctx, b.Q(insertCols+insertRow+b.ignore()), args...); err != nil {
		return 0, 0, 0, err
	}
	var (
		status   string
		attempts int
		leased   int
	)
	err = tx.QueryRowContext(ctx, b.Q(`SELECT status, attempts, max_attempts,
		CASE WHEN status = 'processing' AND locked_until > {now} THEN 1 ELSE 0 END
		FROM {t} WHERE id = ?`+b.D.ForUpdate), m.ID).Scan(&status, &attempts, &maxAttempts, &leased)
	if err != nil {
		return 0, 0, 0, err
	}
	switch {
	case xinbox.Status(status) == xinbox.StatusProcessed:
		return xinbox.OutcomeDuplicate, attempts, maxAttempts, nil
	case xinbox.Status(status) == xinbox.StatusDead:
		return xinbox.OutcomeDead, attempts, maxAttempts, nil
	case leased == 1:
		return 0, attempts, maxAttempts, xinbox.ErrBusy
	}
	attempt = attempts + 1
	if err = fn(ctx, tx); err != nil {
		return xinbox.OutcomeRetry, attempt, maxAttempts, err
	}
	if _, err = tx.ExecContext(ctx, b.Q(`UPDATE {t} SET `+b.processedSet()+`, attempts = ? WHERE id = ?`),
		attempt, m.ID); err != nil {
		return 0, attempt, maxAttempts, err
	}
	if err = tx.Commit(); err != nil {
		return 0, attempt, maxAttempts, err
	}
	committed = true
	return xinbox.OutcomeProcessed, attempt, maxAttempts, nil
}

// RecordFailure implements xinbox.DirectStore.
func (b *Base) RecordFailure(ctx context.Context, m xinbox.Message, f xinbox.Failure) (err error) {
	args, err := b.insertArgs(m)
	if err != nil {
		return err
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if _, err = tx.ExecContext(ctx, b.Q(insertCols+insertRow+b.ignore()), args...); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, b.Q(`UPDATE {t} SET status = ?, attempts = ?, last_error = ?,
		available_at = {now} + {dur}, locked_by = NULL, locked_until = NULL
		WHERE id = ? AND (status = 'pending' OR (status = 'processing' AND locked_until < {now}))`),
		string(failStatus(f)), max(f.Attempts, 0), SanitizeError(f.Error), b.D.IntervalArg(max(f.Delay, 0)), m.ID); err != nil {
		return err
	}
	return tx.Commit()
}

func failStatus(f xinbox.Failure) xinbox.Status {
	if f.Dead {
		return xinbox.StatusDead
	}
	return xinbox.StatusPending
}

// MarkFailed records a failed attempt if owner still holds the lease.
func (b *Base) MarkFailed(ctx context.Context, owner string, f xinbox.Failure) error {
	_, err := b.DB.ExecContext(ctx, b.Q(`UPDATE {t} SET status = ?, attempts = ?, last_error = ?,
		available_at = {now} + {dur}, locked_by = NULL, locked_until = NULL
		WHERE id = ? AND locked_by = ? AND status = 'processing'`),
		string(failStatus(f)), max(f.Attempts, 0), SanitizeError(f.Error), b.D.IntervalArg(max(f.Delay, 0)), f.ID, owner)
	return err
}

// SanitizeError makes an arbitrary error message safe for a text column: valid
// UTF-8 (PostgreSQL rejects anything else), no NUL bytes (PostgreSQL TEXT cannot
// hold them), at most maxErrorLen bytes, never cut inside a character.
func SanitizeError(s string) string {
	s = strings.ToValidUTF8(s, "�")
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) > maxErrorLen {
		n := maxErrorLen
		for n > 0 && !utf8.RuneStart(s[n]) {
			n--
		}
		s = s[:n]
	}
	return s
}

// deleteLimit expands Dialect.DeleteLimit.
func (d Dialect) deleteLimit(pk, cond string) string {
	return strings.NewReplacer("{pk}", pk, "{cond}", cond).Replace(d.DeleteLimit)
}

// deleteAll runs a DeleteLimit statement until it deletes less than a batch.
func deleteAll(ctx context.Context, db *sql.DB, q string, args ...any) (int64, error) {
	var total int64
	for {
		res, err := db.ExecContext(ctx, q, args...)
		if err != nil {
			return total, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return total, err
		}
		total += n
		if n < BatchLimit {
			return total, nil
		}
	}
}

// Cleanup dead-letters expired leases on exhausted messages and deletes
// processed rows older than retention (if > 0).
func (b *Base) Cleanup(ctx context.Context, retention time.Duration) (int64, error) {
	if _, err := b.DB.ExecContext(ctx, b.Q(`UPDATE {t} SET status = 'dead',
		last_error = 'lease expired after max attempts', locked_by = NULL, locked_until = NULL
		WHERE status = 'processing' AND locked_until < {now} AND attempts >= max_attempts`)); err != nil {
		return 0, err
	}
	if retention <= 0 {
		return 0, nil
	}
	q := b.Q(b.D.deleteLimit("seq", "status = 'processed' AND processed_at < {now} - {dur}"))
	return deleteAll(ctx, b.DB, q, b.D.IntervalArg(retention))
}

// Requeue moves dead messages back to pending with a fresh attempt budget.
// With no ids, every dead message is requeued.
func (b *Base) Requeue(ctx context.Context, ids ...string) (int64, error) {
	q := `UPDATE {t} SET status = 'pending', attempts = 0, last_error = NULL, available_at = {now} WHERE status = 'dead'`
	if len(ids) == 0 {
		res, err := b.DB.ExecContext(ctx, b.Q(q))
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	var total int64
	for start := 0; start < len(ids); start += BatchLimit {
		part := ids[start:min(start+BatchLimit, len(ids))]
		res, err := b.DB.ExecContext(ctx, b.Q(q+` AND id IN (`+Placeholders(len(part))+`)`), toAny(part)...)
		if err != nil {
			return total, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// Stats returns backlog counters, cheap enough to scrape as metrics: it only
// touches unfinished and dead rows, never the processed de-duplication records.
func (b *Base) Stats(ctx context.Context) (xinbox.Stats, error) {
	var s xinbox.Stats
	lag := strings.ReplaceAll(b.D.SecondsSince, "{x}",
		"MIN(CASE WHEN status = 'pending' AND available_at <= {now} THEN available_at END)")
	rows, err := b.DB.QueryContext(ctx, b.Q(`SELECT status, COUNT(*), `+lag+` FROM {t}
		WHERE status IN ('pending', 'processing', 'dead') GROUP BY status`))
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			st  string
			n   int64
			age sql.NullFloat64
		)
		if err := rows.Scan(&st, &n, &age); err != nil {
			return s, err
		}
		switch xinbox.Status(st) {
		case xinbox.StatusPending:
			s.Pending = n
			if age.Valid && age.Float64 > 0 {
				s.OldestPending = time.Duration(age.Float64 * float64(time.Second))
			}
		case xinbox.StatusProcessing:
			s.Processing = n
		case xinbox.StatusDead:
			s.Dead = n
		}
	}
	return s, rows.Err()
}

// Lookup returns the status of the message with id, and false if it is not in
// the inbox (never received, or deleted by retention).
func (b *Base) Lookup(ctx context.Context, id string) (xinbox.Status, bool, error) {
	var st string
	err := b.DB.QueryRowContext(ctx, b.Q(`SELECT status FROM {t} WHERE id = ?`), id).Scan(&st)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return xinbox.Status(st), true, nil
}

// Migrate creates the table and indexes if they do not exist.
func (b *Base) Migrate(ctx context.Context) error { return migrate(ctx, b.DB, b.SchemaSQL()) }

// SchemaSQL returns the DDL for the configured table.
func (b *Base) SchemaSQL() string { return b.Q(b.D.Schema) }

func migrate(ctx context.Context, db *sql.DB, ddl string) error {
	for stmt := range strings.SplitSeq(ddl, ";") {
		if stmt = strings.TrimSpace(stmt); stmt == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("xinbox: migrate: %w", err)
		}
	}
	return nil
}

func toAny[T any](s []T) []any {
	out := make([]any, len(s))
	for i, v := range s {
		out[i] = v
	}
	return out
}
