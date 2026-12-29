package repository

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type logPoolMetrics struct {
	beginTx  int
	commit   int
	rollback int
	exec     int
	query    int
	dml      int
	sqls     []string
}

func (m logPoolMetrics) commands() int {
	return m.beginTx + m.commit + m.rollback + m.exec + m.query
}

// logCountingPool wraps database/sql *sql.DB and *sql.Tx at GORM's ConnPool
// boundary so tests can count transaction lifecycle calls and executed SQL.
type logCountingPool struct {
	db      *sql.DB
	mu      sync.Mutex
	metrics logPoolMetrics
}

func newLogCountingPool(db *sql.DB) *logCountingPool {
	return &logCountingPool{db: db}
}

func (p *logCountingPool) observe(kind, query string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch kind {
	case "begin_tx":
		p.metrics.beginTx++
	case "commit":
		p.metrics.commit++
	case "rollback":
		p.metrics.rollback++
	case "exec", "query":
		if kind == "exec" {
			p.metrics.exec++
		} else {
			p.metrics.query++
		}
		p.metrics.sqls = append(p.metrics.sqls, query)
		upper := strings.ToUpper(strings.TrimSpace(query))
		if strings.HasPrefix(upper, "INSERT") || strings.HasPrefix(upper, "UPDATE") || strings.HasPrefix(upper, "DELETE") {
			p.metrics.dml++
		}
	}
}

func (p *logCountingPool) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.metrics = logPoolMetrics{}
}

func (p *logCountingPool) snapshot() logPoolMetrics {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := p.metrics
	m.sqls = append([]string(nil), p.metrics.sqls...)
	return m
}

func (p *logCountingPool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return p.db.PrepareContext(ctx, query)
}

func (p *logCountingPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	p.observe("exec", query)
	return p.db.ExecContext(ctx, query, args...)
}

func (p *logCountingPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	p.observe("query", query)
	return p.db.QueryContext(ctx, query, args...)
}

func (p *logCountingPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	p.observe("query", query)
	return p.db.QueryRowContext(ctx, query, args...)
}

func (p *logCountingPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	p.observe("begin_tx", "")
	return &logCountingTx{tx: tx, pool: p}, nil
}

func (p *logCountingPool) GetDBConn() (*sql.DB, error) {
	return p.db, nil
}

type logCountingTx struct {
	tx   *sql.Tx
	pool *logCountingPool
}

func (t *logCountingTx) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return t.tx.PrepareContext(ctx, query)
}

func (t *logCountingTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	t.pool.observe("exec", query)
	return t.tx.ExecContext(ctx, query, args...)
}

func (t *logCountingTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	t.pool.observe("query", query)
	return t.tx.QueryContext(ctx, query, args...)
}

func (t *logCountingTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	t.pool.observe("query", query)
	return t.tx.QueryRowContext(ctx, query, args...)
}

func (t *logCountingTx) StmtContext(ctx context.Context, stmt *sql.Stmt) *sql.Stmt {
	return t.tx.StmtContext(ctx, stmt)
}

func (t *logCountingTx) Commit() error {
	t.pool.observe("commit", "")
	return t.tx.Commit()
}

func (t *logCountingTx) Rollback() error {
	t.pool.observe("rollback", "")
	return t.tx.Rollback()
}

func openCountingLogRepo(t *testing.T) (*Repository, *logCountingPool, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "logs.db")
	dsn := dbPath + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	rawDB, err := sql.Open(sqlite.DriverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	rawDB.SetMaxOpenConns(1)
	rawDB.SetMaxIdleConns(1)
	pool := newLogCountingPool(rawDB)
	db, err := gorm.Open(sqlite.Dialector{DSN: dsn, Conn: pool}, &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	if err := migrateSQLite(db, []any{&Log{}}); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	repo := &Repository{db: db}
	t.Cleanup(func() { _ = repo.Close() })
	return repo, pool, dbPath
}

func readStoredLog(t *testing.T, repo *Repository, id string) Log {
	t.Helper()
	var item Log
	if err := repo.db.WithContext(context.Background()).Where("id = ?", id).Take(&item).Error; err != nil {
		t.Fatalf("read log %q: %v", id, err)
	}
	return item
}

func TestSaveLogPersistsAndReadsBack(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 8, 30, 0, 0, time.UTC)
	item := Log{
		ID:      "log-save-1",
		Time:    now,
		Summary: "保存日志",
		Detail: map[string]any{
			"status":      "success",
			"model":       "demo-model",
			"duration_ms": int64(125),
			"message":     "ok",
		},
	}
	if err := repo.SaveLog(ctx, item); err != nil {
		t.Fatalf("SaveLog: %v", err)
	}

	got := readStoredLog(t, repo, item.ID)
	if got.ID != item.ID || !got.Time.Equal(now) || got.Summary != item.Summary {
		t.Fatalf("stored log = %+v, want ID/Time/Summary from %+v", got, item)
	}
	if got.Status != "success" || got.Model != "demo-model" || got.DurationMS != 125 {
		t.Fatalf("stored derived columns = status %q model %q duration %v", got.Status, got.Model, got.DurationMS)
	}
	wantDetail := map[string]any{
		"status":      "success",
		"model":       "demo-model",
		"duration_ms": float64(125),
		"message":     "ok",
	}
	if !reflect.DeepEqual(got.Detail, wantDetail) {
		t.Fatalf("stored detail = %#v, want %#v", got.Detail, wantDetail)
	}
}

func TestSaveLogDuplicateIDReturnsError(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	item := Log{
		ID:      "log-duplicate",
		Time:    time.Date(2026, 12, 29, 8, 31, 0, 0, time.UTC),
		Summary: "first",
		Detail:  map[string]any{"status": "success"},
	}
	if err := repo.SaveLog(ctx, item); err != nil {
		t.Fatalf("first SaveLog: %v", err)
	}
	item.Summary = "second"
	if err := repo.SaveLog(ctx, item); err == nil {
		t.Fatal("SaveLog duplicate id: expected a non-nil error")
	}
	if got := readStoredLog(t, repo, item.ID); got.Summary != "first" {
		t.Fatalf("duplicate insert changed summary to %q", got.Summary)
	}
}

func TestUpdateLogUpdatesFieldsAndDetail(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 8, 32, 0, 0, time.UTC)
	item := Log{
		ID:      "log-update-1",
		Time:    now,
		Summary: "进行中",
		Detail: map[string]any{
			"status":      "running",
			"model":       "old-model",
			"duration_ms": float64(1),
			"attempt":     float64(1),
		},
	}
	if err := repo.SaveLog(ctx, item); err != nil {
		t.Fatalf("SaveLog: %v", err)
	}

	newDetail := map[string]any{
		"status":      "success",
		"model":       "new-model",
		"duration_ms": float64(250.25),
		"result":      "done",
		"meta":        map[string]any{"attempt": float64(2)},
	}
	if err := repo.UpdateLog(ctx, item.ID, "已完成", newDetail); err != nil {
		t.Fatalf("UpdateLog: %v", err)
	}

	got := readStoredLog(t, repo, item.ID)
	if got.Summary != "已完成" || got.Status != "success" || got.Model != "new-model" || got.DurationMS != 250.25 {
		t.Fatalf("updated log = %+v", got)
	}
	if !got.Time.Equal(now) {
		t.Fatalf("UpdateLog changed Time: got %v want %v", got.Time, now)
	}
	if !reflect.DeepEqual(got.Detail, newDetail) {
		t.Fatalf("updated detail = %#v, want %#v", got.Detail, newDetail)
	}
}

func TestUpdateLogMissingRowReturnsErrNotFound(t *testing.T) {
	repo := openTestRepo(t)
	err := repo.UpdateLog(context.Background(), "missing-log", "ignored", map[string]any{"status": "success"})
	if err != ErrNotFound {
		t.Fatalf("UpdateLog missing row err = %v, want ErrNotFound", err)
	}
}

func TestLogWritesRejectNonJSONSerializableDetail(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
	}{
		{name: "channel", value: make(chan int)},
		{name: "func", value: func() {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := openTestRepo(t)
			ctx := context.Background()
			now := time.Date(2026, 12, 29, 8, 34, 0, 0, time.UTC)

			badSaveID := "log-bad-save-" + tc.name
			err := repo.SaveLog(ctx, Log{
				ID:      badSaveID,
				Time:    now,
				Summary: "bad save",
				Detail:  map[string]any{"status": "success", "bad": tc.value},
			})
			if err == nil {
				t.Fatal("SaveLog with non-JSON-serializable detail returned nil error")
			}
			var count int64
			if err := repo.db.WithContext(ctx).Model(&Log{}).Where("id = ?", badSaveID).Count(&count).Error; err != nil {
				t.Fatalf("count rejected SaveLog row: %v", err)
			}
			if count != 0 {
				t.Fatalf("SaveLog wrote %d row(s) despite serializer error", count)
			}

			originalDetail := map[string]any{
				"status":      "running",
				"model":       "keep-model",
				"duration_ms": float64(1),
				"payload":     "keep",
			}
			original := Log{
				ID:      "log-bad-update-" + tc.name,
				Time:    now.Add(time.Second),
				Summary: "original",
				Detail:  originalDetail,
			}
			if err := repo.SaveLog(ctx, original); err != nil {
				t.Fatalf("SaveLog seed: %v", err)
			}
			err = repo.UpdateLog(ctx, original.ID, "changed", map[string]any{
				"status":      "success",
				"model":       "changed-model",
				"duration_ms": float64(99),
				"bad":         tc.value,
			})
			if err == nil {
				t.Fatal("UpdateLog with non-JSON-serializable detail returned nil error")
			}
			got := readStoredLog(t, repo, original.ID)
			if got.Summary != original.Summary || got.Status != "running" || got.Model != "keep-model" || got.DurationMS != 1 || !got.Time.Equal(original.Time) {
				t.Fatalf("failed UpdateLog changed row: %+v", got)
			}
			if !reflect.DeepEqual(got.Detail, originalDetail) {
				t.Fatalf("failed UpdateLog changed detail: got %#v want %#v", got.Detail, originalDetail)
			}
		})
	}
}

func TestLogWritesReturnClosedDatabaseError(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	if err := repo.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := repo.SaveLog(ctx, Log{
		ID:      "log-closed",
		Time:    time.Now().UTC(),
		Summary: "closed",
		Detail:  map[string]any{"status": "success"},
	}); err == nil {
		t.Fatal("SaveLog on closed repository returned nil error")
	}

	err := repo.UpdateLog(ctx, "log-closed", "closed", map[string]any{"status": "success"})
	if err == nil {
		t.Fatal("UpdateLog on closed repository returned nil error")
	}
	if errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateLog on closed repository returned ErrNotFound: %v", err)
	}
}

func TestLogWritesSkipDefaultTransactionOnlyForTheirSession(t *testing.T) {
	repo, pool, _ := openCountingLogRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 8, 33, 0, 0, time.UTC)

	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("root repository unexpectedly has SkipDefaultTransaction enabled")
	}

	pool.reset()
	if err := repo.SaveLog(ctx, Log{
		ID:      "scope-save",
		Time:    now,
		Summary: "save",
		Detail:  map[string]any{"status": "success", "model": "scope-model", "duration_ms": float64(3)},
	}); err != nil {
		t.Fatalf("SaveLog: %v", err)
	}
	save := pool.snapshot()
	if save.beginTx != 0 || save.commit != 0 || save.rollback != 0 || save.exec != 1 || save.query != 0 || save.dml != 1 || save.commands() != 1 {
		t.Fatalf("SaveLog metrics = %+v, want no transaction and one INSERT", save)
	}
	if len(save.sqls) != 1 || !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(save.sqls[0])), "INSERT") {
		t.Fatalf("SaveLog SQL = %#v, want one INSERT", save.sqls)
	}

	pool.reset()
	if err := repo.UpdateLog(ctx, "scope-save", "updated", map[string]any{
		"status":      "success",
		"model":       "scope-model",
		"duration_ms": float64(4),
	}); err != nil {
		t.Fatalf("UpdateLog: %v", err)
	}
	update := pool.snapshot()
	if update.beginTx != 0 || update.commit != 0 || update.rollback != 0 || update.exec != 1 || update.query != 0 || update.dml != 1 || update.commands() != 1 {
		t.Fatalf("UpdateLog metrics = %+v, want no transaction and one UPDATE", update)
	}
	if len(update.sqls) != 1 || !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(update.sqls[0])), "UPDATE") {
		t.Fatalf("UpdateLog SQL = %#v, want one UPDATE", update.sqls)
	}

	pool.reset()
	err := repo.UpdateLog(ctx, "scope-missing", "updated", map[string]any{"status": "success"})
	if err != ErrNotFound {
		t.Fatalf("UpdateLog missing row err = %v, want ErrNotFound", err)
	}
	missing := pool.snapshot()
	if missing.beginTx != 0 || missing.commit != 0 || missing.rollback != 0 || missing.exec != 1 || missing.query != 0 || missing.dml != 1 || missing.commands() != 1 {
		t.Fatalf("UpdateLog missing-row metrics = %+v, want no transaction and one UPDATE", missing)
	}

	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("SaveLog/UpdateLog changed root repository SkipDefaultTransaction")
	}
	pool.reset()
	rootItem := Log{
		ID:      "root-default-tx",
		Time:    now.Add(time.Minute),
		Summary: "root",
		Detail:  map[string]any{"status": "success"},
	}
	if err := repo.db.WithContext(ctx).Create(&rootItem).Error; err != nil {
		t.Fatalf("root Create: %v", err)
	}
	rootWrite := pool.snapshot()
	if rootWrite.beginTx != 1 || rootWrite.commit != 1 || rootWrite.rollback != 0 || rootWrite.exec != 1 || rootWrite.query != 0 || rootWrite.dml != 1 || rootWrite.commands() != 3 {
		t.Fatalf("root Create metrics = %+v, want BeginTx + INSERT + Commit", rootWrite)
	}
	if got := readStoredLog(t, repo, rootItem.ID); got.Summary != "root" {
		t.Fatalf("root Create stored summary = %q", got.Summary)
	}

	// DeleteLogs was intentionally left untouched and must keep the root default transaction.
	pool.reset()
	deleted, err := repo.DeleteLogs(ctx, []string{rootItem.ID})
	if err != nil {
		t.Fatalf("DeleteLogs: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteLogs rows affected = %d, want 1", deleted)
	}
	deleteMetrics := pool.snapshot()
	if deleteMetrics.beginTx != 1 || deleteMetrics.commit != 1 || deleteMetrics.rollback != 0 || deleteMetrics.exec != 1 || deleteMetrics.query != 0 || deleteMetrics.dml != 1 || deleteMetrics.commands() != 3 {
		t.Fatalf("DeleteLogs metrics = %+v, want BeginTx + DELETE + Commit", deleteMetrics)
	}
}
