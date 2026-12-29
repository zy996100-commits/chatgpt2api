package repository

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// traceEvent 记录一次经由 ConnPool 包装器下发的实际调用；BEGIN/COMMIT/ROLLBACK
// 与 Exec/Query/QueryRow/Prepare 各算一条命令，SQL 文本仍属于同一个调用。
type traceEvent struct {
	op  string
	sql string
}

type driverTrace struct {
	mu     sync.Mutex
	events []traceEvent
}

func (t *driverTrace) record(op, query string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, traceEvent{op: op, sql: strings.TrimSpace(query)})
}

func (t *driverTrace) recordSQL(query string) {
	t.record(classifySQL(query), query)
}

func (t *driverTrace) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = nil
}

func classifySQL(query string) string {
	q := strings.ToUpper(strings.TrimSpace(query))
	switch {
	case strings.HasPrefix(q, "INSERT"):
		return "INSERT"
	case strings.HasPrefix(q, "UPDATE"):
		return "UPDATE"
	case strings.HasPrefix(q, "DELETE"):
		return "DELETE"
	case strings.HasPrefix(q, "SELECT"):
		return "SELECT"
	case strings.HasPrefix(q, "PRAGMA"):
		return "PRAGMA"
	default:
		return "OTHER"
	}
}

type traceCounts struct {
	Commands int
	Begin    int
	Commit   int
	Rollback int
	DML      int
	Inserts  int
	Updates  int
	Deletes  int
	Selects  int
	Other    int
}

type traceSummary struct {
	traceCounts
	SQLs []string
}

func (t *driverTrace) summary() traceSummary {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := traceSummary{SQLs: make([]string, 0, len(t.events))}
	s.Commands = len(t.events)
	for _, ev := range t.events {
		s.SQLs = append(s.SQLs, ev.op+": "+ev.sql)
		switch ev.op {
		case "BEGIN":
			s.Begin++
		case "COMMIT":
			s.Commit++
		case "ROLLBACK":
			s.Rollback++
		case "INSERT":
			s.Inserts++
			s.DML++
		case "UPDATE":
			s.Updates++
			s.DML++
		case "DELETE":
			s.Deletes++
			s.DML++
		case "SELECT":
			s.Selects++
		default:
			s.Other++
		}
	}
	return s
}

type traceConnPool struct {
	trace *driverTrace
	db    *sql.DB
}

func (p *traceConnPool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	p.trace.record("PREPARE", query)
	return p.db.PrepareContext(ctx, query)
}

func (p *traceConnPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	p.trace.recordSQL(query)
	return p.db.ExecContext(ctx, query, args...)
}

func (p *traceConnPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	p.trace.recordSQL(query)
	return p.db.QueryContext(ctx, query, args...)
}

func (p *traceConnPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	p.trace.recordSQL(query)
	return p.db.QueryRowContext(ctx, query, args...)
}

func (p *traceConnPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	p.trace.record("BEGIN", "BEGIN")
	tx, err := p.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &traceTx{trace: p.trace, tx: tx}, nil
}

func (p *traceConnPool) GetDBConn() (*sql.DB, error) { return p.db, nil }

type traceTx struct {
	trace *driverTrace
	tx    *sql.Tx
}

func (t *traceTx) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	t.trace.record("PREPARE", query)
	return t.tx.PrepareContext(ctx, query)
}

func (t *traceTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	t.trace.recordSQL(query)
	return t.tx.ExecContext(ctx, query, args...)
}

func (t *traceTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	t.trace.recordSQL(query)
	return t.tx.QueryContext(ctx, query, args...)
}

func (t *traceTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	t.trace.recordSQL(query)
	return t.tx.QueryRowContext(ctx, query, args...)
}

func (t *traceTx) Commit() error {
	t.trace.record("COMMIT", "COMMIT")
	return t.tx.Commit()
}

func (t *traceTx) Rollback() error {
	t.trace.record("ROLLBACK", "ROLLBACK")
	return t.tx.Rollback()
}

var (
	_ gorm.ConnPool         = (*traceConnPool)(nil)
	_ gorm.ConnPoolBeginner = (*traceConnPool)(nil)
	_ gorm.GetDBConnector   = (*traceConnPool)(nil)
	_ gorm.ConnPool         = (*traceTx)(nil)
	_ gorm.TxCommitter      = (*traceTx)(nil)
)

func openTracedTestRepo(t *testing.T) (*Repository, *driverTrace) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "traced.db")
	dsn := path + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	sqlDB.SetConnMaxLifetime(time.Hour)
	trace := &driverTrace{}
	db, err := gorm.Open(sqlite.Dialector{DSN: dsn, Conn: &traceConnPool{trace: trace, db: sqlDB}})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatal(err)
	}
	models := []any{&Account{}, &APIKey{}, &Conversation{}, &File{}, &Log{}, &Task{}, &TaskResult{}, &CPA{}, &Sub{}}
	if err := migrateSQLite(db, models); err != nil {
		_ = sqlDB.Close()
		t.Fatal(err)
	}
	repo := &Repository{db: db}
	t.Cleanup(func() { _ = repo.Close() })
	trace.reset()
	return repo, trace
}

func tracedTaskFixture(owner string) Task {
	hid, tid := int64(501), int64(502)
	dur := 3210
	created := time.Date(2026, 12, 1, 8, 0, 0, 123000000, time.UTC)
	updated := created.Add(time.Minute)
	started := created.Add(30 * time.Second)
	return Task{
		OwnerID: owner, HistoryID: &hid, TurnID: &tid,
		Title: "seed title", Type: "image_generation", Status: "queued",
		Prompt: "seed prompt", Model: "gpt-image-2.6", Size: "1024x1024", Quality: "high", OutputCount: 2,
		ConversationID: "conv-seed", BaseURL: "https://example.com", Progress: "queued-progress",
		AccountEmail: "seed@example.com", DurationMS: &dur,
		InputTokens: 11, OutputTokens: 22, TotalTokens: 33,
		CreatedAt: created, UpdatedAt: updated, StartedAt: &started,
	}
}

func assertTraceCounts(t *testing.T, trace *driverTrace, want traceCounts) traceSummary {
	t.Helper()
	got := trace.summary()
	t.Logf("driver trace: commands=%d begin=%d commit=%d rollback=%d dml=%d insert=%d update=%d delete=%d select=%d other=%d sqls=%q",
		got.Commands, got.Begin, got.Commit, got.Rollback, got.DML, got.Inserts, got.Updates, got.Deletes, got.Selects, got.Other, got.SQLs)
	if got.traceCounts != want {
		t.Fatalf("driver trace = %+v, want %+v; sqls=%q", got.traceCounts, want, got.SQLs)
	}
	return got
}

func TestSaveTaskCreateSkipsDefaultTransaction(t *testing.T) {
	repo, trace := openTracedTestRepo(t)
	ctx := context.Background()
	item := tracedTaskFixture("owner-create")
	item.Results = []TaskResult{{Position: 0, Type: "image", URL: "must-be-omitted"}}
	trace.reset()

	saved, err := repo.SaveTask(ctx, item)
	if err != nil {
		t.Fatal(err)
	}
	if saved.ID == 0 {
		t.Fatal("SaveTask create returned zero ID")
	}
	got := assertTraceCounts(t, trace, traceCounts{Commands: 1, DML: 1, Inserts: 1})
	if !strings.Contains(got.SQLs[0], "INSERT INTO `tasks`") || strings.Contains(got.SQLs[0], "task_results") {
		t.Fatalf("unexpected create SQL: %q", got.SQLs[0])
	}
	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("SaveTask mutated global gorm.Config.SkipDefaultTransaction")
	}

	stored, err := repo.Task(ctx, item.OwnerID, saved.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.ID != saved.ID || stored.Title != item.Title || len(stored.Results) != 0 {
		t.Fatalf("stored task = %+v, want ID=%d title=%q and no results", stored, saved.ID, item.Title)
	}
}

func TestSaveTaskUpdateSkipsDefaultTransaction(t *testing.T) {
	repo, trace := openTracedTestRepo(t)
	ctx := context.Background()
	base, err := repo.SaveTask(ctx, tracedTaskFixture("owner-update"))
	if err != nil {
		t.Fatal(err)
	}
	updated := base
	updated.Title = "updated title"
	updated.Status = "running"
	updated.Progress = "50%"
	updated.Error = "none"
	updated.InputTokens = 100
	updated.OutputTokens = 200
	updated.TotalTokens = 300
	updated.UpdatedAt = base.UpdatedAt.Add(2 * time.Minute)
	updated.Results = []TaskResult{{Position: 0, Type: "image", URL: "ignored"}}
	trace.reset()

	saved, err := repo.SaveTask(ctx, updated)
	if err != nil {
		t.Fatal(err)
	}
	if saved.ID != base.ID {
		t.Fatalf("SaveTask update ID = %d, want %d", saved.ID, base.ID)
	}
	got := assertTraceCounts(t, trace, traceCounts{Commands: 1, DML: 1, Updates: 1})
	if !strings.Contains(got.SQLs[0], "UPDATE `tasks`") || strings.Contains(got.SQLs[0], "task_results") {
		t.Fatalf("unexpected update SQL: %q", got.SQLs[0])
	}
	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("SaveTask update mutated global gorm.Config.SkipDefaultTransaction")
	}

	stored, err := repo.Task(ctx, base.OwnerID, base.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Title != updated.Title || stored.Status != updated.Status || stored.Progress != updated.Progress ||
		stored.Error != updated.Error || stored.InputTokens != 100 || stored.OutputTokens != 200 || stored.TotalTokens != 300 {
		t.Fatalf("stored task after SaveTask update = %+v", stored)
	}
	if !stored.UpdatedAt.Equal(updated.UpdatedAt) {
		t.Fatalf("updated_at = %v, want %v", stored.UpdatedAt, updated.UpdatedAt)
	}
	if len(stored.Results) != 0 {
		t.Fatalf("SaveTask update unexpectedly wrote %d results", len(stored.Results))
	}
}

func TestUpdateTaskRunningSkipsDefaultTransaction(t *testing.T) {
	repo, trace := openTracedTestRepo(t)
	ctx := context.Background()
	base, err := repo.SaveTask(ctx, tracedTaskFixture("owner-running"))
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 12, 29, 9, 30, 0, 111000000, time.UTC)
	updated := started.Add(time.Minute)
	run := base
	run.Status = "running"
	run.Progress = "35%"
	run.StartedAt = &started
	run.UpdatedAt = updated
	trace.reset()

	if err := repo.UpdateTaskRunning(ctx, run); err != nil {
		t.Fatal(err)
	}
	got := assertTraceCounts(t, trace, traceCounts{Commands: 1, DML: 1, Updates: 1})
	if !strings.Contains(got.SQLs[0], "UPDATE `tasks`") {
		t.Fatalf("unexpected UpdateTaskRunning SQL: %q", got.SQLs[0])
	}
	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("UpdateTaskRunning mutated global gorm.Config.SkipDefaultTransaction")
	}

	stored, err := repo.Task(ctx, base.OwnerID, base.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != "running" || stored.Progress != "35%" || stored.StartedAt == nil || !stored.StartedAt.Equal(started) || !stored.UpdatedAt.Equal(updated) {
		t.Fatalf("stored task after UpdateTaskRunning = %+v", stored)
	}
}

func TestUpdateTaskFinishedSkipsDefaultTransaction(t *testing.T) {
	repo, trace := openTracedTestRepo(t)
	ctx := context.Background()
	base, err := repo.SaveTask(ctx, tracedTaskFixture("owner-finished"))
	if err != nil {
		t.Fatal(err)
	}
	ended := time.Date(2026, 12, 29, 10, 0, 0, 333000000, time.UTC)
	dur := 4321
	finished := base
	finished.Status = "success"
	finished.Progress = ""
	finished.Error = ""
	finished.ConversationID = "conv-done"
	finished.AccountEmail = "done@example.com"
	finished.DurationMS = &dur
	finished.EndedAt = &ended
	finished.UpdatedAt = ended
	finished.InputTokens = 120
	finished.OutputTokens = 640
	finished.TotalTokens = 760
	trace.reset()

	if err := repo.UpdateTaskFinished(ctx, finished); err != nil {
		t.Fatal(err)
	}
	got := assertTraceCounts(t, trace, traceCounts{Commands: 1, DML: 1, Updates: 1})
	if !strings.Contains(got.SQLs[0], "UPDATE `tasks`") {
		t.Fatalf("unexpected UpdateTaskFinished SQL: %q", got.SQLs[0])
	}
	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("UpdateTaskFinished mutated global gorm.Config.SkipDefaultTransaction")
	}

	stored, err := repo.Task(ctx, base.OwnerID, base.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != "success" || stored.ConversationID != "conv-done" || stored.AccountEmail != "done@example.com" ||
		stored.DurationMS == nil || *stored.DurationMS != dur || stored.EndedAt == nil || !stored.EndedAt.Equal(ended) ||
		stored.InputTokens != 120 || stored.OutputTokens != 640 || stored.TotalTokens != 760 || !stored.UpdatedAt.Equal(ended) {
		t.Fatalf("stored task after UpdateTaskFinished = %+v", stored)
	}
}

func TestTaskDefaultTransactionRemainsWithoutSkip(t *testing.T) {
	repo, trace := openTracedTestRepo(t)
	ctx := context.Background()
	item := tracedTaskFixture("owner-default")
	trace.reset()
	if err := repo.db.WithContext(ctx).Omit("Results").Create(&item).Error; err != nil {
		t.Fatal(err)
	}
	if item.ID == 0 {
		t.Fatal("default Create returned zero ID")
	}
	assertTraceCounts(t, trace, traceCounts{Commands: 3, Begin: 1, Commit: 1, DML: 1, Inserts: 1})

	trace.reset()
	err := repo.db.WithContext(ctx).Model(&Task{}).Where("id = ?", item.ID).Updates(map[string]any{
		"status": "running", "progress": "10%", "updated_at": item.UpdatedAt.Add(time.Minute),
	}).Error
	if err != nil {
		t.Fatal(err)
	}
	assertTraceCounts(t, trace, traceCounts{Commands: 3, Begin: 1, Commit: 1, DML: 1, Updates: 1})
	if repo.db.Config.SkipDefaultTransaction {
		t.Fatal("global gorm.Config.SkipDefaultTransaction changed to true")
	}
}

func TestExplicitTaskTransactionsKeepBeginTx(t *testing.T) {
	repo, trace := openTracedTestRepo(t)
	ctx := context.Background()
	task, err := repo.SaveTask(ctx, tracedTaskFixture("owner-explicit"))
	if err != nil {
		t.Fatal(err)
	}

	trace.reset()
	if err := repo.ReplaceTaskResults(ctx, task.ID, []TaskResult{{Position: 0, Type: "image", URL: "a"}, {Position: 1, Type: "image", URL: "b"}}); err != nil {
		t.Fatal(err)
	}
	got := assertTraceCounts(t, trace, traceCounts{Commands: 4, Begin: 1, Commit: 1, DML: 2, Inserts: 1, Deletes: 1})
	if !strings.HasPrefix(got.SQLs[0], "BEGIN") || !strings.HasPrefix(got.SQLs[len(got.SQLs)-1], "COMMIT") {
		t.Fatalf("ReplaceTaskResults trace is not one explicit transaction: %q", got.SQLs)
	}

	old := tracedTaskFixture("owner-delete")
	old.Status = "success"
	old.UpdatedAt = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	oldTask, err := repo.SaveTask(ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.ReplaceTaskResults(ctx, oldTask.ID, []TaskResult{{Position: 0, Type: "image", URL: "old"}}); err != nil {
		t.Fatal(err)
	}
	trace.reset()
	if err := repo.DeleteFinishedTasksBefore(ctx, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	got = assertTraceCounts(t, trace, traceCounts{Commands: 4, Begin: 1, Commit: 1, DML: 2, Deletes: 2})
	if !strings.HasPrefix(got.SQLs[0], "BEGIN") || !strings.HasPrefix(got.SQLs[len(got.SQLs)-1], "COMMIT") {
		t.Fatalf("DeleteFinishedTasksBefore trace is not one explicit transaction: %q", got.SQLs)
	}
}
