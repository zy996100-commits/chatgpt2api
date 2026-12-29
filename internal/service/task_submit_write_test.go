package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/basketikun/chatgpt2api/internal/config"
	"github.com/basketikun/chatgpt2api/internal/repository"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// taskWriteCounter 通过 SQLite 触发器统计 tasks 表的 INSERT/UPDATE 次数，
// 触发器写在库文件里，因此能捕获 Repository 连接池发起的所有写入。
type taskWriteCounter struct {
	db *gorm.DB
}

func installTaskWriteCounter(t *testing.T, dbPath string) *taskWriteCounter {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(dbPath + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sqlDB, _ := db.DB()
		if sqlDB != nil {
			_ = sqlDB.Close()
		}
	})
	counter := &taskWriteCounter{db: db}
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS task_write_counts (kind TEXT NOT NULL)`,
		`DROP TRIGGER IF EXISTS trg_tasks_write_insert`,
		`DROP TRIGGER IF EXISTS trg_tasks_write_update`,
		`CREATE TRIGGER trg_tasks_write_insert AFTER INSERT ON tasks BEGIN INSERT INTO task_write_counts VALUES ('insert'); END`,
		`CREATE TRIGGER trg_tasks_write_update AFTER UPDATE ON tasks BEGIN INSERT INTO task_write_counts VALUES ('update'); END`,
	} {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatalf("install counter: %v", err)
		}
	}
	counter.reset(t)
	return counter
}

func (c *taskWriteCounter) reset(t *testing.T) {
	t.Helper()
	if err := c.db.Exec(`DELETE FROM task_write_counts`).Error; err != nil {
		t.Fatal(err)
	}
}

func (c *taskWriteCounter) counts(t *testing.T) (inserts int64, updates int64) {
	t.Helper()
	if err := c.db.Model(&struct{}{}).Table("task_write_counts").Where("kind = ?", "insert").Count(&inserts).Error; err != nil {
		t.Fatal(err)
	}
	if err := c.db.Model(&struct{}{}).Table("task_write_counts").Where("kind = ?", "update").Count(&updates).Error; err != nil {
		t.Fatal(err)
	}
	return inserts, updates
}

func newOfflineTaskService(t *testing.T) (*TaskService, *repository.Repository, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "tasks.db")
	repo, err := repository.Open("sqlite:///" + dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	cfg := &config.Config{DefaultModel: "gpt-image-1", ImageModelName: "gpt-image-2.6"}
	proxy := NewProxyService(cfg)
	accounts := NewAccountService(repo, proxy)
	catalog := NewCatalogService(accounts, proxy, cfg)
	images := NewImageService(repo, cfg)
	logs := NewLogService(repo)
	ai := NewAIService(accounts, catalog, images, logs, proxy, cfg)
	return NewTaskService(repo, ai, cfg), repo, dbPath
}

func logID(value *int64) any {
	if value == nil {
		return nil
	}
	return *value
}

func waitForTerminalTask(t *testing.T, repo *repository.Repository, ownerID string, id int64) repository.Task {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		item, err := repo.Task(context.Background(), ownerID, id)
		if err != nil {
			t.Fatal(err)
		}
		if item.Status == "success" || item.Status == "error" {
			return item
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %d did not reach a terminal status, still %q", id, item.Status)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// SubmitImage 无 history_id/turn_id 时仍需回填自身 ID，写次数必须保持不变；
// 显式传入两者时不得再产生冗余的整行 UPDATE。
func TestSubmitImageTaskWriteCounts(t *testing.T) {
	service, repo, dbPath := newOfflineTaskService(t)
	counter := installTaskWriteCounter(t, dbPath)
	ctx := context.Background()
	identity := Identity{ID: "key-1", Name: "key-1"}
	request := ImageRequest{Prompt: "a red apple", Model: "gpt-image-2.6", Count: 1}

	// 用例 A：history_id/turn_id 均为空，回填 UPDATE 不可省略。
	counter.reset(t)
	itemA, err := service.SubmitImage(ctx, identity, request, nil, nil, "image_generation")
	if err != nil {
		t.Fatal(err)
	}
	finalA := waitForTerminalTask(t, repo, identity.ID, itemA.ID)
	insertsA, updatesA := counter.counts(t)
	t.Logf("case A (nil ids): task_id=%d inserts=%d updates=%d final status=%q history_id=%v turn_id=%v error=%q",
		itemA.ID, insertsA, updatesA, finalA.Status, logID(finalA.HistoryID), logID(finalA.TurnID), finalA.Error)
	if insertsA != 1 || updatesA != 3 {
		t.Errorf("case A write counts = %d inserts, %d updates; want 1 insert, 3 updates (backfill + running + final)", insertsA, updatesA)
	}
	if finalA.HistoryID == nil || *finalA.HistoryID != itemA.ID {
		t.Errorf("case A history_id = %v; want %d", finalA.HistoryID, itemA.ID)
	}
	if finalA.TurnID == nil || *finalA.TurnID != itemA.ID {
		t.Errorf("case A turn_id = %v; want %d", finalA.TurnID, itemA.ID)
	}
	if itemA.HistoryID == nil || *itemA.HistoryID != itemA.ID || itemA.TurnID == nil || *itemA.TurnID != itemA.ID {
		t.Errorf("case A response item history_id/turn_id = %v/%v; want %d", itemA.HistoryID, itemA.TurnID, itemA.ID)
	}
	if finalA.Status != "error" || finalA.Error == "" {
		t.Errorf("case A final status/error = %q/%q; want offline error outcome preserved", finalA.Status, finalA.Error)
	}

	// 用例 B：显式提供 history_id/turn_id，指向一个已存在的任务。
	parent, err := repo.SaveTask(ctx, repository.Task{OwnerID: identity.ID, Title: "history", Type: "image_generation", Status: "success", Prompt: "p", Model: "gpt-image-2.6", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	counter.reset(t)
	itemB, err := service.SubmitImage(ctx, identity, request, &parent.ID, &parent.ID, "image_generation")
	if err != nil {
		t.Fatal(err)
	}
	finalB := waitForTerminalTask(t, repo, identity.ID, itemB.ID)
	insertsB, updatesB := counter.counts(t)
	t.Logf("case B (explicit ids): task_id=%d inserts=%d updates=%d final status=%q history_id=%v turn_id=%v error=%q",
		itemB.ID, insertsB, updatesB, finalB.Status, logID(finalB.HistoryID), logID(finalB.TurnID), finalB.Error)
	if insertsB != 1 || updatesB != 2 {
		t.Errorf("case B write counts = %d inserts, %d updates; want 1 insert, 2 updates (running + final, no redundant backfill UPDATE)", insertsB, updatesB)
	}
	if finalB.HistoryID == nil || *finalB.HistoryID != parent.ID {
		t.Errorf("case B history_id = %v; want %d", finalB.HistoryID, parent.ID)
	}
	if finalB.TurnID == nil || *finalB.TurnID != parent.ID {
		t.Errorf("case B turn_id = %v; want %d", finalB.TurnID, parent.ID)
	}
	if itemB.Title != "history" {
		t.Errorf("case B response title = %q; want inherited history title %q", itemB.Title, "history")
	}
	if finalB.Status != "error" || finalB.Error == "" {
		t.Errorf("case B final status/error = %q/%q; want offline error outcome preserved", finalB.Status, finalB.Error)
	}
}

// 已达并发上限时不落任何 tasks 写入，直接拒绝。
func TestSubmitImageRejectsWithoutWrites(t *testing.T) {
	service, repo, dbPath := newOfflineTaskService(t)
	counter := installTaskWriteCounter(t, dbPath)
	ctx := context.Background()
	identity := Identity{ID: "key-full", Name: "key-full"}
	now := time.Now().UTC()
	for i := 0; i < maxActiveTasks; i++ {
		if _, err := repo.SaveTask(ctx, repository.Task{OwnerID: identity.ID, Title: "active", Type: "image_generation", Status: "queued", Prompt: "p", Model: "gpt-image-2.6", CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	counter.reset(t)
	_, err := service.SubmitImage(ctx, identity, ImageRequest{Prompt: "a red apple", Model: "gpt-image-2.6", Count: 1}, nil, nil, "image_generation")
	if !errors.Is(err, ErrTooManyTasks) {
		t.Fatalf("err = %v; want ErrTooManyTasks", err)
	}
	inserts, updates := counter.counts(t)
	if inserts != 0 || updates != 0 {
		t.Errorf("rejected submit produced %d inserts, %d updates; want 0/0", inserts, updates)
	}
}
