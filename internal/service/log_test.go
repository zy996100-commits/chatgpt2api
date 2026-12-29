package service

import (
	"context"
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/basketikun/chatgpt2api/internal/config"
	"github.com/basketikun/chatgpt2api/internal/repository"
	"gorm.io/gorm/logger"
)

// Count SQL statements, including updates matching zero rows, and the UTF-8
// size of the serialized detail parameter (not SQLite pages or WAL bytes).
type logWrites struct {
	logger.Interface
	updates, inserts, updateBytes, insertBytes int
}

func (w *logWrites) Trace(_ context.Context, _ time.Time, sql func() (string, int64), _ error) {
	sql()
}

func (w *logWrites) ParamsFilter(_ context.Context, sql string, args ...any) (string, []any) {
	var size *int
	switch {
	case strings.HasPrefix(sql, "UPDATE `logs`"):
		w.updates++
		size = &w.updateBytes
	case strings.HasPrefix(sql, "INSERT INTO `logs`"):
		w.inserts++
		size = &w.insertBytes
	}
	if size != nil {
		for _, arg := range args {
			if v, ok := arg.(driver.Valuer); ok {
				value, _ := v.Value()
				if detail, ok := value.(string); ok {
					*size += len(detail)
				}
			}
		}
	}
	return sql, nil
}

func newTestLogs(t *testing.T) *LogService {
	t.Helper()
	repo, err := repository.Open("sqlite:///" + filepath.Join(t.TempDir(), "logs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { repo.Close() })
	return NewLogService(repo)
}

func TestCallLogWrites(t *testing.T) {
	for _, n := range []int{1, 5, 20} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			w := &logWrites{Interface: logger.Default}
			logger.Default = w
			defer func() { logger.Default = w.Interface }()
			logs := newTestLogs(t)
			call := logs.NewCallLog(Identity{}, "/test", "model", "test ", "prompt", time.Now().Add(-time.Second))
			for i := range n {
				call.Update(map[string]any{"attempt": i})
				call.Add("attempt", map[string]any{"index": i})
			}
			call.Save("done", "success", map[string]any{"result": "ok"})
			call.Add("late", nil)
			call.Save("late", "failed", nil)
			t.Logf("N=%d UPDATE=%d update_json_bytes=%d INSERT=%d insert_json_bytes=%d", n, w.updates, w.updateBytes, w.inserts, w.insertBytes)
			if w.updates != 1 || w.inserts != 1 || w.updateBytes == 0 || w.insertBytes == 0 {
				t.Error("expected one initial insert and one final update")
			}
			items, total, err := logs.List(t.Context(), "", "", 1, 10)
			if err != nil || total != 1 || len(items) != 1 {
				t.Fatalf("list: total=%d err=%v", total, err)
			}
			item := items[0]
			d := item.Detail
			events := d["events"].([]any)
			if item.Status != "success" || item.Summary != "test done" || d["attempt"] != float64(n-1) || d["result"] != "ok" ||
				len(events) != n+2 || events[0].(map[string]any)["message"] != "调用已接收" || events[n+1].(map[string]any)["message"] != "done" {
				t.Fatalf("unexpected log: %+v", item)
			}
			for i := range n {
				event := events[i+1].(map[string]any)
				if event["message"] != "attempt" || event["detail"].(map[string]any)["index"] != float64(i) {
					t.Fatalf("event %d: %v", i, event)
				}
			}
		})
	}
}

func TestCallLogRunningProgress(t *testing.T) {
	logs := newTestLogs(t)
	call := logs.NewCallLog(Identity{}, "/test", "model", "test ", "", time.Now())
	defer call.Save("done", "success", nil)
	call.Add("first", nil)
	call.Add("second", nil)
	deadline := time.Now().Add(4 * time.Second)
	for {
		items, _, err := logs.List(t.Context(), "", "", 1, 1)
		if err != nil || len(items) != 1 || items[0].Status != "running" {
			t.Fatalf("running log: %v, err=%v", items, err)
		}
		if items[0].Summary == "test second" && len(items[0].Detail["events"].([]any)) == 3 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("progress never reached log list")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestCallLogFailures(t *testing.T) {
	for _, path := range []string{"text-catalog", "image-validation"} {
		t.Run(path, func(t *testing.T) {
			logs := newTestLogs(t)
			cfg := &config.Config{}
			accounts := NewAccountService(logs.repo, nil)
			ai := &AIService{config: cfg, catalog: NewCatalogService(accounts, nil, cfg)}
			call := logs.NewCallLog(Identity{}, "/test", "model", "test ", "", time.Now())
			var err error
			if path == "text-catalog" {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				_, err = ai.Text(ctx, "model", nil, "", false, nil, call)
			} else {
				_, err = ai.Images(t.Context(), ImageRequest{Model: "unsupported"}, call)
			}
			if err == nil {
				t.Fatal("expected failure")
			}
			items, _, listErr := logs.List(t.Context(), "", "", 1, 1)
			if listErr != nil || len(items) != 1 || items[0].Status != "failed" || items[0].Detail["error"] != err.Error() {
				t.Fatalf("failed log: %v, err=%v", items, listErr)
			}
		})
	}
}
