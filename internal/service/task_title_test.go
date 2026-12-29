package service

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/basketikun/chatgpt2api/internal/repository"
	"gorm.io/gorm"
)

type historyQueryStat struct {
	sql     string
	columns int
	rows    int
	bytes   int
}

type historyQueryCounter struct {
	mu    sync.Mutex
	stats []historyQueryStat
}

func countSelectColumns(stmt *gorm.Statement) int {
	sql := strings.TrimSpace(stmt.SQL.String())
	upper := strings.ToUpper(sql)
	start := strings.Index(upper, "SELECT")
	end := strings.Index(upper, " FROM ")
	if start < 0 || end <= start+len("SELECT") {
		return 0
	}
	list := strings.TrimSpace(sql[start+len("SELECT") : end])
	if list == "*" {
		if stmt.Schema != nil {
			return len(stmt.Schema.DBNames)
		}
		return 1
	}
	if strings.HasPrefix(strings.ToUpper(list), "COUNT(") {
		return 1
	}
	depth, cols, inQuote := 0, 1, byte(0)
	for i := 0; i < len(list); i++ {
		ch := list[i]
		if inQuote != 0 {
			if ch == inQuote {
				inQuote = 0
			}
			continue
		}
		switch ch {
		case '`', '"':
			inQuote = ch
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				cols++
			}
		}
	}
	return cols
}

func valueBytes(v any) int {
	switch x := v.(type) {
	case string:
		return len(x)
	case []byte:
		return len(x)
	default:
		return 8
	}
}

func destStats(dest any) (rows int, bytes int) {
	rv := reflect.ValueOf(dest)
	for rv.IsValid() && (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) {
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return 0, 0
	}
	if rv.Kind() == reflect.Struct {
		rows = 1
		for j := 0; j < rv.NumField(); j++ {
			field := rv.Field(j)
			if field.Kind() == reflect.Struct && field.Type() != reflect.TypeOf(time.Time{}) {
				continue
			}
			if field.CanInterface() {
				bytes += valueBytes(field.Interface())
			}
		}
		return rows, bytes
	}
	if rv.Kind() != reflect.Slice {
		return 0, 0
	}
	for i := 0; i < rv.Len(); i++ {
		r, b := destStats(rv.Index(i).Addr().Interface())
		rows += r
		bytes += b
	}
	return rows, bytes
}

func registerHistoryQueryCounter(t *testing.T, repo *repository.Repository) *historyQueryCounter {
	t.Helper()
	c := &historyQueryCounter{}
	name := "test:history_query_counter"
	db := repo.DBForTest()
	err := db.Callback().Query().After("gorm:preload").Register(name, func(g *gorm.DB) {
		sql := strings.TrimSpace(g.Statement.SQL.String())
		if !strings.HasPrefix(sql, "SELECT") {
			return
		}
		isTasks := strings.Contains(sql, "`tasks`") && !strings.Contains(strings.ToLower(sql), "count(")
		isResults := strings.Contains(sql, "`task_results`")
		if !isTasks && !isResults {
			return
		}
		rows, b := destStats(g.Statement.Dest)
		c.mu.Lock()
		c.stats = append(c.stats, historyQueryStat{sql: sql, columns: countSelectColumns(g.Statement), rows: rows, bytes: b})
		c.mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Callback().Query().Remove(name) })
	return c
}

func (c *historyQueryCounter) snapshot() []historyQueryStat {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]historyQueryStat, len(c.stats))
	copy(out, c.stats)
	return out
}

func seedHistoryWithResults(t *testing.T, repo *repository.Repository, ownerID, title string, resultCount int) int64 {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	item, err := repo.SaveTask(ctx, repository.Task{
		OwnerID: ownerID, Title: title, Type: "image_generation", Status: "success",
		Prompt: "history prompt", Model: "gpt-image-2.6", Size: "1024x1024", Quality: "high",
		ConversationID: "conv-history-1234567890", BaseURL: "https://example.invalid/v1",
		Progress: "done", AccountEmail: "history@example.com",
		CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	results := make([]repository.TaskResult, 0, resultCount)
	for i := 0; i < resultCount; i++ {
		results = append(results, repository.TaskResult{
			TaskID: item.ID, Position: i, Type: "image",
			Name: "image-1.png", URL: "https://example.invalid/images/" + strings.Repeat("x", 64) + ".png",
			RevisedPrompt: "revised prompt for image generation", ContentType: "image/png", Size: 12345,
		})
	}
	if err := repo.ReplaceTaskResults(ctx, item.ID, results); err != nil {
		t.Fatal(err)
	}
	return item.ID
}

func TestSubmitImageHistoryTitleQuery(t *testing.T) {
	ctx := context.Background()
	longHistoryTitle := strings.Repeat("历史标题超长不截断测试", 6) // 60 个汉字，远超 title() 的 24 字上限
	longPrompt := strings.Repeat("新的绘图提示词需要截断", 6)

	for _, resultCount := range []int{0, 4} {
		t.Run(fmt.Sprintf("results=%d", resultCount), func(t *testing.T) {
			service, repo, _ := newOfflineTaskService(t)
			owner := Identity{ID: "owner-a", Name: "owner-a"}
			historyID := seedHistoryWithResults(t, repo, owner.ID, longHistoryTitle, resultCount)

			// 1) 同 owner：继承长历史标题（不二次截断），且标题查询只有 1 次 SELECT / 1 列，无 task_results Preload。
			counter := registerHistoryQueryCounter(t, repo)
			item, err := service.SubmitImage(ctx, owner, ImageRequest{Prompt: longPrompt, Model: "gpt-image-2.6", Count: 1}, &historyID, nil, "image_generation")
			if err != nil {
				t.Fatal(err)
			}
			stats := counter.snapshot()
			totalColumns, totalRows, totalBytes, sqlBytes := 0, 0, 0, 0
			for _, s := range stats {
				totalColumns += s.columns
				totalRows += s.rows
				totalBytes += s.bytes
				sqlBytes += len(s.sql)
				t.Logf("SQL (%d cols, %d rows): %s", s.columns, s.rows, s.sql)
			}
			t.Logf("metrics: SELECT=%d total_columns=%d rows=%d value_bytes=%d sql_bytes=%d title_len=%d", len(stats), totalColumns, totalRows, totalBytes, sqlBytes, len(item.Title))
			if len(stats) != 1 {
				t.Fatalf("history title SELECT count = %d, want 1 (before optimization: 2 including task_results Preload)", len(stats))
			}
			if strings.Contains(stats[0].sql, "task_results") {
				t.Fatalf("unexpected task_results Preload in optimized path: %s", stats[0].sql)
			}
			if totalColumns != 1 {
				t.Errorf("selected columns = %d, want 1 (title only)", totalColumns)
			}
			if item.Title != longHistoryTitle {
				t.Errorf("inherited title len = %d (want %d, no re-truncation)", len(item.Title), len(longHistoryTitle))
			}
			waitForTerminalTask(t, repo, owner.ID, item.ID)
		})
	}

	t.Run("cross-owner fallback to truncated prompt title", func(t *testing.T) {
		service, repo, _ := newOfflineTaskService(t)
		owner := Identity{ID: "owner-a", Name: "owner-a"}
		other := Identity{ID: "owner-b", Name: "owner-b"}
		historyID := seedHistoryWithResults(t, repo, other.ID, longHistoryTitle, 4)
		prompt := strings.Repeat("跨owner提示词", 10)
		item, err := service.SubmitImage(ctx, owner, ImageRequest{Prompt: prompt, Model: "gpt-image-2.6", Count: 1}, &historyID, nil, "image_generation")
		if err != nil {
			t.Fatal(err)
		}
		if item.Title != title(prompt) || item.Title == longHistoryTitle {
			t.Fatalf("cross-owner title = %q, want prompt fallback %q", item.Title, title(prompt))
		}
		waitForTerminalTask(t, repo, owner.ID, item.ID)
	})

	t.Run("missing history fallback to truncated prompt title", func(t *testing.T) {
		service, repo, _ := newOfflineTaskService(t)
		owner := Identity{ID: "owner-a", Name: "owner-a"}
		missingID := int64(999999)
		prompt := strings.Repeat("不存在历史提示词", 10)
		item, err := service.SubmitImage(ctx, owner, ImageRequest{Prompt: prompt, Model: "gpt-image-2.6", Count: 1}, &missingID, nil, "image_generation")
		if err != nil {
			t.Fatal(err)
		}
		if item.Title != title(prompt) {
			t.Fatalf("missing-history title = %q, want prompt fallback %q", item.Title, title(prompt))
		}
		waitForTerminalTask(t, repo, owner.ID, item.ID)
	})

	t.Run("empty history title inherited verbatim", func(t *testing.T) {
		service, repo, _ := newOfflineTaskService(t)
		owner := Identity{ID: "owner-a", Name: "owner-a"}
		historyID := seedHistoryWithResults(t, repo, owner.ID, "", 0)
		prompt := strings.Repeat("空历史标题也不回退提示词", 10)
		item, err := service.SubmitImage(ctx, owner, ImageRequest{Prompt: prompt, Model: "gpt-image-2.6", Count: 1}, &historyID, nil, "image_generation")
		if err != nil {
			t.Fatal(err)
		}
		if item.Title != "" {
			t.Fatalf("empty-history title = %q, want inherited empty string (not fallback %q)", item.Title, title(prompt))
		}
		waitForTerminalTask(t, repo, owner.ID, item.ID)
	})
}
