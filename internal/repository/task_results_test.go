package repository

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

// taskResultSQLCounter 只统计 INSERT 与 DELETE 业务 SQL，不包含 BEGIN/COMMIT/ROLLBACK 等事务控制语句；
// 下方日志中的 total 即 INSERT+DELETE 之和，并非一次调用的全部 SQL 往返数。
type taskResultSQLCounter struct {
	inserts int
	deletes int
	sqls    []string
}

func (c *taskResultSQLCounter) register(r *Repository) {
	r.db.Callback().Create().After("gorm:create").Register("task_results_test:count_insert", func(db *gorm.DB) {
		sql := strings.TrimSpace(db.Statement.SQL.String())
		if strings.HasPrefix(sql, "INSERT") {
			c.inserts++
			c.sqls = append(c.sqls, sql)
		}
	})
	r.db.Callback().Delete().After("gorm:delete").Register("task_results_test:count_delete", func(db *gorm.DB) {
		sql := strings.TrimSpace(db.Statement.SQL.String())
		if strings.HasPrefix(sql, "DELETE") {
			c.deletes++
			c.sqls = append(c.sqls, sql)
		}
	})
}

func (c *taskResultSQLCounter) unregister(r *Repository) {
	_ = r.db.Callback().Create().Remove("task_results_test:count_insert")
	_ = r.db.Callback().Delete().Remove("task_results_test:count_delete")
}

func TestReplaceTaskResultsSQLCounts(t *testing.T) {
	for _, n := range []int{4, 1, 0} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			repo := openTestRepo(t)
			ctx := context.Background()
			const taskID int64 = 42
			if err := repo.db.Create(&[]TaskResult{
				{TaskID: taskID, Position: 0, Type: "image", URL: "old-0"},
				{TaskID: taskID, Position: 1, Type: "image", URL: "old-1"},
			}).Error; err != nil {
				t.Fatal(err)
			}
			items := make([]TaskResult, n)
			for i := range items {
				items[i] = TaskResult{TaskID: 999, Position: i, Type: "image", URL: strings.Repeat("u", i+1)}
			}

			counter := &taskResultSQLCounter{}
			counter.register(repo)
			defer counter.unregister(repo)
			err := repo.ReplaceTaskResults(ctx, taskID, items)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("raw metric n=%d (INSERT+DELETE only, excl. BEGIN/COMMIT): INSERT=%d DELETE=%d total=%d sql=%q", n, counter.inserts, counter.deletes, counter.inserts+counter.deletes, counter.sqls)

			wantInsert := 1
			if n == 0 {
				wantInsert = 0
			}
			if counter.inserts != wantInsert || counter.deletes != 1 {
				t.Errorf("n=%d: got INSERT=%d DELETE=%d, want INSERT=%d DELETE=1", n, counter.inserts, counter.deletes, wantInsert)
			}
		})
	}
}

func TestReplaceTaskResultsEmptyClears(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	task := Task{OwnerID: "u1", Title: "t", Type: "image", Status: "success", Model: "m", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	saved, err := repo.SaveTask(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	task = saved
	taskID := task.ID
	if err := repo.ReplaceTaskResults(ctx, taskID, []TaskResult{{Position: 0, Type: "image", URL: "a"}, {Position: 1, Type: "image", URL: "b"}}); err != nil {
		t.Fatal(err)
	}
	for _, empty := range [][]TaskResult{nil, {}} {
		if err := repo.ReplaceTaskResults(ctx, taskID, empty); err != nil {
			t.Fatalf("empty slice returned error: %v", err)
		}
		var count int64
		if err := repo.db.Model(&TaskResult{}).Where("task_id = ?", taskID).Count(&count).Error; err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("rows remaining after empty replace: %d", count)
		}
	}
}

func TestReplaceTaskResultsDuplicatePositionRollsBack(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	task := Task{OwnerID: "u1", Title: "t", Type: "image", Status: "success", Model: "m", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	saved, err := repo.SaveTask(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	task = saved
	taskID := task.ID
	old := []TaskResult{
		{Position: 1, Type: "image", URL: "keep-1"},
		{Position: 0, Type: "image", URL: "keep-0"},
	}
	if err := repo.ReplaceTaskResults(ctx, taskID, old); err != nil {
		t.Fatal(err)
	}

	err = repo.ReplaceTaskResults(ctx, taskID, []TaskResult{
		{Position: 5, Type: "image", URL: "new-5"},
		{Position: 5, Type: "image", URL: "dup-5"},
	})
	if err == nil {
		t.Fatal("expected unique constraint error for duplicate Position, got nil")
	}
	t.Logf("duplicate position error: %v", err)

	got, err := repo.Task(ctx, "u1", taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Results) != 2 {
		t.Fatalf("rollback result count = %d, want 2", len(got.Results))
	}
	for i, r := range got.Results {
		if r.TaskID != taskID || r.Position != i || r.URL != []string{"keep-0", "keep-1"}[i] {
			t.Fatalf("row %d after rollback = %+v, want old TaskID/position/URL", i, r)
		}
	}
}

func TestReplaceTaskResultsBatchSemantics(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	task := Task{OwnerID: "u1", Title: "t", Type: "image", Status: "success", Model: "m", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	saved, err := repo.SaveTask(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	task = saved
	taskID := task.ID
	if err := repo.ReplaceTaskResults(ctx, taskID, []TaskResult{{TaskID: 777, Position: 0, Type: "image", URL: "stale"}}); err != nil {
		t.Fatal(err)
	}

	input := []TaskResult{
		{TaskID: 777, Position: 2, Type: "image", URL: "u2", Name: "n2"},
		{TaskID: 777, Position: 0, Type: "image", URL: "u0", Name: "n0"},
		{TaskID: 777, Position: 1, Type: "image", URL: "u1", Name: "n1"},
	}
	before := slices.Clone(input)
	if err := repo.ReplaceTaskResults(ctx, taskID, input); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(input, before) {
		t.Fatalf("input slice mutated: got %+v, want %+v", input, before)
	}
	for i, item := range input {
		if item.TaskID != 777 || item.ID != 0 {
			t.Fatalf("input[%d] backfilled: TaskID=%d ID=%d, want TaskID=777 ID=0", i, item.TaskID, item.ID)
		}
	}

	got, err := repo.Task(ctx, "u1", taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Results) != len(input) {
		t.Fatalf("result count = %d, want %d", len(got.Results), len(input))
	}
	for pos, r := range got.Results {
		wantURL := []string{"u0", "u1", "u2"}[pos]
		wantName := []string{"n0", "n1", "n2"}[pos]
		if r.TaskID != taskID || r.Position != pos || r.URL != wantURL || r.Name != wantName || r.ID == 0 {
			t.Fatalf("row %d = %+v, want TaskID=%d Position=%d URL=%s Name=%s", pos, r, taskID, pos, wantURL, wantName)
		}
	}
}
