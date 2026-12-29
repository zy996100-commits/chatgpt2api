package repository

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func seedNarrowUpdateTask(t *testing.T, repo *Repository) Task {
	t.Helper()
	ctx := context.Background()
	hid, tid := int64(501), int64(502)
	dur := 3210
	created := time.Date(2026, 12, 1, 8, 0, 0, 123000000, time.UTC)
	updated := time.Date(2026, 12, 1, 8, 1, 0, 456000000, time.UTC)
	started := time.Date(2026, 12, 1, 8, 0, 30, 0, time.UTC)
	item, err := repo.SaveTask(ctx, Task{
		OwnerID: "owner-seed", HistoryID: &hid, TurnID: &tid,
		Title: "seed title", Type: "image_generation", Status: "queued",
		Prompt: "画一幅细节丰富的山谷晨雾图", Model: "gpt-image-2.6",
		Size: "1024x1024", Quality: "high", OutputCount: 2,
		ConversationID: "conv-seed", BaseURL: "https://example.com", Error: "seed error",
		Progress: "queued-progress", AccountEmail: "seed@example.com", DurationMS: &dur,
		InputTokens: 11, OutputTokens: 22, TotalTokens: 33,
		CreatedAt: created, UpdatedAt: updated, StartedAt: &started,
	})
	if err != nil {
		t.Fatal(err)
	}
	return item
}

// assertTaskColumnsEqual 逐列比较 tasks 表除 id 外的 26 列（Task 共 27 个 DB 列，Results 非表列）。
func assertTaskColumnsEqual(t *testing.T, got, want Task) {
	t.Helper()
	gv, wv := reflect.ValueOf(got), reflect.ValueOf(want)
	typ := reflect.TypeOf(Task{})
	compared := 0
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.Name == "ID" || field.Name == "Results" {
			continue
		}
		compared++
		gf, wf := gv.Field(i), wv.Field(i)
		if field.Type == reflect.TypeOf(time.Time{}) {
			if !gf.Interface().(time.Time).Equal(wf.Interface().(time.Time)) {
				t.Errorf("column %s: got %v, want %v", field.Name, gf.Interface(), wf.Interface())
			}
			continue
		}
		if !reflect.DeepEqual(gf.Interface(), wf.Interface()) {
			t.Errorf("column %s: got %#v, want %#v", field.Name, gf.Interface(), wf.Interface())
		}
	}
	if compared != 26 {
		t.Fatalf("compared %d non-ID columns, want 26", compared)
	}
}

func assertTaskUnchangedCols(t *testing.T, before, after Task, cols ...string) {
	t.Helper()
	bv, av := reflect.ValueOf(before), reflect.ValueOf(after)
	for _, col := range cols {
		bf := bv.FieldByName(col)
		af := av.FieldByName(col)
		if !bf.IsValid() {
			t.Fatalf("unknown Task field %s", col)
		}
		if bf.Type() == reflect.TypeOf(time.Time{}) {
			if !bf.Interface().(time.Time).Equal(af.Interface().(time.Time)) {
				t.Errorf("untouched column %s changed: got %v, want %v", col, af.Interface(), bf.Interface())
			}
			continue
		}
		if !reflect.DeepEqual(af.Interface(), bf.Interface()) {
			t.Errorf("untouched column %s changed: got %#v, want %#v", col, af.Interface(), bf.Interface())
		}
	}
}

func TestUpdateTaskRunningMatchesSaveTask(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	narrowRow := seedNarrowUpdateTask(t, repo)
	wideRow := seedNarrowUpdateTask(t, repo)

	started := time.Date(2026, 12, 29, 9, 30, 0, 111000000, time.UTC)
	updated := time.Date(2026, 12, 29, 9, 31, 0, 222000000, time.UTC) // 固定时间，验证不被 autoUpdateTime 覆盖
	build := func(base Task) Task {
		next := base
		next.Status = "running"
		next.Progress = "35%"
		next.StartedAt = &started
		next.UpdatedAt = updated
		return next
	}

	counter := &statementCounter{}
	counter.register(repo)
	if err := repo.UpdateTaskRunning(ctx, build(narrowRow)); err != nil {
		counter.unregister(repo)
		t.Fatal(err)
	}
	counter.unregister(repo)
	if counter.updates != 1 || counter.selects != 0 {
		t.Fatalf("UpdateTaskRunning SQL count = UPDATE %d, SELECT %d; want 1/0", counter.updates, counter.selects)
	}
	if _, err := repo.SaveTask(ctx, build(wideRow)); err != nil {
		t.Fatal(err)
	}

	gotNarrow, err := repo.Task(ctx, narrowRow.OwnerID, narrowRow.ID)
	if err != nil {
		t.Fatal(err)
	}
	gotWide, err := repo.Task(ctx, wideRow.OwnerID, wideRow.ID)
	if err != nil {
		t.Fatal(err)
	}
	assertTaskColumnsEqual(t, gotNarrow, gotWide)
	if !gotNarrow.UpdatedAt.Equal(updated) {
		t.Fatalf("updated_at = %v, want exact item.UpdatedAt %v", gotNarrow.UpdatedAt, updated)
	}
	assertTaskUnchangedCols(t, narrowRow, gotNarrow,
		"ID", "OwnerID", "HistoryID", "TurnID", "Title", "Type", "Prompt", "PromptDeleted",
		"ResultsDeleted", "Model", "Size", "Quality", "OutputCount", "ConversationID", "BaseURL",
		"Error", "AccountEmail", "DurationMS", "InputTokens", "OutputTokens", "TotalTokens", "CreatedAt", "EndedAt")
}

func TestUpdateTaskFinishedMatchesSaveTask(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		status       string
		errText      string
		convID       string
		email        string
		inputTokens  int
		outputTokens int
	}{
		{name: "success", status: "success", errText: "", convID: "conv-success", email: "ok@example.com", inputTokens: 120, outputTokens: 640},
		{name: "image error", status: "error", errText: "content_policy_violation", convID: "conv-err", email: "err@example.com"},
		{name: "non ImageError failure zero fields", status: "error", errText: "n must be between 1 and 4", convID: "", email: "", inputTokens: 0, outputTokens: 0},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			repo := openTestRepo(t)
			ctx := context.Background()
			narrowRow := seedNarrowUpdateTask(t, repo)
			wideRow := seedNarrowUpdateTask(t, repo)

			ended := time.Date(2026, 12, 29, 10, 0, 0, 333000000, time.UTC)
			dur := 4321
			build := func(base Task) Task {
				next := base
				next.Status = scenario.status
				next.Progress = ""
				next.Error = scenario.errText
				next.ConversationID = scenario.convID
				next.AccountEmail = scenario.email
				next.DurationMS = &dur
				next.EndedAt = &ended
				next.UpdatedAt = ended
				next.InputTokens = scenario.inputTokens
				next.OutputTokens = scenario.outputTokens
				next.TotalTokens = scenario.inputTokens + scenario.outputTokens
				return next
			}

			counter := &statementCounter{}
			counter.register(repo)
			if err := repo.UpdateTaskFinished(ctx, build(narrowRow)); err != nil {
				counter.unregister(repo)
				t.Fatal(err)
			}
			counter.unregister(repo)
			if counter.updates != 1 || counter.selects != 0 {
				t.Fatalf("UpdateTaskFinished SQL count = UPDATE %d, SELECT %d; want 1/0", counter.updates, counter.selects)
			}
			if _, err := repo.SaveTask(ctx, build(wideRow)); err != nil {
				t.Fatal(err)
			}

			gotNarrow, err := repo.Task(ctx, narrowRow.OwnerID, narrowRow.ID)
			if err != nil {
				t.Fatal(err)
			}
			gotWide, err := repo.Task(ctx, wideRow.OwnerID, wideRow.ID)
			if err != nil {
				t.Fatal(err)
			}
			assertTaskColumnsEqual(t, gotNarrow, gotWide)
			if !gotNarrow.UpdatedAt.Equal(ended) {
				t.Fatalf("updated_at = %v, want exact item.UpdatedAt %v", gotNarrow.UpdatedAt, ended)
			}
			assertTaskUnchangedCols(t, narrowRow, gotNarrow,
				"ID", "OwnerID", "HistoryID", "TurnID", "Title", "Type", "Prompt", "PromptDeleted",
				"ResultsDeleted", "Model", "Size", "Quality", "OutputCount", "BaseURL", "CreatedAt", "StartedAt")
			if scenario.name == "non ImageError failure zero fields" {
				if gotNarrow.ConversationID != "" || gotNarrow.AccountEmail != "" || gotNarrow.Progress != "" {
					t.Fatalf("zero-value clear failed: conv=%q email=%q progress=%q", gotNarrow.ConversationID, gotNarrow.AccountEmail, gotNarrow.Progress)
				}
			}
		})
	}
}

func TestUpdateTaskZeroValueClearing(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	base := seedNarrowUpdateTask(t, repo)

	runUpd := base
	runUpd.Status = "running"
	runUpd.Progress = ""
	runUpd.StartedAt = nil
	runUpd.UpdatedAt = base.UpdatedAt.Add(time.Minute)
	if err := repo.UpdateTaskRunning(ctx, runUpd); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Task(ctx, base.OwnerID, base.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Progress != "" || got.StartedAt != nil {
		t.Fatalf("UpdateTaskRunning zero clear failed: progress=%q started_at=%v", got.Progress, got.StartedAt)
	}

	finUpd := got
	finUpd.Status = "error"
	finUpd.Progress = ""
	finUpd.Error = "boom"
	finUpd.ConversationID = ""
	finUpd.AccountEmail = ""
	finUpd.DurationMS = nil
	finUpd.EndedAt = nil
	finUpd.UpdatedAt = base.UpdatedAt.Add(2 * time.Minute)
	finUpd.InputTokens, finUpd.OutputTokens, finUpd.TotalTokens = 0, 0, 0
	if err := repo.UpdateTaskFinished(ctx, finUpd); err != nil {
		t.Fatal(err)
	}
	got2, err := repo.Task(ctx, base.OwnerID, base.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got2.Error != "boom" || got2.ConversationID != "" || got2.AccountEmail != "" ||
		got2.DurationMS != nil || got2.EndedAt != nil || got2.InputTokens != 0 || got2.OutputTokens != 0 || got2.TotalTokens != 0 {
		t.Fatalf("UpdateTaskFinished zero clear mismatch: %+v", got2)
	}
	assertTaskUnchangedCols(t, base, got2,
		"OwnerID", "HistoryID", "TurnID", "Title", "Type", "Prompt", "PromptDeleted", "ResultsDeleted",
		"Model", "Size", "Quality", "OutputCount", "BaseURL", "CreatedAt")
}

func TestUpdateTaskNarrowReturnsError(t *testing.T) {
	repo, err := Open("sqlite:///" + filepath.Join(t.TempDir(), "closed.db"))
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := repo.db.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
	item := Task{ID: 1, Status: "running", UpdatedAt: time.Now().UTC()}
	if err := repo.UpdateTaskRunning(context.Background(), item); err == nil {
		t.Fatal("UpdateTaskRunning expected error on closed DB")
	}
	if err := repo.UpdateTaskFinished(context.Background(), item); err == nil {
		t.Fatal("UpdateTaskFinished expected error on closed DB")
	}
}
