package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/basketikun/chatgpt2api/internal/config"
	"github.com/basketikun/chatgpt2api/internal/repository"
)

func newRunImageService(t *testing.T, storageBlocked bool) (*TaskService, *repository.Repository, string, string) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "run_image.db")
	repo, err := repository.Open("sqlite:///" + dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })

	cfg := &config.Config{
		DefaultModel:   "gpt-6-2",
		ImageModelName: "gpt-image-2.6",
		Image: config.ImageSettings{
			AccountConcurrency:     3,
			AccountRetries:         1,
			PollTimeoutSeconds:     2,
			PollIntervalSeconds:    0.05,
			PollInitialWaitSeconds: 0.01,
			Storage:                config.ImageStorage{Mode: "local"},
		},
	}
	proxy := NewProxyService(cfg)
	stub := &multiAccountWebStub{behaviorByTok: map[string]string{}}
	proxy.tlsClient["|300"] = stub
	proxy.tlsClient["|180"] = stub

	email := "run-image@example.test"
	tok := makeJWT(email, "plus", "client-test", time.Now().Add(48*time.Hour))
	stub.behaviorByTok[tok] = "ok"
	accounts := NewAccountService(repo, proxy)
	if _, _, _, _, err := accounts.Add(context.Background(), []repository.Account{{AccessToken: tok}}); err != nil {
		t.Fatal(err)
	}

	images := NewImageService(repo, cfg)
	if storageBlocked {
		blocker := filepath.Join(dir, "not-a-dir")
		if err := os.WriteFile(blocker, []byte("block"), 0644); err != nil {
			t.Fatal(err)
		}
		images.root = filepath.Join(blocker, "images")
	} else {
		images.root = t.TempDir()
	}
	ai := NewAIService(accounts, nil, images, NewLogService(repo), proxy, cfg)
	return NewTaskService(repo, ai, cfg), repo, dbPath, email
}

func assertRunImageUntouched(t *testing.T, before, after repository.Task) {
	t.Helper()
	if after.OwnerID != before.OwnerID || after.Title != before.Title || after.Type != before.Type ||
		after.Prompt != before.Prompt || after.Model != before.Model || after.Size != before.Size ||
		after.Quality != before.Quality || after.OutputCount != before.OutputCount || after.BaseURL != before.BaseURL ||
		!after.CreatedAt.Equal(before.CreatedAt) || after.PromptDeleted != before.PromptDeleted || after.ResultsDeleted != before.ResultsDeleted {
		t.Fatalf("untouched task columns changed:\nbefore=%+v\nafter=%+v", before, after)
	}
	if (before.HistoryID == nil) != (after.HistoryID == nil) || (before.HistoryID != nil && *before.HistoryID != *after.HistoryID) ||
		(before.TurnID == nil) != (after.TurnID == nil) || (before.TurnID != nil && *before.TurnID != *after.TurnID) {
		t.Fatalf("history_id/turn_id changed: before=%v/%v after=%v/%v", before.HistoryID, before.TurnID, after.HistoryID, after.TurnID)
	}
	if after.StartedAt == nil || after.EndedAt == nil || after.DurationMS == nil {
		t.Fatalf("started_at/ended_at/duration_ms not populated: %+v", after)
	}
}

func TestRunImageNonImageErrorFailureUsesNarrowUpdates(t *testing.T) {
	svc, repo, dbPath, _ := newRunImageService(t, false)
	counter := installTaskWriteCounter(t, dbPath)
	ctx := context.Background()

	hid, tid := int64(77), int64(88)
	now := time.Now().UTC()
	seeded, err := repo.SaveTask(ctx, repository.Task{
		OwnerID: "key-run", HistoryID: &hid, TurnID: &tid, Title: "non-image-err",
		Type: "image_generation", Status: "queued", Prompt: "画一颗苹果", Model: "gpt-image-2.6",
		Size: "1024x1024", Quality: "high", OutputCount: 1, BaseURL: "http://localhost:8000",
		ConversationID: "keep-conv", AccountEmail: "keep@example.com",
		CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}

	counter.reset(t)
	svc.runImage(Identity{ID: seeded.OwnerID, Name: seeded.OwnerID}, seeded, ImageRequest{Prompt: seeded.Prompt, Model: "gpt-image-2.6", Count: 5, BaseURL: seeded.BaseURL})
	inserts, updates := counter.counts(t)
	if inserts != 0 || updates != 2 {
		t.Fatalf("non-ImageError failure task writes = %d inserts, %d updates; want 0/2 (running + final)", inserts, updates)
	}

	final := waitForTerminalTask(t, repo, seeded.OwnerID, seeded.ID)
	if final.Status != "error" || final.Error != "n must be between 1 and 4" || final.Progress != "" {
		t.Fatalf("final status/error/progress = %q/%q/%q", final.Status, final.Error, final.Progress)
	}
	if final.ConversationID != "keep-conv" || final.AccountEmail != "keep@example.com" {
		t.Fatalf("non-ImageError failure overwrote conversation/email: %q/%q", final.ConversationID, final.AccountEmail)
	}
	assertRunImageUntouched(t, seeded, final)
}

func TestRunImageImageErrorFailureWritesConversationAndAccount(t *testing.T) {
	svc, repo, dbPath, email := newRunImageService(t, true)
	counter := installTaskWriteCounter(t, dbPath)
	ctx := context.Background()

	hid, tid := int64(77), int64(88)
	now := time.Now().UTC()
	seeded, err := repo.SaveTask(ctx, repository.Task{
		OwnerID: "key-run", HistoryID: &hid, TurnID: &tid, Title: "image-err",
		Type: "image_generation", Status: "queued", Prompt: "画一座灯塔", Model: "gpt-image-2.6",
		Size: "1024x1024", Quality: "high", OutputCount: 1, BaseURL: "http://localhost:8000",
		Progress: "42%", CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}

	counter.reset(t)
	svc.runImage(Identity{ID: seeded.OwnerID, Name: seeded.OwnerID}, seeded, ImageRequest{Prompt: seeded.Prompt, Model: "gpt-image-2.6", Count: 1, Size: seeded.Size, Quality: seeded.Quality, BaseURL: seeded.BaseURL})
	inserts, updates := counter.counts(t)
	if inserts != 0 || updates != 2 {
		t.Fatalf("ImageError failure task writes = %d inserts, %d updates; want 0/2 (running + final)", inserts, updates)
	}

	final := waitForTerminalTask(t, repo, seeded.OwnerID, seeded.ID)
	if final.Status != "error" || final.Error == "" || final.Progress != "" {
		t.Fatalf("final status/error/progress = %q/%q/%q; want ImageError", final.Status, final.Error, final.Progress)
	}
	if final.AccountEmail != email || final.ConversationID == "" {
		t.Fatalf("ImageError fields not persisted: account_email=%q conversation_id=%q, want email=%q non-empty conv", final.AccountEmail, final.ConversationID, email)
	}
	assertRunImageUntouched(t, seeded, final)
}

func TestRunImageSuccessUsesNarrowUpdatesAndPersistsResults(t *testing.T) {
	svc, repo, dbPath, _ := newRunImageService(t, false)
	counter := installTaskWriteCounter(t, dbPath)
	ctx := context.Background()

	hid, tid := int64(99), int64(101)
	now := time.Now().UTC()
	seeded, err := repo.SaveTask(ctx, repository.Task{
		OwnerID: "key-run", HistoryID: &hid, TurnID: &tid, Title: "success-task",
		Type: "image_generation", Status: "queued", Prompt: "画一片星空", Model: "gpt-image-2.6",
		Size: "1024x1024", Quality: "high", OutputCount: 1, BaseURL: "http://localhost:8000",
		Progress: "10%", CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}

	counter.reset(t)
	svc.runImage(Identity{ID: seeded.OwnerID, Name: seeded.OwnerID}, seeded, ImageRequest{Prompt: seeded.Prompt, Model: "gpt-image-2.6", Count: 1, Size: seeded.Size, Quality: seeded.Quality, BaseURL: seeded.BaseURL})
	inserts, updates := counter.counts(t)
	if inserts != 0 || updates != 2 {
		t.Fatalf("success task writes = %d inserts, %d updates on tasks; want 0/2 (running + final)", inserts, updates)
	}

	final := waitForTerminalTask(t, repo, seeded.OwnerID, seeded.ID)
	if final.Status != "success" || final.Error != "" || final.Progress != "" {
		t.Fatalf("final status/error/progress = %q/%q/%q; want success", final.Status, final.Error, final.Progress)
	}
	if final.InputTokens <= 0 || final.TotalTokens != final.InputTokens+final.OutputTokens || final.OutputTokens <= 0 {
		t.Fatalf("success tokens not persisted: in=%d out=%d total=%d", final.InputTokens, final.OutputTokens, final.TotalTokens)
	}
	if len(final.Results) != 1 {
		t.Fatalf("task results len = %d, want 1", len(final.Results))
	}
	assertRunImageUntouched(t, seeded, final)
}
