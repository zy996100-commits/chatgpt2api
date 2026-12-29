package repository

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTaskTitle(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	now := time.Now().UTC()
	item, err := repo.SaveTask(ctx, Task{OwnerID: "owner-a", Title: "历史任务标题", Type: "image_generation", Status: "success", Prompt: "p", Model: "m", CreatedAt: now, UpdatedAt: now})
	if err != nil {
		t.Fatal(err)
	}

	title, err := repo.TaskTitle(ctx, "owner-a", item.ID)
	if err != nil || title != item.Title {
		t.Fatalf("TaskTitle = %q, %v; want %q, nil", title, err, item.Title)
	}

	for _, tc := range []struct {
		name    string
		ownerID string
		id      int64
	}{
		{name: "cross owner", ownerID: "owner-b", id: item.ID},
		{name: "not found", ownerID: "owner-a", id: item.ID + 999},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := repo.TaskTitle(ctx, tc.ownerID, tc.id)
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("err = %v, want ErrNotFound", err)
			}
			if got != "" {
				t.Fatalf("title = %q, want empty on ErrNotFound", got)
			}
		})
	}
}
