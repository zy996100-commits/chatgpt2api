package repository

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type finishSQLCounter struct {
	logger.Interface
	selects int
	updates int
}

func (c *finishSQLCounter) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	sql, _ := fc()
	fields := strings.Fields(sql)
	if len(fields) > 0 {
		switch strings.ToUpper(fields[0]) {
		case "SELECT":
			c.selects++
		case "UPDATE":
			c.updates++
		}
	}
	if c.Interface != nil {
		c.Interface.Trace(ctx, begin, fc, err)
	}
}

func measureFinishLease(repo *Repository) (*finishSQLCounter, *Repository) {
	counter := &finishSQLCounter{Interface: logger.Default.LogMode(logger.Silent)}
	db := repo.DBForTest().Session(&gorm.Session{Logger: counter})
	return counter, &Repository{db: db}
}

func TestFinishImageLeaseMainPathReturningFieldsAndNoSelect(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	coolUntil := now.Add(time.Hour).Unix()

	cases := []struct {
		name       string
		lease      ImageLease
		outcome    ImageOutcome
		pre        map[string]any
		checkField func(t *testing.T, got Account)
	}{
		{
			name:    "success normal",
			lease:   ImageLease{UsesUpload: true, AcquiredAt: now.Add(-time.Second).Unix()},
			outcome: ImageOutcome{Kind: ImageOutcomeSuccess, Now: now},
			pre:     map[string]any{"image_inflight": 2, "upload_inflight": 1, "success": 3, "daily_image_date": ShanghaiDay(now), "daily_image_count": 4, "access_token": "keep-token"},
			checkField: func(t *testing.T, got Account) {
				t.Helper()
				if got.ImageInflight != 1 || got.UploadInflight != 0 || got.Success != 4 || got.Fail != 0 || got.DailyImageCount != 5 || got.DailyImageDate != ShanghaiDay(now) || got.AccessToken != "keep-token" || got.LastUsedAt == nil || *got.LastUsedAt != now.Format(time.RFC3339) {
					t.Fatalf("unexpected success account: %+v", got)
				}
			},
		},
		{
			name:    "success probe clears cooldown",
			lease:   ImageLease{ImageProbing: true, SnapImageCooldown: 1, AcquiredAt: now.Add(-time.Second).Unix()},
			outcome: ImageOutcome{Kind: ImageOutcomeSuccess, Now: now},
			pre:     map[string]any{"image_inflight": 1, "image_cooldown_until": 1, "image_cooldown_streak": 4, "cooldown_reason": "probe"},
			checkField: func(t *testing.T, got Account) {
				t.Helper()
				if got.ImageInflight != 0 || got.ImageCooldownUntil != 0 || got.ImageCooldownStreak != 0 || got.CooldownReason != nil || got.Success != 1 {
					t.Fatalf("expected probe cooldown cleared: %+v", got)
				}
			},
		},
		{
			name:    "success inflight does not clear sibling cooldown",
			lease:   ImageLease{AcquiredAt: now.Add(-time.Second).Unix()},
			outcome: ImageOutcome{Kind: ImageOutcomeSuccess, Now: now},
			pre:     map[string]any{"image_inflight": 1, "image_cooldown_until": coolUntil, "cooldown_reason": "429"},
			checkField: func(t *testing.T, got Account) {
				t.Helper()
				if got.ImageInflight != 0 || got.ImageCooldownUntil != coolUntil || got.CooldownReason == nil || *got.CooldownReason != "429" {
					t.Fatalf("expected sibling cooldown preserved: %+v", got)
				}
			},
		},
		{
			name:    "429 cooldown",
			lease:   ImageLease{AcquiredAt: now.Add(-time.Second).Unix()},
			outcome: ImageOutcome{Kind: ImageOutcomeImageCooldown, CooldownUntil: now.Add(30 * time.Minute).Unix(), Reason: "429 rate limit", Now: now},
			pre:     map[string]any{"image_inflight": 2},
			checkField: func(t *testing.T, got Account) {
				t.Helper()
				if got.ImageInflight != 1 || got.Fail != 1 || got.ImageCooldownUntil != now.Add(30*time.Minute).Unix() || got.ImageCooldownStreak != 1 || got.CooldownReason == nil || *got.CooldownReason != "429 rate limit" {
					t.Fatalf("unexpected 429 cooldown account: %+v", got)
				}
			},
		},
		{
			name:    "fail",
			lease:   ImageLease{UsesUpload: true, AcquiredAt: now.Add(-time.Second).Unix()},
			outcome: ImageOutcome{Kind: ImageOutcomeFail, Now: now},
			pre:     map[string]any{"image_inflight": 1, "upload_inflight": 1, "fail": 2},
			checkField: func(t *testing.T, got Account) {
				t.Helper()
				if got.ImageInflight != 0 || got.UploadInflight != 0 || got.Fail != 3 || got.Success != 0 || got.ImageCooldownUntil != 0 {
					t.Fatalf("unexpected fail account: %+v", got)
				}
			},
		},
		{
			name:    "release only",
			lease:   ImageLease{UsesUpload: true, AcquiredAt: now.Add(-time.Second).Unix()},
			outcome: ImageOutcome{Kind: ImageOutcomeReleaseOnly, Now: now},
			pre:     map[string]any{"image_inflight": 2, "upload_inflight": 1, "success": 7},
			checkField: func(t *testing.T, got Account) {
				t.Helper()
				if got.ImageInflight != 1 || got.UploadInflight != 0 || got.Success != 7 || got.Fail != 0 {
					t.Fatalf("unexpected release-only account: %+v", got)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := openTestRepo(t)
			email := "finish@example.com"
			_, _, err := repo.SaveAccounts(ctx, []Account{{AccessToken: "tok", Email: &email, AccountID: "acc", Type: "free", Status: "正常", CreatedAt: now.Add(-time.Hour).Format(time.RFC3339)}})
			if err != nil {
				t.Fatal(err)
			}
			acct, err := repo.AccountByEmail(ctx, email)
			if err != nil {
				t.Fatal(err)
			}
			if err := repo.DBForTest().Model(&Account{}).Where("id = ?", acct.ID).Updates(tc.pre).Error; err != nil {
				t.Fatal(err)
			}

			lease := tc.lease
			lease.AccountID = acct.ID
			counter, mrepo := measureFinishLease(repo)
			got, err := mrepo.FinishImageLease(ctx, lease, tc.outcome)
			if err != nil {
				t.Fatal(err)
			}
			tc.checkField(t, got)
			persisted, err := repo.AccountByID(ctx, acct.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.ImageInflight != persisted.ImageInflight || got.UploadInflight != persisted.UploadInflight || got.Success != persisted.Success || got.Fail != persisted.Fail || got.ImageCooldownUntil != persisted.ImageCooldownUntil || got.UploadCooldownUntil != persisted.UploadCooldownUntil || got.ImageCooldownStreak != persisted.ImageCooldownStreak || got.DailyImageCount != persisted.DailyImageCount {
				t.Fatalf("returned account mismatch persisted row: got %+v, persisted %+v", got, persisted)
			}

			if counter.selects != 0 {
				t.Fatalf("select count = %d, want 0", counter.selects)
			}
			wantUpdates := 2
			if tc.outcome.Kind == ImageOutcomeReleaseOnly {
				wantUpdates = 1
			}
			if counter.updates != wantUpdates {
				t.Fatalf("update count = %d, want %d", counter.updates, wantUpdates)
			}
		})
	}
}

func TestFinishImageLeaseInflightZeroIdempotentAndDeletedAccount(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	t.Run("inflight zero idempotent", func(t *testing.T) {
		repo := openTestRepo(t)
		email := "zero@example.com"
		_, _, err := repo.SaveAccounts(ctx, []Account{{AccessToken: "tok", Email: &email, AccountID: "acc", Type: "free", Status: "正常", CreatedAt: now.Format(time.RFC3339)}})
		if err != nil {
			t.Fatal(err)
		}
		acct, err := repo.AccountByEmail(ctx, email)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.DBForTest().Model(&Account{}).Where("id = ?", acct.ID).Updates(map[string]any{"image_inflight": 0, "success": 5, "fail": 2}).Error; err != nil {
			t.Fatal(err)
		}
		before, _ := repo.AccountByID(ctx, acct.ID)

		got, err := repo.FinishImageLease(ctx, ImageLease{AccountID: acct.ID}, ImageOutcome{Kind: ImageOutcomeSuccess, Now: now})
		if err != nil {
			t.Fatalf("expected nil error for inflight=0, got %v", err)
		}
		if got.ID != before.ID || got.Success != 5 || got.Fail != 2 || got.ImageInflight != 0 || got.DailyImageCount != before.DailyImageCount || (got.LastUsedAt == nil) != (before.LastUsedAt == nil) {
			t.Fatalf("expected unchanged current row, got %+v before %+v", got, before)
		}
		persisted, _ := repo.AccountByID(ctx, acct.ID)
		if persisted.Success != 5 || persisted.Fail != 2 {
			t.Fatalf("inflight=0 must not double count: %+v", persisted)
		}
	})

	t.Run("deleted account returns gorm ErrRecordNotFound", func(t *testing.T) {
		repo := openTestRepo(t)
		email := "gone@example.com"
		_, _, err := repo.SaveAccounts(ctx, []Account{{AccessToken: "tok", Email: &email, AccountID: "acc", Type: "free", Status: "正常", CreatedAt: now.Format(time.RFC3339)}})
		if err != nil {
			t.Fatal(err)
		}
		acct, err := repo.AccountByEmail(ctx, email)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.DBForTest().Delete(&Account{}, acct.ID).Error; err != nil {
			t.Fatal(err)
		}

		got, err := repo.FinishImageLease(ctx, ImageLease{AccountID: acct.ID}, ImageOutcome{Kind: ImageOutcomeSuccess, Now: now})
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			t.Fatalf("expected gorm.ErrRecordNotFound, got %v", err)
		}
		if errors.Is(err, ErrNotFound) {
			t.Fatalf("must not map to repository.ErrNotFound, got %v", err)
		}
		if got.ID != 0 {
			t.Fatalf("expected zero account on missing row, got %+v", got)
		}
	})
}

func TestFinishImageLeaseRollbackOnSecondUpdateFailure(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	repo := openTestRepo(t)
	email := "rollback@example.com"
	_, _, err := repo.SaveAccounts(ctx, []Account{{AccessToken: "tok", Email: &email, AccountID: "acc", Type: "free", Status: "正常", CreatedAt: now.Format(time.RFC3339)}})
	if err != nil {
		t.Fatal(err)
	}
	acct, err := repo.AccountByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.DBForTest().Model(&Account{}).Where("id = ?", acct.ID).Updates(map[string]any{"image_inflight": 2, "upload_inflight": 2, "success": 1, "fail": 1}).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.DBForTest().Exec(`
		CREATE TRIGGER e1_fail_second_update BEFORE UPDATE ON accounts
		WHEN NEW.fail <> OLD.fail
		BEGIN
			SELECT RAISE(ABORT, 'forced second update failure');
		END
	`).Error; err != nil {
		t.Fatal(err)
	}

	_, mrepo := measureFinishLease(repo)
	_, err = mrepo.FinishImageLease(ctx, ImageLease{AccountID: acct.ID, UsesUpload: true}, ImageOutcome{Kind: ImageOutcomeFail, Now: now})
	if err == nil {
		t.Fatal("expected error from forced second UPDATE failure")
	}

	persisted, err := repo.AccountByID(ctx, acct.ID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.ImageInflight != 2 || persisted.UploadInflight != 2 || persisted.Fail != 1 || persisted.Success != 1 {
		t.Fatalf("transaction must roll back first UPDATE, got %+v", persisted)
	}
}
