package repository

import (
	"context"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

// statementCounter 通过 GORM callback 统计目标方法一次调用产生的 SQL 语句数。
type statementCounter struct {
	updates int
	selects int
}

func (c *statementCounter) register(r *Repository) {
	r.db.Callback().Update().After("gorm:update").Register("audit:count_update", func(db *gorm.DB) {
		if strings.HasPrefix(strings.TrimSpace(db.Statement.SQL.String()), "UPDATE") {
			c.updates++
		}
	})
	r.db.Callback().Query().After("gorm:query").Register("audit:count_query", func(db *gorm.DB) {
		if strings.HasPrefix(strings.TrimSpace(db.Statement.SQL.String()), "SELECT") {
			c.selects++
		}
	})
}

func (c *statementCounter) unregister(r *Repository) {
	_ = r.db.Callback().Update().Remove("audit:count_update")
	_ = r.db.Callback().Query().Remove("audit:count_query")
}

// TestUpdateAccountNoWriteThenRead 回归 A9：sqlite 下写后必读消除为 UPDATE ... RETURNING，
// 一次调用只产生 UPDATE，不再产生回读 SELECT；返回值、ErrNotFound 与冲突语义与原行为一致。
func TestUpdateAccountNoWriteThenRead(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	email := "a9@example.com"
	account := Account{AccessToken: "tok", Email: &email, AccountID: "acc", Type: "free", Status: "正常", Quota: 7, Remaining: 3, CreatedAt: time.Now().UTC().Format(time.RFC3339)}
	if _, _, err := repo.SaveAccounts(ctx, []Account{account}); err != nil {
		t.Fatal(err)
	}

	measure := func(fn func() error) (int, int, error) {
		c := &statementCounter{}
		c.register(repo)
		defer c.unregister(repo)
		err := fn()
		return c.updates, c.selects, err
	}

	// UpdateAccount 命中：1 UPDATE + 0 SELECT，返回更新后的整行（含未触碰字段）
	updates, selects, err := measure(func() error {
		item, err := repo.UpdateAccount(ctx, email, map[string]any{"quota": 42})
		if err != nil {
			return err
		}
		if item.Quota != 42 || item.Remaining != 3 || item.AccessToken != "tok" || item.Email == nil || *item.Email != email {
			t.Fatalf("UpdateAccount returned unexpected item: %+v", item)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if updates != 1 || selects != 0 {
		t.Fatalf("UpdateAccount: UPDATE=%d SELECT=%d, want 1/0", updates, selects)
	}

	// UpdateAccount 未命中：ErrNotFound 语义不变，无回读
	updates, selects, err = measure(func() error {
		_, err := repo.UpdateAccount(ctx, "nobody@example.com", map[string]any{"quota": 1})
		if err != ErrNotFound {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		return nil
	})
	if updates != 1 || selects != 0 {
		t.Fatalf("UpdateAccount/not-found: UPDATE=%d SELECT=%d, want 1/0", updates, selects)
	}

	// ReplaceAccountToken 命中：1 UPDATE + 0 SELECT，email 改写后仍返回新行
	newEmail := "a9-new@example.com"
	item, err := repo.AccountByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	item.AccessToken = "tok-new"
	item.Email = &newEmail
	updates, selects, err = measure(func() error {
		saved, err := repo.ReplaceAccountToken(ctx, email, item)
		if err != nil {
			return err
		}
		if saved.AccessToken != "tok-new" || saved.Email == nil || *saved.Email != newEmail || saved.Remaining != 3 {
			t.Fatalf("ReplaceAccountToken returned unexpected item: %+v", saved)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if updates != 1 || selects != 0 {
		t.Fatalf("ReplaceAccountToken: UPDATE=%d SELECT=%d, want 1/0", updates, selects)
	}
	email = "a9-new@example.com"

	// ReplaceAccountToken 未命中：ErrNotFound
	if _, err := repo.ReplaceAccountToken(ctx, "nobody@example.com", Account{}); err != ErrNotFound {
		t.Fatalf("ReplaceAccountToken err = %v, want ErrNotFound", err)
	}

	// ReplaceAccountTokenIfMatches 命中：1 UPDATE + 0 SELECT，返回写入后的行
	current, err := repo.AccountByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	matched := current
	matched.AccessToken = "tok-m1"
	updates, selects, err = measure(func() error {
		saved, replaced, err := repo.ReplaceAccountTokenIfMatches(ctx, current.ID, current.AccessToken, matched)
		if err != nil {
			return err
		}
		if !replaced || saved.AccessToken != "tok-m1" || saved.Remaining != 3 {
			t.Fatalf("IfMatches saved=%+v replaced=%v", saved, replaced)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if updates != 1 || selects != 0 {
		t.Fatalf("IfMatches/match: UPDATE=%d SELECT=%d, want 1/0", updates, selects)
	}

	// ReplaceAccountTokenIfMatches 冲突：不写入，返回数据库当前行（原行为保留回读）
	conflict := current
	conflict.AccessToken = "tok-should-not-win"
	updates, selects, err = measure(func() error {
		saved, replaced, err := repo.ReplaceAccountTokenIfMatches(ctx, current.ID, "stale-old-token", conflict)
		if err != nil {
			return err
		}
		if replaced {
			t.Fatal("conflict should not replace")
		}
		if saved.AccessToken != "tok-m1" {
			t.Fatalf("conflict should return current row, got %q", saved.AccessToken)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if updates != 1 || selects != 1 {
		t.Fatalf("IfMatches/conflict: UPDATE=%d SELECT=%d, want 1/1", updates, selects)
	}

	// 错误处理：类型错误的值依旧报错且不产生回读
	updates, selects, err = measure(func() error {
		_, err := repo.UpdateAccount(ctx, email, map[string]any{"quota": "not-an-int"})
		return err
	})
	if err == nil {
		t.Fatal("expected error for invalid value")
	}
	if selects != 0 {
		t.Fatalf("error path: SELECT=%d, want 0", selects)
	}
	_ = updates
}
