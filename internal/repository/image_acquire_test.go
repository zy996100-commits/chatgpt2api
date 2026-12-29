package repository

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// C1 回归：AcquireImageAccount 抢占成功后，SQLite/Postgres 通过 UPDATE ... RETURNING
// 直接拿到整行，消除多余的 AccountByID 回读 SELECT；成功路径应为 1 UPDATE + 1 SELECT
//（候选 SELECT + 抢占 UPDATE），MySQL 等不支持 RETURNING 的方言保留回读路径。
func TestAcquireImageAccountReturningEliminatesReread(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	email := "c1@example.com"
	proxy := "http://127.0.0.1:7890"
	if _, _, err := repo.SaveAccounts(ctx, []Account{{
		AccessToken: "tok-c1", Email: &email, AccountID: "acc-c1", Type: "plus",
		Status: "正常", Proxy: proxy, IsCodex: true, CreatedAt: now.Format(time.RFC3339),
	}}); err != nil {
		t.Fatal(err)
	}

	c := &statementCounter{}
	c.register(repo)
	defer c.unregister(repo)

	lease, ok, err := repo.AcquireImageAccount(ctx, ImageSelectFilter{
		Routes: []string{"web"}, NowUnix: now.Unix(),
	}, 3)
	if err != nil || !ok {
		t.Fatalf("acquire: ok=%v err=%v", ok, err)
	}

	if c.updates != 1 || c.selects != 1 {
		t.Fatalf("AcquireImageAccount: UPDATE=%d SELECT=%d, want 1/1", c.updates, c.selects)
	}

	// 返回租约的字段值与库中账号一致（原 AccountByID 回读提供的字段）
	if lease.AccountID == 0 || lease.Email != email || lease.AccessToken != "tok-c1" ||
		lease.AccountIDHeader != "acc-c1" || lease.Proxy != proxy || lease.Type != "plus" || !lease.IsCodex {
		t.Fatalf("lease fields mismatch: %+v", lease)
	}
	if lease.UsesUpload || lease.ImageProbing || lease.UploadProbing || lease.AcquiredAt != now.Unix() {
		t.Fatalf("lease probing/upload flags mismatch: %+v", lease)
	}

	// 释放租约，避免 image_inflight 计数泄漏到同库的其他用例
	if _, err := repo.FinishImageLease(ctx, lease, ImageOutcome{Kind: ImageOutcomeReleaseOnly, Now: now}); err != nil {
		t.Fatal(err)
	}
}

// C1 回归：无任何满足条件的账号时，AcquireImageAccount 返回 ok=false 且不带错误。
func TestAcquireImageAccountNoAvailable(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	lease, ok, err := repo.AcquireImageAccount(ctx, ImageSelectFilter{
		Routes: []string{"web"}, NowUnix: now.Unix(),
	}, 3)
	if err != nil || ok {
		t.Fatalf("empty pool: ok=%v err=%v lease=%+v", ok, err, lease)
	}

	// 账号存在但处于生图冷却中：同样无可用租约
	email := "cool@example.com"
	if _, _, err := repo.SaveAccounts(ctx, []Account{{
		AccessToken: "tok", Email: &email, Type: "plus", Status: "正常", CreatedAt: now.Format(time.RFC3339),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.UpdateAccount(ctx, email, map[string]any{"image_cooldown_until": now.Add(10 * time.Minute).Unix()}); err != nil {
		t.Fatal(err)
	}
	lease, ok, err = repo.AcquireImageAccount(ctx, ImageSelectFilter{
		Routes: []string{"web"}, NowUnix: now.Unix(),
	}, 3)
	if err != nil || ok {
		t.Fatalf("cooling account: ok=%v err=%v lease=%+v", ok, err, lease)
	}
}

// C1 回归：RETURNING 改造后 CAS 并发语义不变——满并发时后来的抢占者必须被拒，
// 释放一个槽位后恰好还能再放行一个。
func TestAcquireImageAccountReturningKeepsCASConcurrency(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 11, 0, 0, 0, time.UTC)
	email := "cas@example.com"
	if _, _, err := repo.SaveAccounts(ctx, []Account{{
		AccessToken: "tok", Email: &email, Type: "plus", Status: "正常", CreatedAt: now.Format(time.RFC3339),
	}}); err != nil {
		t.Fatal(err)
	}
	filter := ImageSelectFilter{Routes: []string{"web"}, NowUnix: now.Unix()}

	const concurrency = 2
	first, ok, err := repo.AcquireImageAccount(ctx, filter, concurrency)
	if err != nil || !ok {
		t.Fatalf("first acquire: ok=%v err=%v", ok, err)
	}
	second, ok, err := repo.AcquireImageAccount(ctx, filter, concurrency)
	if err != nil || !ok {
		t.Fatalf("second acquire: ok=%v err=%v", ok, err)
	}

	// 第三个抢占者必须因 image_inflight 达到并发上限而失败
	var rejected atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, ok, err := repo.AcquireImageAccount(ctx, filter, concurrency)
			if err != nil {
				t.Errorf("acquire err: %v", err)
				return
			}
			if !ok {
				rejected.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if rejected.Load() != 4 {
		t.Fatalf("CAS semantics broken: rejected=%d, want 4", rejected.Load())
	}

	// 释放一个槽位后恰好再放行一个，且租约指向同一账号
	if _, err := repo.FinishImageLease(ctx, first, ImageOutcome{Kind: ImageOutcomeReleaseOnly, Now: now}); err != nil {
		t.Fatal(err)
	}
	third, ok, err := repo.AcquireImageAccount(ctx, filter, concurrency)
	if err != nil || !ok {
		t.Fatalf("after release: ok=%v err=%v", ok, err)
	}
	if third.AccountID != first.AccountID || third.AccountID != second.AccountID {
		t.Fatalf("lease account mismatch: %+v %+v %+v", first, second, third)
	}

	// 收尾释放剩余在途
	if _, err := repo.FinishImageLease(ctx, second, ImageOutcome{Kind: ImageOutcomeReleaseOnly, Now: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.FinishImageLease(ctx, third, ImageOutcome{Kind: ImageOutcomeReleaseOnly, Now: now}); err != nil {
		t.Fatal(err)
	}
	after, err := repo.AccountByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	if after.ImageInflight != 0 {
		t.Fatalf("inflight leaked: %+v", after)
	}
}
