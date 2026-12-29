package handler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/basketikun/chatgpt2api/internal/config"
	"github.com/basketikun/chatgpt2api/internal/repository"
	"github.com/basketikun/chatgpt2api/internal/service"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type accountUpdateTestEnv struct {
	engine    *gin.Engine
	repo      *repository.Repository
	service   *service.AccountService
	dailyLim  int
	adminAuth string
	userAuth  string
}

func setupAccountUpdateTestEnv(t *testing.T) *accountUpdateTestEnv {
	t.Helper()
	gin.SetMode(gin.TestMode)
	t.Chdir(t.TempDir())
	t.Setenv("CHATGPT2API_AUTH_KEY", "test-admin")
	t.Setenv("DATABASE_URL", "sqlite:///data/update_test.db")

	if err := os.WriteFile("config.yaml", []byte("image:\n  account_daily_limit: 20\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	repo, err := repository.Open(cfg.DatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })

	userKey := "sk-update-user-key"
	if err := repo.SaveAPIKey(context.Background(), repository.APIKey{
		ID:        "key-update-user",
		Key:       userKey,
		Name:      "user",
		Role:      "user",
		Enabled:   true,
		CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	proxySvc := service.NewProxyService(cfg)
	accountSvc := service.NewAccountService(repo, proxySvc)
	authSvc := service.NewAuthService(repo, cfg.APIKey)

	engine := gin.New()
	admin := engine.Group("/api", Identity(authSvc), Admin)
	NewAccountHandler(accountSvc).RegisterRoutes(admin)

	return &accountUpdateTestEnv{
		engine:    engine,
		repo:      repo,
		service:   accountSvc,
		dailyLim:  accountSvc.DailyLimit(),
		adminAuth: "Bearer test-admin",
		userAuth:  "Bearer " + userKey,
	}
}

func (e *accountUpdateTestEnv) seedAccounts(t *testing.T) []repository.Account {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	coolUntil := now.Add(30 * time.Minute).Unix()
	strPtr := func(s string) *string { return &s }
	accounts := []repository.Account{
		{AccessToken: makeHandlerJWT("b-plus@example.com", "plus"), Email: strPtr("b-plus@example.com"), Type: "plus", Status: "正常", Quota: 10, Remaining: 8, ImageCooldownUntil: coolUntil, CooldownReason: strPtr("生图限流"), DailyImageCount: 4, DailyImageDate: repository.ShanghaiDay(now), Proxy: "http://127.0.0.1:8001", CreatedAt: now.Format(time.RFC3339)},
		{AccessToken: makeHandlerJWT("a-free@example.com", "free"), Email: strPtr("a-free@example.com"), Type: "free", Status: "正常", Quota: 5, Remaining: 5, CreatedAt: now.Add(-time.Minute).Format(time.RFC3339)},
		{AccessToken: makeHandlerJWT("c-team@example.com", "team"), Email: strPtr("c-team@example.com"), Type: "team", Status: "禁用", Quota: 30, Remaining: 12, CreatedAt: now.Add(-2 * time.Minute).Format(time.RFC3339)},
	}
	if _, _, err := e.repo.SaveAccounts(ctx, accounts); err != nil {
		t.Fatal(err)
	}
	all, err := e.repo.Accounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return all
}

func (e *accountUpdateTestEnv) postUpdate(auth string, body map[string]any) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/accounts/update", bytes.NewReader(raw))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	e.engine.ServeHTTP(rec, req)
	return rec
}

type accountSQLCapture struct {
	mu   sync.Mutex
	sqls []string
}

func (c *accountSQLCapture) record(db *gorm.DB) {
	c.mu.Lock()
	c.sqls = append(c.sqls, db.Statement.SQL.String())
	c.mu.Unlock()
}

func (c *accountSQLCapture) reset() {
	c.mu.Lock()
	c.sqls = nil
	c.mu.Unlock()
}

func (c *accountSQLCapture) snapshot() (all []string, selects []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	all = append([]string(nil), c.sqls...)
	for _, s := range all {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(s)), "SELECT") {
			selects = append(selects, s)
		}
	}
	return all, selects
}

func TestAccountUpdateListAllReadback(t *testing.T) {
	env := setupAccountUpdateTestEnv(t)
	seeded := env.seedAccounts(t)
	target := seeded[0]

	capture := &accountSQLCapture{}
	db := env.repo.DBForTest()
	if err := db.Callback().Query().After("gorm:query").Register("test_update_capture_query", capture.record); err != nil {
		t.Fatal(err)
	}
	if err := db.Callback().Update().After("gorm:update").Register("test_update_capture_update", capture.record); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Callback().Query().Remove("test_update_capture_query")
		_ = db.Callback().Update().Remove("test_update_capture_update")
	})

	capture.reset()
	rec := env.postUpdate(env.adminAuth, map[string]any{
		"access_token": target.AccessToken,
		"quota":        42,
		"proxy":        "http://127.0.0.1:9000",
	})
	allSQL, selectSQL := capture.snapshot()
	t.Logf("POST /api/accounts/update SQL count=%d SELECT=%d", len(allSQL), len(selectSQL))
	for i, s := range allSQL {
		t.Logf("  SQL[%d]: %s", i, s)
	}

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var topKeys map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &topKeys); err != nil {
		t.Fatal(err)
	}
	if _, ok := topKeys["item"]; !ok {
		t.Fatalf("top-level missing item: %s", rec.Body.String())
	}
	if _, ok := topKeys["items"]; !ok {
		t.Fatalf("top-level missing items: %s", rec.Body.String())
	}
	if string(topKeys["items"]) == "null" {
		t.Fatalf("items must be array, got null")
	}
	if len(topKeys) != 2 {
		t.Fatalf("top-level keys=%v, want exactly [item items]", topKeys)
	}

	var resp struct {
		Item  AccountResponse   `json:"item"`
		Items []AccountResponse `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}

	wantAll, err := env.repo.Accounts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Items) != len(wantAll) {
		t.Fatalf("len(items)=%d, want %d", len(resp.Items), len(wantAll))
	}
	var gotOrder, wantOrder []string
	for i, item := range resp.Items {
		gotOrder = append(gotOrder, *item.Email)
		wantOrder = append(wantOrder, *wantAll[i].Email)
		if item.Email != nil && *item.Email == *target.Email {
			if item.Quota != 42 || item.Remaining != 42 {
				t.Fatalf("updated quota not reflected in items[%d]: quota=%d remaining=%d", i, item.Quota, item.Remaining)
			}
		}
	}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("items order=%v, want repo.Accounts order=%v", gotOrder, wantOrder)
	}
	if resp.Item.Email == nil || *resp.Item.Email != *target.Email {
		t.Fatalf("item email=%v, want %s", resp.Item.Email, *target.Email)
	}
	if resp.Item.Quota != 42 || resp.Item.Remaining != 42 || resp.Item.Proxy != "http://127.0.0.1:9000" {
		t.Fatalf("item quota/proxy mismatch: %+v", resp.Item)
	}
	if resp.Item.EffectiveStatus != "生图冷却" || resp.Item.CooldownKind != "image" || resp.Item.ImageCooldownUntil == nil || resp.Item.CooldownReason == nil || *resp.Item.CooldownReason != "生图限流" || resp.Item.DailyImageCount != 4 || resp.Item.DailyImageLimit != 20 {
		t.Fatalf("cooldown/daily fields lost: %+v", resp.Item)
	}
	sum := sha256.Sum256(rec.Body.Bytes())
	t.Logf("response body sha256=%x", sum)
	t.Logf("response item=%s", string(mustMarshal(t, resp.Item)))
	t.Logf("response items order=%v", gotOrder)
	t.Logf("response top keys count=%d len(item)=%d len(items)=%d", len(topKeys), len(topKeys["item"]), len(topKeys["items"]))

	if len(allSQL) != 2 {
		t.Fatalf("total SQL count=%d, want 2 (UPDATE + 1 SELECT, sqls=%v)", len(allSQL), allSQL)
	}
	if len(selectSQL) != 1 {
		t.Fatalf("SELECT count=%d, want 1 (sqls=%v)", len(selectSQL), selectSQL)
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAccountUpdateAuthAndReadbackError(t *testing.T) {
	env := setupAccountUpdateTestEnv(t)
	seeded := env.seedAccounts(t)
	token := seeded[0].AccessToken
	body := map[string]any{"access_token": token, "status": "正常"}

	if rec := env.postUpdate("", body); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d, want 401", rec.Code)
	}
	if rec := env.postUpdate("Bearer wrong-key", body); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad token status=%d, want 401", rec.Code)
	}
	if rec := env.postUpdate(env.userAuth, body); rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin status=%d, want 403", rec.Code)
	}

	db := env.repo.DBForTest()
	err := db.Callback().Query().Before("gorm:query").Register("test_update_fail_readback", func(db *gorm.DB) {
		if db.Statement.Table == "accounts" {
			_ = db.AddError(errors.New("injected readback failure"))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Callback().Query().Remove("test_update_fail_readback") })

	rec := env.postUpdate(env.adminAuth, body)
	t.Logf("readback failure status=%d body=%s", rec.Code, rec.Body.String())
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("readback failure status=%d, want 500 body=%s", rec.Code, rec.Body.String())
	}
	var errBody struct {
		Detail struct {
			Error string `json:"error"`
		} `json:"detail"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(errBody.Detail.Error, "injected readback failure") {
		t.Fatalf("detail.error=%q, want injected readback failure", errBody.Detail.Error)
	}
}
