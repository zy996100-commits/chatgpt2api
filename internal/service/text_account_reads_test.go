package service

import (
	"context"
	"fmt"
	"io"
	stdhttp "net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/basketikun/chatgpt2api/internal/config"
	"github.com/basketikun/chatgpt2api/internal/repository"
	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"gorm.io/gorm"
)

// textUpstreamStub 拦截 ChatGPT 上游：按 token 决定 /backend-api/f/conversation 返回 401 或正常 SSE，
// 并记录实际用于对话的 access_token。
type textUpstreamStub struct {
	tls_client.HttpClient
	mu         sync.Mutex
	seenTokens []string
	failTokens map[string]bool
}

func (s *textUpstreamStub) Do(req *http.Request) (*http.Response, error) {
	switch req.URL.Path {
	case "/":
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("<html></html>"))}, nil
	case "/backend-api/sentinel/chat-requirements/prepare":
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	case "/backend-api/sentinel/chat-requirements/finalize":
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"token":"test-only"}`))}, nil
	case "/backend-api/f/conversation/prepare":
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	case "/backend-api/f/conversation":
		tok := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
		s.mu.Lock()
		s.seenTokens = append(s.seenTokens, tok)
		fail := s.failTokens[tok]
		s.mu.Unlock()
		if fail {
			return &http.Response{StatusCode: 401, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"detail":"token expired"}`))}, nil
		}
		sse := `data: {"conversation_id":"cid-text","message":{"id":"m1","author":{"role":"assistant"},"content":{"parts":["你好，我是测试助手。"]}}}` + "\n\ndata: [DONE]\n"
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(sse))}, nil
	default:
		return nil, fmt.Errorf("unexpected endpoint %s", req.URL.Path)
	}
}

func (s *textUpstreamStub) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.seenTokens...)
}

// accountSelectCounter 通过 GORM callback 统计 accounts 表的 SELECT 语句数。
type accountSelectCounter struct {
	total atomic.Int32 // accounts 表全部 SELECT
	picks atomic.Int32 // NextTextAccount 借号查询（ORDER BY COALESCE(last_used_at, ...)）
}

func (c *accountSelectCounter) reset() {
	c.total.Store(0)
	c.picks.Store(0)
}

// registerAccountSelectCounter 在 Query callback 链尾部计数；SQL 已构建完成，可读 Statement.SQL。
func registerAccountSelectCounter(t *testing.T, repo *repository.Repository) *accountSelectCounter {
	t.Helper()
	counter := &accountSelectCounter{}
	name := "test:count_account_selects_" + strings.NewReplacer("/", "_", " ", "_", "-", "_").Replace(t.Name())
	db := repo.DBForTest()
	if err := db.Callback().Query().After("gorm:query").Register(name, func(g *gorm.DB) {
		if g.Statement.Table != "accounts" {
			return
		}
		sql := g.Statement.SQL.String()
		if !strings.HasPrefix(sql, "SELECT") {
			return
		}
		counter.total.Add(1)
		if strings.Contains(sql, "COALESCE(last_used_at") {
			counter.picks.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Callback().Query().Remove(name) })
	return counter
}

func setupTextAI(t *testing.T, oauthTransport stdhttp.RoundTripper, accountsToSave ...repository.Account) (*repository.Repository, *AccountService, *AIService, *textUpstreamStub) {
	t.Helper()
	repo, err := repository.Open("sqlite:///" + filepath.Join(t.TempDir(), "text_reads.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	if len(accountsToSave) > 0 {
		if _, _, err := repo.SaveAccounts(context.Background(), accountsToSave); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &config.Config{DefaultModel: "gpt-6-2"}
	proxy := NewProxyService(cfg)
	stub := &textUpstreamStub{failTokens: map[string]bool{}}
	proxy.tlsClient["|300"] = stub
	if oauthTransport != nil {
		proxy.clients[""] = &stdhttp.Client{Transport: oauthTransport}
	}
	accountSvc := NewAccountService(repo, proxy)
	images := NewImageService(repo, cfg)
	images.root = t.TempDir()
	ai := NewAIService(accountSvc, nil, images, NewLogService(repo), proxy, cfg)
	return repo, accountSvc, ai, stub
}

func textAccount(t *testing.T, tok string, refreshToken string) repository.Account {
	t.Helper()
	email := tokenEmail(tok)
	if email == "" {
		t.Fatalf("token %q missing email claim", tok)
	}
	plan := "free"
	if auth, ok := tokenClaims(tok)["https://api.openai.com/auth"].(map[string]any); ok {
		if value, ok := auth["chatgpt_plan_type"].(string); ok && value != "" {
			plan = strings.ToLower(value)
		}
	}
	return repository.Account{
		AccessToken: tok, RefreshToken: refreshToken, Email: &email, Type: plan,
		Status: "正常", CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}
}

func runText(t *testing.T, ai *AIService) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	identity := Identity{ID: "u1", Routes: []string{"web"}}
	call := ai.logs.NewCallLog(identity, "/v1/chat/completions", "auto", "chat", "hi", time.Now())
	return ai.Text(ctx, "auto", []map[string]any{{"role": "user", "content": "你好"}}, "", false, nil, call)
}

// A8 回归：一次成功文本请求对同一账号行的 accounts SELECT 优化前为 3（NextTextAccount 借号、
// refreshTokenForEmail 内部回读、Text 再次 AccountByEmail），优化后应为 2；
// 选号顺序（最久未使用优先）、last_used_at 落库与请求间轮换不变。
func TestTextRequestReadsAccountRowOnce(t *testing.T) {
	tok1 := makeJWT("1-first@test", "plus", "client", time.Now().Add(48*time.Hour))
	tok2 := makeJWT("2-second@test", "plus", "client", time.Now().Add(48*time.Hour))
	repo, accounts, ai, stub := setupTextAI(t, nil, textAccount(t, tok1, ""), textAccount(t, tok2, ""))
	counter := registerAccountSelectCounter(t, repo)

	out, err := runText(t, ai)
	if err != nil || out == "" {
		t.Fatalf("first text request failed: out=%q err=%v", out, err)
	}
	t.Logf("request#1 accounts SELECT total=%d picks=%d", counter.total.Load(), counter.picks.Load())
	if got := counter.picks.Load(); got != 1 {
		t.Fatalf("借号查询次数 = %d, want 1", got)
	}
	if got := counter.total.Load(); got != 2 {
		t.Fatalf("accounts SELECT = %d, want 2 (优化前 3：借号 + 刷新回读 + Text 按 email 再查)", got)
	}

	// 选号行为不变：账号 1（id 最小、最久未使用）被借出且 last_used_at 已更新，账号 2 未动。
	if seen := stub.seen(); len(seen) != 1 || seen[0] != tok1 {
		t.Fatalf("expected account 1 token used, got %v", seen)
	}
	a1, err := accounts.Account(context.Background(), tok1)
	if err != nil {
		t.Fatal(err)
	}
	if a1.LastUsedAt == nil || *a1.LastUsedAt == "" {
		t.Fatalf("account 1 last_used_at not touched: %+v", a1)
	}
	a2, err := accounts.Account(context.Background(), tok2)
	if err != nil {
		t.Fatal(err)
	}
	if a2.LastUsedAt != nil {
		t.Fatalf("account 2 must stay untouched: %+v", a2)
	}

	// 第二次请求轮换到账号 2，重复读计数保持 2/请求。
	counter.reset()
	out, err = runText(t, ai)
	if err != nil || out == "" {
		t.Fatalf("second text request failed: out=%q err=%v", out, err)
	}
	t.Logf("request#2 accounts SELECT total=%d picks=%d", counter.total.Load(), counter.picks.Load())
	if got := counter.total.Load(); got != 2 {
		t.Fatalf("request#2 accounts SELECT = %d, want 2 (优化前 3)", got)
	}
	if seen := stub.seen(); len(seen) != 2 || seen[1] != tok2 {
		t.Fatalf("expected failover rotation to account 2, got %v", seen)
	}
}

// A8 回归：选号时 JWT 临期（24h 内过期）触发 OAuth 刷新，语义不变——
// 一次 /oauth/token、新凭据落库、上游对话使用新 token、套餐类型随新 JWT 同步。
func TestTextSelectionRefreshesExpiringToken(t *testing.T) {
	oldTok := makeJWT("expiring@test", "free", "app_client", time.Now().Add(time.Hour))
	newTok := makeJWT("expiring@test", "plus", "app_client", time.Now().Add(48*time.Hour))
	var oauthCalls atomic.Int32
	repo, accounts, ai, stub := setupTextAI(t, oauthTransportFunc(func(r *stdhttp.Request) (*stdhttp.Response, error) {
		oauthCalls.Add(1)
		body := fmt.Sprintf(`{"access_token":%q,"refresh_token":"rt-new"}`, newTok)
		return &stdhttp.Response{StatusCode: 200, Header: stdhttp.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	}), textAccount(t, oldTok, "rt-old"))
	counter := registerAccountSelectCounter(t, repo)

	out, err := runText(t, ai)
	if err != nil || out == "" {
		t.Fatalf("text request with expiring token failed: out=%q err=%v", out, err)
	}
	t.Logf("refresh path accounts SELECT total=%d picks=%d", counter.total.Load(), counter.picks.Load())
	if got := oauthCalls.Load(); got != 1 {
		t.Fatalf("oauth refresh calls = %d, want 1", got)
	}
	if seen := stub.seen(); len(seen) != 1 || seen[0] != newTok {
		t.Fatalf("upstream must use refreshed token, got %v", seen)
	}
	// A8+A9 合并后刷新路径 accounts SELECT = 3：借号 + 刷新回读 + 刷新后重取账号行。
	// A9 的 UPDATE ... RETURNING 消除了 ReplaceAccountTokenIfMatches 的写后回读
	//（PR #5 在 PR #4 未合并时按 A8 预估为 4）。
	if got := counter.total.Load(); got != 3 {
		t.Fatalf("refresh path accounts SELECT = %d, want 3（A9 RETURNING 消除写后回读，合并前预估 4）", got)
	}
	item, err := accounts.Account(context.Background(), oldTok)
	if err != nil {
		t.Fatal(err)
	}
	if item.AccessToken != newTok || item.RefreshToken != "rt-new" || item.Type != "plus" {
		t.Fatalf("refreshed account mismatch: %+v", item)
	}
	if item.Status != "正常" {
		t.Fatalf("refresh must not change status: %+v", item)
	}
}

// A8 回归：上游 401 后的换号重试与强制刷新语义不变——账号 1 触发 401 后记录错误、
// 强制刷新换新凭据落库，随后换号到账号 2 成功，账号 1 不被标异常或删除。
func TestText401RetrySwitchesAccountAndRefreshes(t *testing.T) {
	tokA := makeJWT("1-401@test", "plus", "app_client", time.Now().Add(48*time.Hour))
	newTokA := makeJWT("1-401@test", "plus", "app_client", time.Now().Add(72*time.Hour))
	tokB := makeJWT("2-healthy@test", "plus", "client", time.Now().Add(48*time.Hour))
	var oauthCalls atomic.Int32
	repo, accounts, ai, stub := setupTextAI(t, oauthTransportFunc(func(r *stdhttp.Request) (*stdhttp.Response, error) {
		oauthCalls.Add(1)
		body := fmt.Sprintf(`{"access_token":%q,"refresh_token":"rt-a-new"}`, newTokA)
		return &stdhttp.Response{StatusCode: 200, Header: stdhttp.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	}), textAccount(t, tokA, "rt-a"), textAccount(t, tokB, ""))
	stub.failTokens[tokA] = true
	counter := registerAccountSelectCounter(t, repo)

	out, err := runText(t, ai)
	if err != nil || out == "" {
		t.Fatalf("text request with 401 retry failed: out=%q err=%v", out, err)
	}
	t.Logf("401 retry accounts SELECT total=%d picks=%d", counter.total.Load(), counter.picks.Load())
	if got := oauthCalls.Load(); got != 1 {
		t.Fatalf("oauth refresh calls = %d, want 1", got)
	}
	// A8+A9 合并后 401 重试路径 accounts SELECT = 5：两次尝试各 借号 + 按 email 重取，
	// 加上账号 1 强制刷新的回读与重取；A9 的 UPDATE ... RETURNING 消除了两处写后回读
	//（强制刷新的 ReplaceAccountTokenIfMatches 与换号后 last_used_at 更新；
	// PR #5 在 PR #4 未合并时按 A8 预估为 7，纯 A8 口径优化前为 9）。
	if got := counter.total.Load(); got != 5 {
		t.Fatalf("401 retry accounts SELECT = %d, want 5（A9 RETURNING 消除写后回读，合并前预估 7，纯 A8 前 9）", got)
	}
	// 账号 1 先尝试（401），换号重试后账号 2 成功。
	seen := stub.seen()
	if len(seen) != 2 || seen[0] != tokA || seen[1] != tokB {
		t.Fatalf("expected attempts [account1(401), account2(ok)], got %v", seen)
	}
	a1, err := accounts.Account(context.Background(), tokA)
	if err != nil {
		t.Fatal(err)
	}
	if a1.AccessToken != newTokA || a1.RefreshToken != "rt-a-new" {
		t.Fatalf("account 1 credentials not refreshed: %+v", a1)
	}
	if a1.Status != "正常" {
		t.Fatalf("successful refresh must keep account 1 healthy: %+v", a1)
	}
	if a1.LastError != nil {
		t.Fatalf("successful refresh clears the recorded 401 error (原有语义): %+v", a1.LastError)
	}
	if got := counter.picks.Load(); got != 2 {
		t.Fatalf("借号查询次数 = %d, want 2（两次尝试各一次）", got)
	}
}
