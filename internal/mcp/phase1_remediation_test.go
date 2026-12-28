package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/engine"
	"github.com/scrypster/muninndb/internal/engine/activation"
	"github.com/scrypster/muninndb/internal/index/fts"
	hnswpkg "github.com/scrypster/muninndb/internal/index/hnsw"
	"github.com/scrypster/muninndb/internal/plugin"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/stream"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

type realMCPEnv struct {
	srv       *MCPServer
	eng       *engine.Engine
	pstore    *storage.PebbleStore
	authStore *auth.Store
	reg       *stream.Registry
}

func newRealMCPEnv(t *testing.T) *realMCPEnv {
	t.Helper()
	dir := t.TempDir()
	db, err := storage.OpenPebble(dir+"/pebble", storage.DefaultOptions())
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	pstore := storage.NewPebbleStore(db, storage.PebbleStoreConfig{CacheSize: 256})
	t.Cleanup(func() { _ = pstore.Close() })
	authStore := auth.NewStore(db)
	if err := authStore.SetVaultConfig(auth.VaultConfig{Name: "default", Public: false}); err != nil {
		t.Fatalf("SetVaultConfig: %v", err)
	}
	ftsIdx := fts.New(db)
	hnswReg := hnswpkg.NewRegistry(db)
	embedder := activation.NewNoopEmbedder()
	eng := engine.NewEngine(engine.EngineConfig{
		Store:            pstore,
		AuthStore:        authStore,
		FTSIndex:         ftsIdx,
		ActivationEngine: activation.New(pstore, activation.NewFTSAdapter(ftsIdx), activation.NewHNSWAdapter(hnswReg), embedder),
		Embedder:         embedder,
		HNSWRegistry:     hnswReg,
	})
	t.Cleanup(eng.Stop)

	plugStore := plugin.NewStoreAdapter(pstore, hnswReg)
	reg := stream.NewRegistry(stream.DefaultConfig())
	srv := New("127.0.0.1:0", NewEngineAdapter(eng, nil, plugStore), "shared-secret", authStore, authStore, nil)
	srv.SetStreamRegistry(reg)
	return &realMCPEnv{
		srv:       srv,
		eng:       eng,
		pstore:    pstore,
		authStore: authStore,
		reg:       reg,
	}
}

type panicLinkEngine struct {
	fakeEngine
}

func (e *panicLinkEngine) Link(_ context.Context, _ *mbp.LinkRequest) (*mbp.LinkResponse, error) {
	panic("simulated tool panic")
}

type hugeReplyEngine struct {
	fakeEngine
	body string
}

func (e *hugeReplyEngine) Read(_ context.Context, req *mbp.ReadRequest) (*mbp.ReadResponse, error) {
	return &mbp.ReadResponse{
		ID:      req.ID,
		Concept: "oversized-reply",
		Content: e.body,
	}, nil
}

func bindStreamableSSESession(t *testing.T, srv *MCPServer, authHeader string) (string, *gatedFlusherWriter, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	initReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`))
	initReq.Header.Set("Authorization", authHeader)
	initW := httptest.NewRecorder()
	srv.srv.Handler.ServeHTTP(initW, initReq)
	sessionID := initW.Header().Get(mcpSessionHeader)
	if sessionID == "" {
		t.Fatalf("initialize missing session ID (status=%d body=%q)", initW.Code, initW.Body.String())
	}

	sseCtx, sseCancel := context.WithCancel(context.Background())
	gw := newGatedFlusherWriter(999)
	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		sseReq := httptest.NewRequest(http.MethodGet, "/mcp", nil).WithContext(sseCtx)
		sseReq.Header.Set("Authorization", authHeader)
		sseReq.Header.Set(mcpSessionHeader, sessionID)
		srv.srv.Handler.ServeHTTP(gw, sseReq)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		srv.sseSessionsMu.RLock()
		_, bound := srv.streamableSessions[sessionID]
		srv.sseSessionsMu.RUnlock()
		if bound {
			break
		}
		if time.Now().After(deadline) {
			sseCancel()
			t.Fatal("SSE session never bound")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return sessionID, gw, sseCancel, sseDone
}

func TestBoundMCPSSE_DisconnectAndPanicNeverLeakPermits(t *testing.T) {
	reg := stream.NewRegistry(stream.Config{
		SessionMaxItems: 8,
		SessionMaxBytes: 64 << 10,
		GlobalMaxBytes:  64 << 10,
		ReserveWait:     50 * time.Millisecond,
	})
	srv := New(":0", &panicLinkEngine{}, "shared", nil, nil, nil)
	srv.SetStreamRegistry(reg)

	sessionID, gw, sseCancel, sseDone := bindStreamableSSESession(t, srv, "Bearer shared")
	defer gw.Release()

	func() {
		defer func() { _ = recover() }()
		body := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"muninn_link","arguments":{"source_id":"a","target_id":"b","relation":"supports"}}}`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer shared")
		req.Header.Set(mcpSessionHeader, sessionID)
		srv.srv.Handler.ServeHTTP(httptest.NewRecorder(), req)
	}()

	if got := reg.GlobalReservedBytes(); got != 0 {
		t.Fatalf("GlobalReservedBytes leaked after panic during bound SSE dispatch: %d", got)
	}

	sseCancel()
	<-sseDone
	if got := reg.GlobalReservedBytes(); got != 0 {
		t.Fatalf("GlobalReservedBytes after disconnect = %d, want 0", got)
	}
}

func TestBoundMCPSSE_OversizedReplyBreachingSessionCapRejectedAndClosesStream(t *testing.T) {
	reg := stream.NewRegistry(stream.Config{
		SessionMaxItems: 8,
		SessionMaxBytes: 4096,
		GlobalMaxBytes:  6144,
		ReserveWait:     30 * time.Millisecond,
		RetryAfter:      2 * time.Second,
	})
	srv := New(":0", &hugeReplyEngine{body: strings.Repeat("X", 10000)}, "shared", nil, nil, nil)
	srv.SetStreamRegistry(reg)

	sessionID, gw, sseCancel, sseDone := bindStreamableSSESession(t, srv, "Bearer shared")
	defer gw.Release()
	defer sseCancel()

	body := `{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"muninn_read","arguments":{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer shared")
	req.Header.Set(mcpSessionHeader, sessionID)
	w := httptest.NewRecorder()
	srv.srv.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("oversized bound SSE reply HTTP status = %d (%q), want 429", w.Code, w.Body.String())
	}
	select {
	case <-sseDone:
	case <-time.After(time.Second):
		t.Fatal("bound SSE stream was not closed after reply cap breach")
	}
	if got := reg.GlobalReservedBytes(); got != 0 {
		t.Fatalf("GlobalReservedBytes after cap rejection = %d, want 0", got)
	}
}

func TestMCPSSE_ImmediateRevocationOnAPIKeyAndCapability(t *testing.T) {
	t.Run("revoking API key drops idle MCP SSE immediately and rejects stateless POST", func(t *testing.T) {
		env := newRealMCPEnv(t)
		token, key, err := env.authStore.GenerateAPIKey("default", "mcp-sse-key", auth.ModeFull, nil)
		if err != nil {
			t.Fatalf("GenerateAPIKey: %v", err)
		}

		ts := httptest.NewServer(env.srv.srv.Handler)
		defer ts.Close()

		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/mcp", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("GET /mcp: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /mcp = %d, want 200", resp.StatusCode)
		}

		done := make(chan string, 1)
		go func() {
			sc := bufio.NewScanner(resp.Body)
			var out strings.Builder
			for sc.Scan() {
				out.WriteString(sc.Text())
				out.WriteByte('\n')
			}
			done <- out.String()
		}()

		deadline := time.Now().Add(time.Second)
		for env.reg.ActiveCount() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}

		start := time.Now()
		if err := env.authStore.RevokeAPIKey("default", key.ID); err != nil {
			t.Fatalf("RevokeAPIKey: %v", err)
		}
		select {
		case body := <-done:
			if time.Since(start) > 500*time.Millisecond {
				t.Fatalf("MCP SSE API key revocation took %v, want <500ms", time.Since(start))
			}
			if !strings.Contains(body, "event: error") {
				t.Fatalf("expected error event on revoked MCP SSE, got %q", body)
			}
		case <-time.After(time.Second):
			t.Fatal("idle MCP SSE did not close promptly on RevokeAPIKey")
		}

		postReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"muninn_status","arguments":{}}}`))
		postReq.Header.Set("Authorization", "Bearer "+token)
		postW := httptest.NewRecorder()
		env.srv.srv.Handler.ServeHTTP(postW, postReq)
		if postW.Code != http.StatusUnauthorized {
			t.Fatalf("POST /mcp with revoked API key = %d, want 401", postW.Code)
		}
	})

	t.Run("revoking capability drops idle MCP SSE immediately", func(t *testing.T) {
		env := newRealMCPEnv(t)
		exp := time.Now().Add(time.Hour)
		capTok, capRec, err := env.authStore.GenerateCapability("default", "mcp-cap", auth.ModeFull, "test", &exp)
		if err != nil {
			t.Fatalf("GenerateCapability: %v", err)
		}

		ts := httptest.NewServer(env.srv.srv.Handler)
		defer ts.Close()

		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/mcp", nil)
		req.Header.Set("Authorization", "Bearer "+capTok)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("GET /mcp cap: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /mcp cap = %d, want 200", resp.StatusCode)
		}

		done := make(chan string, 1)
		go func() {
			sc := bufio.NewScanner(resp.Body)
			var out strings.Builder
			for sc.Scan() {
				out.WriteString(sc.Text())
				out.WriteByte('\n')
			}
			done <- out.String()
		}()

		deadline := time.Now().Add(time.Second)
		for env.reg.ActiveCount() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}

		start := time.Now()
		if err := env.authStore.RevokeCapability("default", capRec.ID); err != nil {
			t.Fatalf("RevokeCapability: %v", err)
		}
		select {
		case body := <-done:
			if time.Since(start) > 500*time.Millisecond {
				t.Fatalf("MCP SSE capability revocation took %v, want <500ms", time.Since(start))
			}
			if !strings.Contains(body, "event: error") {
				t.Fatalf("expected error event on revoked capability MCP SSE, got %q", body)
			}
		case <-time.After(time.Second):
			t.Fatal("idle MCP SSE did not close promptly on RevokeCapability")
		}
	})
}

type largeRevCaptureEngine struct {
	fakeEngine
	wantInputRev uint64
	gotInputRev  uint64
	gotStageRev  uint64
	applied      bool
}

func (e *largeRevCaptureEngine) GetEnrichmentCandidates(_ context.Context, _ string, stages []string, _ string, _ int) (*EnrichmentCandidatesResult, error) {
	return &EnrichmentCandidatesResult{
		Items: []EnrichmentCandidate{
			{
				ID:       "01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Concept:  "precision-test",
				Content:  "Body for uint64 JSON round-trip.",
				InputRev: ExactUint64(e.wantInputRev),
				StageRevs: map[string]ExactUint64{
					"summary": 0,
				},
			},
		},
		StagesRequested: stages,
		Count:           1,
	}, nil
}

func (e *largeRevCaptureEngine) ApplyEnrichment(_ context.Context, _ string, req *ApplyEnrichmentRequest) (*ApplyEnrichmentResult, error) {
	if req.ExpectedInputRev == nil || req.ExpectedStageRev == nil {
		return nil, fmt.Errorf("missing expected revisions")
	}
	e.gotInputRev = *req.ExpectedInputRev
	e.gotStageRev = *req.ExpectedStageRev
	if e.gotInputRev != e.wantInputRev {
		return nil, fmt.Errorf("%w: got %d want %d", engine.ErrEnrichmentConflict, e.gotInputRev, e.wantInputRev)
	}
	e.applied = true
	return &ApplyEnrichmentResult{ID: req.ID, Status: "applied", AppliedStages: req.StagesCompleted}, nil
}

func TestMCPApplyEnrichment_LosslessUint64OverJSONWithoutUpdatedAt(t *testing.T) {
	const bigRev uint64 = 14060625172562362501
	t.Run("synthetic >53-bit uint64 round-trips via string and raw JSON integer", func(t *testing.T) {
		eng := &largeRevCaptureEngine{wantInputRev: bigRev}
		srv := newTestServerWith(eng)

		wCand := postRPC(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"muninn_get_enrichment_candidates","arguments":{"vault":"default","limit":10}}}`)
		respCand := decodeResp(t, wCand.Body.String())
		if respCand.Error != nil {
			t.Fatalf("candidates error: %+v", respCand.Error)
		}
		innerStr := extractInnerJSONString(t, respCand)
		wantStr := strconv.FormatUint(bigRev, 10)
		if !strings.Contains(innerStr, `"`+wantStr+`"`) {
			t.Fatalf("candidates JSON must serialize >53-bit input_rev as exact string %q, got %s", wantStr, innerStr)
		}

		applyAsString := fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"muninn_apply_enrichment","arguments":{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","summary":"s1","stages_completed":["summary"],"expected_input_rev":"%s","expected_stage_rev":"0"}}}`, wantStr)
		wStr := postRPC(t, srv, applyAsString)
		respStr := decodeResp(t, wStr.Body.String())
		if respStr.Error != nil {
			t.Fatalf("apply with string expected_input_rev failed: %+v", respStr.Error)
		}
		if eng.gotInputRev != bigRev {
			t.Fatalf("gotInputRev = %d, want %d", eng.gotInputRev, bigRev)
		}

		eng.gotInputRev = 0
		applyAsNumber := fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"muninn_apply_enrichment","arguments":{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","summary":"s2","stages_completed":["summary"],"expected_input_rev":%s,"expected_stage_rev":0}}}`, wantStr)
		wNum := postRPC(t, srv, applyAsNumber)
		respNum := decodeResp(t, wNum.Body.String())
		if respNum.Error != nil {
			t.Fatalf("apply with raw JSON integer expected_input_rev failed: %+v", respNum.Error)
		}
		if eng.gotInputRev != bigRev {
			t.Fatalf("raw JSON integer truncated expected_input_rev: got %d, want %d", eng.gotInputRev, bigRev)
		}

		offByOne := strconv.FormatUint(bigRev-1, 10)
		applyWrong := fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"muninn_apply_enrichment","arguments":{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","summary":"s3","stages_completed":["summary"],"expected_input_rev":%s,"expected_stage_rev":0}}}`, offByOne)
		wWrong := postRPC(t, srv, applyWrong)
		respWrong := decodeResp(t, wWrong.Body.String())
		if respWrong.Error == nil || respWrong.Error.Code != -32009 {
			t.Fatalf("off-by-one >53-bit revision returned %+v, want -32009", respWrong)
		}
	})

	t.Run("real engine candidates to apply_enrichment round-trip without expected_updated_at", func(t *testing.T) {
		env := newRealMCPEnv(t)
		ctx := context.Background()
		w, err := env.eng.Write(ctx, &mbp.WriteRequest{
			Vault:   "default",
			Concept: "real-rev-roundtrip",
			Content: "Real engine enrichment candidate for uint64 revision CAS.",
		})
		if err != nil {
			t.Fatalf("Write: %v", err)
		}

		wCand := postRPCWithToken(t, env.srv, "shared-secret", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"muninn_get_enrichment_candidates","arguments":{"vault":"default","limit":10}}}`)
		respCand := decodeResp(t, wCand.Body.String())
		if respCand.Error != nil {
			t.Fatalf("candidates error: %+v", respCand.Error)
		}
		inner := extractInnerJSON(t, respCand)
		cands, _ := inner["items"].([]any)
		if len(cands) != 1 {
			t.Fatalf("expected 1 candidate, got %+v", inner)
		}
		cand0, _ := cands[0].(map[string]any)
		inputRevStr, ok := cand0["input_rev"].(string)
		if !ok || inputRevStr == "" {
			t.Fatalf("expected string input_rev in candidate, got %+v", cand0)
		}
		stageRevs, _ := cand0["stage_revs"].(map[string]any)
		summaryRevStr, ok := stageRevs["summary"].(string)
		if !ok || summaryRevStr != "0" {
			t.Fatalf("expected stage_revs.summary == \"0\", got %+v", stageRevs)
		}

		applyPayload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "muninn_apply_enrichment",
				"arguments": map[string]any{
					"vault":              "default",
					"id":                 w.ID,
					"summary":            "Summary via v2 revision CAS without expected_updated_at",
					"stages_completed":   []string{"summary"},
					"expected_input_rev": inputRevStr,
					"expected_stage_rev": summaryRevStr,
				},
			},
		})
		wApply := postRPCWithToken(t, env.srv, "shared-secret", string(applyPayload))
		respApply := decodeResp(t, wApply.Body.String())
		if respApply.Error != nil {
			t.Fatalf("real engine apply_enrichment without expected_updated_at failed: %+v", respApply.Error)
		}
	})
}

func TestMCPCursors_InvalidatedOnVaultClearAndTimelineUpperBound(t *testing.T) {
	env := newRealMCPEnv(t)
	ctx := context.Background()
	writeEnt := func(concept string) string {
		r, err := env.eng.Write(ctx, &mbp.WriteRequest{
			Vault:    "default",
			Concept:  concept,
			Content:  "MCP cursor test body for " + concept,
			Entities: []mbp.InlineEntity{{Name: "MCPBoundedEntity", Type: "service"}},
		})
		if err != nil {
			t.Fatalf("Write %s: %v", concept, err)
		}
		time.Sleep(5 * time.Millisecond)
		return r.ID
	}
	_ = writeEnt("mcp-row-A")
	idB := writeEnt("mcp-row-B")

	wTL1 := postRPCWithToken(t, env.srv, "shared-secret", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"muninn_entity_timeline","arguments":{"vault":"default","entity_name":"MCPBoundedEntity","limit":1}}}`)
	respTL1 := decodeResp(t, wTL1.Body.String())
	if respTL1.Error != nil {
		t.Fatalf("timeline page 1 error: %+v", respTL1.Error)
	}
	tl1 := extractInnerJSON(t, respTL1)
	tlCursor, _ := tl1["next_cursor"].(string)
	if tlCursor == "" {
		t.Fatalf("expected timeline next_cursor, got %+v", tl1)
	}

	_ = writeEnt("mcp-row-C-after-page-1")

	page2Body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "muninn_entity_timeline",
			"arguments": map[string]any{"vault": "default", "entity_name": "MCPBoundedEntity", "limit": 1, "cursor": tlCursor},
		},
	})
	wTL2 := postRPCWithToken(t, env.srv, "shared-secret", string(page2Body))
	respTL2 := decodeResp(t, wTL2.Body.String())
	if respTL2.Error != nil {
		t.Fatalf("timeline page 2 error: %+v", respTL2.Error)
	}
	tl2 := extractInnerJSON(t, respTL2)
	entries2, _ := tl2["entries"].([]any)
	if len(entries2) != 1 || entries2[0].(map[string]any)["engram_id"] != idB {
		t.Fatalf("page 2 entries = %+v, want only %s", entries2, idB)
	}
	if nc, _ := tl2["next_cursor"].(string); nc != "" {
		t.Fatalf("page 2 must stop at page1HighKey, got next_cursor=%q", nc)
	}

	wSess1 := postRPCWithToken(t, env.srv, "shared-secret", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"muninn_session","arguments":{"vault":"default","since":"2020-01-01T00:00:00Z","limit":1}}}`)
	sess1 := extractInnerJSON(t, decodeResp(t, wSess1.Body.String()))
	sessCursor, _ := sess1["next_cursor"].(string)
	if sessCursor == "" {
		t.Fatalf("expected session next_cursor, got %+v", sess1)
	}

	if err := env.eng.ClearVault(ctx, "default"); err != nil {
		t.Fatalf("ClearVault: %v", err)
	}
	_ = writeEnt("post-clear-row")

	replaySessBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "muninn_session",
			"arguments": map[string]any{"vault": "default", "since": "2020-01-01T00:00:00Z", "limit": 1, "cursor": sessCursor},
		},
	})
	respSessReplay := decodeResp(t, postRPCWithToken(t, env.srv, "shared-secret", string(replaySessBody)).Body.String())
	if respSessReplay.Error == nil || respSessReplay.Error.Code != -32602 {
		t.Fatalf("stale MCP session cursor after ClearVault = %+v, want -32602", respSessReplay)
	}

	respTLReplay := decodeResp(t, postRPCWithToken(t, env.srv, "shared-secret", string(page2Body)).Body.String())
	if respTLReplay.Error == nil || respTLReplay.Error.Code != -32602 {
		t.Fatalf("stale MCP timeline cursor after ClearVault = %+v, want -32602", respTLReplay)
	}
}

func TestMCPEntityTimeline_HugeUnknownEntityNameStaysUnder16KiB(t *testing.T) {
	env := newRealMCPEnv(t)
	hugeName := strings.Repeat("Q", 17000)
	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "muninn_entity_timeline",
			"arguments": map[string]any{"vault": "default", "entity_name": hugeName},
		},
	})
	w := postRPCWithToken(t, env.srv, "shared-secret", string(payload))
	if got := len(w.Body.Bytes()); got > 16384 {
		t.Fatalf("huge unknown entity MCP wire response = %d bytes, exceeds 16384", got)
	}
	resp := decodeResp(t, w.Body.String())
	if resp.Error != nil {
		t.Fatalf("unexpected error: %+v", resp.Error)
	}
	inner := extractInnerJSON(t, resp)
	if exists, ok := inner["exists"].(bool); !ok || exists {
		t.Fatalf("expected exists=false, got %+v", inner)
	}
	if ents, ok := inner["entries"].([]any); !ok || len(ents) != 0 {
		t.Fatalf("expected empty entries, got %+v", inner)
	}
}

func TestMCPTraverse_FiltersByRelations(t *testing.T) {
	env := newRealMCPEnv(t)
	ctx := context.Background()
	writeNode := func(name string) string {
		r, err := env.eng.Write(ctx, &mbp.WriteRequest{
			Vault:   "default",
			Concept: name,
			Content: "MCP traverse node " + name,
		})
		if err != nil {
			t.Fatalf("Write %s: %v", name, err)
		}
		return r.ID
	}
	idA := writeNode("mcp-A")
	idB := writeNode("mcp-B")
	idC := writeNode("mcp-C")
	if _, err := env.eng.Link(ctx, &mbp.LinkRequest{
		Vault: "default", SourceID: idA, TargetID: idB, RelType: uint16(storage.RelSupports), Weight: 0.9,
	}); err != nil {
		t.Fatalf("Link supports: %v", err)
	}
	if _, err := env.eng.Link(ctx, &mbp.LinkRequest{
		Vault: "default", SourceID: idA, TargetID: idC, RelType: uint16(storage.RelContradicts), Weight: 0.9,
	}); err != nil {
		t.Fatalf("Link contradicts: %v", err)
	}

	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "muninn_traverse",
			"arguments": map[string]any{"vault": "default", "start_id": idA, "max_hops": 2, "relations": []string{"supports"}},
		},
	})
	w := postRPCWithToken(t, env.srv, "shared-secret", string(payload))
	resp := decodeResp(t, w.Body.String())
	if resp.Error != nil {
		t.Fatalf("muninn_traverse error: %+v", resp.Error)
	}
	inner := extractInnerJSON(t, resp)
	nodes, _ := inner["nodes"].([]any)
	var sawB, sawC bool
	for _, raw := range nodes {
		m, _ := raw.(map[string]any)
		if m["id"] == idB {
			sawB = true
		}
		if m["id"] == idC {
			sawC = true
		}
	}
	if !sawB || sawC {
		t.Fatalf("supports-only MCP traverse: sawB=%v sawC=%v (inner=%+v)", sawB, sawC, inner)
	}
}

func TestMCPTypedErrors_InvalidBeforeAndMissingTargets(t *testing.T) {
	env := newRealMCPEnv(t)
	ctx := context.Background()
	existing, err := env.eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "existing-source",
		Content: "Existing source memory for link not-found test.",
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	missingID := "01ARZ3NDEKTSV4RRFFQ69G5FAV"

	wBadBefore := postRPCWithToken(t, env.srv, "shared-secret", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"muninn_session","arguments":{"vault":"default","since":"2020-01-01T00:00:00Z","before":"not-a-ulid"}}}`)
	respBadBefore := decodeResp(t, wBadBefore.Body.String())
	if respBadBefore.Error == nil || respBadBefore.Error.Code != -32602 {
		t.Fatalf("invalid before returned %+v, want -32602", respBadBefore)
	}

	readMissing := fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"muninn_read","arguments":{"vault":"default","id":"%s"}}}`, missingID)
	respReadMissing := decodeResp(t, postRPCWithToken(t, env.srv, "shared-secret", readMissing).Body.String())
	if respReadMissing.Error == nil || respReadMissing.Error.Code != -32004 {
		t.Fatalf("missing read target returned %+v, want -32004", respReadMissing)
	}

	linkMissing := fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"muninn_link","arguments":{"vault":"default","source_id":"%s","target_id":"%s","relation":"supports"}}}`, existing.ID, missingID)
	respLinkMissing := decodeResp(t, postRPCWithToken(t, env.srv, "shared-secret", linkMissing).Body.String())
	if respLinkMissing.Error == nil || respLinkMissing.Error.Code != -32004 {
		t.Fatalf("missing link target returned %+v, want -32004", respLinkMissing)
	}
}

func postRPCWithToken(t *testing.T, srv *MCPServer, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.srv.Handler.ServeHTTP(w, req)
	return w
}
