package ui

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/logging"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/stream"
	"github.com/scrypster/muninndb/internal/transport/rest"
)

type stubUIEngine struct {
	rest.EngineAPI
}

func (stubUIEngine) Stat(_ context.Context, _ *rest.StatRequest) (*rest.StatResponse, error) {
	return &rest.StatResponse{}, nil
}

func testStaticFS() fstest.MapFS {
	return fstest.MapFS{
		"index.html":      {Data: []byte("<html></html>")},
		"static/app.js":   {Data: []byte("")},
		"static/logo.jpg": {Data: []byte("")},
	}
}

func TestUIEvents_TerminatesOnAdminSessionExpiry(t *testing.T) {
	opts := storage.DefaultOptions()
	opts.FS = vfs.NewMem()
	db, err := storage.OpenPebble("ui-expiry-test", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	authStore := auth.NewStore(db)
	if err := authStore.CreateAdmin("admin", "secret-pass-123"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	var mu sync.Mutex
	authStore.SetClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})

	secret := []byte("ui-expiry-session-secret-32byte!")
	token, err := auth.NewSessionTokenWithTTL("admin", secret, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(testStaticFS(), stubUIEngine{}, http.NotFoundHandler(), authStore, secret, logging.NewRingBuffer(16, nil), nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.sseHeartbeat = 15 * time.Millisecond
	reg := stream.NewRegistry(stream.DefaultConfig())
	srv.SetStreamRegistry(reg)

	ts := httptest.NewServer(srv)
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/events", nil)
	req.AddCookie(&http.Cookie{Name: "muninn_session", Value: token})
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /events: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /events = %d, want 200", resp.StatusCode)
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

	mu.Lock()
	now = now.Add(25 * time.Hour)
	mu.Unlock()

	select {
	case body := <-done:
		if !strings.Contains(body, `"auth_revoked"`) {
			t.Fatalf("expected auth_revoked shutdown event on expiry, got %q", body)
		}
	case <-time.After(time.Second):
		t.Fatal("/events stream did not close after 24h admin session expiry")
	}

	replayReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/auth/check", nil)
	replayReq.AddCookie(&http.Cookie{Name: "muninn_session", Value: token})
	replayResp, err := ts.Client().Do(replayReq)
	if err != nil {
		t.Fatal(err)
	}
	replayResp.Body.Close()
	if replayResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired cookie on /api/auth/check = %d, want 401", replayResp.StatusCode)
	}
}

func TestUILogout_BoundedAgainstForgedCookiesAndRevokesCheckEndpoint(t *testing.T) {
	opts := storage.DefaultOptions()
	opts.FS = vfs.NewMem()
	db, err := storage.OpenPebble("ui-forged-logout-test", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	authStore := auth.NewStore(db)
	if err := authStore.CreateAdmin("admin", "secret-pass-123"); err != nil {
		t.Fatal(err)
	}
	secret := []byte("ui-forged-session-secret-32byte!")
	srv, err := NewServer(testStaticFS(), stubUIEngine{}, http.NotFoundHandler(), authStore, secret, logging.NewRingBuffer(16, nil), nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	for i := range 1000 {
		req := httptest.NewRequest(http.MethodPost, "/api/auth/logout", nil)
		req.AddCookie(&http.Cookie{Name: "muninn_session", Value: fmt.Sprintf("forged-%d.bad", i)})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
	}
	if got := authStore.RevokedAdminSessionCount(); got != 0 {
		t.Fatalf("RevokedAdminSessionCount after 1000 forged logouts = %d, want 0", got)
	}

	tok, err := auth.NewSessionToken("admin", secret)
	if err != nil {
		t.Fatal(err)
	}
	checkReq := httptest.NewRequest(http.MethodGet, "/api/auth/check", nil)
	checkReq.AddCookie(&http.Cookie{Name: "muninn_session", Value: tok})
	checkW := httptest.NewRecorder()
	srv.ServeHTTP(checkW, checkReq)
	if checkW.Code != http.StatusOK {
		t.Fatalf("valid cookie /api/auth/check = %d, want 200", checkW.Code)
	}

	logoutReq := httptest.NewRequest(http.MethodPost, "/api/auth/logout", nil)
	logoutReq.AddCookie(&http.Cookie{Name: "muninn_session", Value: tok})
	logoutW := httptest.NewRecorder()
	srv.ServeHTTP(logoutW, logoutReq)
	if authStore.RevokedAdminSessionCount() != 1 {
		t.Fatalf("RevokedAdminSessionCount after real logout = %d, want 1", authStore.RevokedAdminSessionCount())
	}

	replayW := httptest.NewRecorder()
	srv.ServeHTTP(replayW, checkReq)
	if replayW.Code != http.StatusUnauthorized {
		t.Fatalf("logged-out cookie /api/auth/check = %d, want 401", replayW.Code)
	}
}

func TestUIEvents_RingClearDoesNotSpinOrIgnoreShutdown(t *testing.T) {
	ring := logging.NewRingBuffer(16, nil)
	for i := range 5 {
		ring.Add(logging.LogEntry{Level: "INFO", Time: time.Now().UTC(), Msg: fmt.Sprintf("msg-%d", i)})
	}

	srv, err := NewServer(testStaticFS(), stubUIEngine{}, http.NotFoundHandler(), nil, nil, ring, nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	reg := stream.NewRegistry(stream.DefaultConfig())
	srv.SetStreamRegistry(reg)

	ts := httptest.NewServer(srv)
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/events?after_seq=0", nil)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /events: %v", err)
	}
	defer resp.Body.Close()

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

	time.Sleep(30 * time.Millisecond)
	ring.Clear()
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	reg.SealAndCancel("shutdown")
	select {
	case body := <-done:
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("handler took %v to exit after Ring.Clear + shutdown", time.Since(start))
		}
		if !strings.Contains(body, `"shutdown"`) {
			t.Fatalf("expected shutdown frame after Ring.Clear, got %q", body)
		}
	case <-time.After(time.Second):
		t.Fatal("/events handler spun or hung after Ring.Clear")
	}
}
