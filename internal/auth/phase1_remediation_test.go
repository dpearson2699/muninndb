package auth_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/scrypster/muninndb/internal/auth"
)

func newRemediationAuthStore(t *testing.T) *auth.Store {
	t.Helper()
	db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return auth.NewStore(db)
}

func TestSessionTokensUniqueWithinSameSecondAndIndependentRevocation(t *testing.T) {
	store := newRemediationAuthStore(t)
	secret := []byte("session-secret-32-bytes-minimum!")

	tok1, err := auth.NewSessionToken("admin", secret)
	if err != nil {
		t.Fatalf("NewSessionToken 1: %v", err)
	}
	tok2, err := auth.NewSessionToken("admin", secret)
	if err != nil {
		t.Fatalf("NewSessionToken 2: %v", err)
	}
	if tok1 == tok2 {
		t.Fatalf("two tokens minted in the same second collided: %q", tok1)
	}
	if auth.AdminSessionPrincipal(tok1) == auth.AdminSessionPrincipal(tok2) {
		t.Fatal("distinct session tokens produced identical principal keys")
	}

	principal, ok := store.RevokeAdminSession(tok1, secret)
	if !ok || principal != auth.AdminSessionPrincipal(tok1) {
		t.Fatalf("RevokeAdminSession(tok1) = (%q, %v), want (%q, true)", principal, ok, auth.AdminSessionPrincipal(tok1))
	}

	if err := store.ValidateAdminSession(tok1, secret); !errors.Is(err, auth.ErrSessionRevoked) {
		t.Fatalf("ValidateAdminSession(tok1) = %v, want ErrSessionRevoked", err)
	}
	if err := store.ValidateAdminSession(tok2, secret); err != nil {
		t.Fatalf("ValidateAdminSession(tok2) after revoking tok1 = %v, want nil", err)
	}
}

func TestRevokeAdminSession_RejectsForgedTokensAndPrunesExpired(t *testing.T) {
	store := newRemediationAuthStore(t)
	secret := []byte("session-secret-32-bytes-minimum!")
	now := time.Now().UTC()
	var mu sync.Mutex
	store.SetClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})

	for i := range 1000 {
		forged := fmt.Sprintf("forged-token-%d.deadbeef", i)
		if _, ok := store.RevokeAdminSession(forged, secret); ok {
			t.Fatalf("forged cookie %q was accepted for revocation", forged)
		}
	}
	if got := store.RevokedAdminSessionCount(); got != 0 {
		t.Fatalf("RevokedAdminSessionCount after 1000 forged cookies = %d, want 0", got)
	}

	shortTok, err := auth.NewSessionTokenWithTTL("admin", secret, 10*time.Second)
	if err != nil {
		t.Fatalf("NewSessionTokenWithTTL: %v", err)
	}
	if _, ok := store.RevokeAdminSession(shortTok, secret); !ok {
		t.Fatal("expected valid short-lived token to be revoked")
	}
	if got := store.RevokedAdminSessionCount(); got != 1 {
		t.Fatalf("RevokedAdminSessionCount = %d, want 1", got)
	}

	mu.Lock()
	now = now.Add(15 * time.Second)
	mu.Unlock()

	if err := store.ValidateAdminSession(shortTok, secret); !errors.Is(err, auth.ErrSessionExpired) {
		t.Fatalf("ValidateAdminSession after expiry = %v, want ErrSessionExpired", err)
	}
	if got := store.RevokedAdminSessionCount(); got != 0 {
		t.Fatalf("expired revoked session was not pruned: count = %d, want 0", got)
	}
}

func TestAdminSessionExpiryAndRevocation_StreamStillAuthorized(t *testing.T) {
	store := newRemediationAuthStore(t)
	if err := store.CreateAdmin("admin", "strong-password-123"); err != nil {
		t.Fatalf("CreateAdmin: %v", err)
	}
	secret := []byte("session-secret-32-bytes-minimum!")
	now := time.Now().UTC()
	var mu sync.Mutex
	store.SetClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})

	tok, err := auth.NewSessionTokenWithTTL("admin", secret, time.Hour)
	if err != nil {
		t.Fatalf("NewSessionTokenWithTTL: %v", err)
	}

	var capturedCtx context.Context
	h := store.AdminAPIMiddleware(secret, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedCtx = r.Context()
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/admin/test", nil)
	req.AddCookie(&http.Cookie{Name: "muninn_session", Value: tok})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("initial admin request = %d, want 200", w.Code)
	}
	if err := store.StreamStillAuthorized(capturedCtx, ""); err != nil {
		t.Fatalf("StreamStillAuthorized while valid = %v, want nil", err)
	}

	mu.Lock()
	now = now.Add(2 * time.Hour)
	mu.Unlock()
	if err := store.StreamStillAuthorized(capturedCtx, ""); !errors.Is(err, auth.ErrSessionExpired) {
		t.Fatalf("StreamStillAuthorized after 24h expiry = %v, want ErrSessionExpired", err)
	}

	mu.Lock()
	now = now.Add(-90 * time.Minute)
	mu.Unlock()
	var hookPrincipal, hookReason string
	store.RegisterRevocationHook("test-hook", func(principalKey, reason string) {
		hookPrincipal = principalKey
		hookReason = reason
	})
	if _, ok := store.RevokeAdminSession(tok, secret); !ok {
		t.Fatal("RevokeAdminSession returned false")
	}
	if hookPrincipal != auth.AdminSessionPrincipal(tok) || hookReason != "logout" {
		t.Fatalf("revocation hook got (%q, %q), want (%q, logout)", hookPrincipal, hookReason, auth.AdminSessionPrincipal(tok))
	}
	if err := store.StreamStillAuthorized(capturedCtx, ""); !errors.Is(err, auth.ErrSessionRevoked) {
		t.Fatalf("StreamStillAuthorized after logout = %v, want ErrSessionRevoked", err)
	}

	replayReq := httptest.NewRequest(http.MethodGet, "/api/admin/test", nil)
	replayReq.AddCookie(&http.Cookie{Name: "muninn_session", Value: tok})
	replayW := httptest.NewRecorder()
	h.ServeHTTP(replayW, replayReq)
	if replayW.Code != http.StatusUnauthorized {
		t.Fatalf("replayed logged-out cookie returned %d, want 401", replayW.Code)
	}
}
