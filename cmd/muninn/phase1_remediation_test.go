package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunGracefulShutdown_RefusesCloseStoreWhenWorkerOrTransportHangs(t *testing.T) {
	t.Run("hanging phase 3 worker skips closeStore and returns error", func(t *testing.T) {
		releaseWorker := make(chan struct{})
		defer close(releaseWorker)
		var storeClosed atomic.Bool

		err := runGracefulShutdown(shutdownPlan{
			cognitiveWorkers: []namedStop{
				{
					name: "stuck-contradiction",
					stop: func() error {
						<-releaseWorker
						return nil
					},
				},
			},
			closeStore: func() error {
				storeClosed.Store(true)
				return nil
			},
			phase1Graceful: 20 * time.Millisecond,
			phase1Total:    40 * time.Millisecond,
			phase2Timeout:  20 * time.Millisecond,
			phase3Timeout:  40 * time.Millisecond,
			phase4Timeout:  100 * time.Millisecond,
		})
		if !errors.Is(err, errShutdownIncomplete) {
			t.Fatalf("runGracefulShutdown err = %v, want errShutdownIncomplete", err)
		}
		if storeClosed.Load() {
			t.Fatal("closeStore ran even though a phase 3 worker failed to stop within budget")
		}
	})

	t.Run("hanging transport drain skips closeStore and returns error", func(t *testing.T) {
		releaseTransport := make(chan struct{})
		defer close(releaseTransport)
		var storeClosed atomic.Bool

		err := runGracefulShutdown(shutdownPlan{
			transports: []transportShutdown{
				{
					name: "stuck-rest",
					shutdown: func(ctx context.Context) error {
						<-releaseTransport
						return nil
					},
					forceClose: func() error { return nil },
				},
			},
			closeStore: func() error {
				storeClosed.Store(true)
				return nil
			},
			phase1Graceful: 20 * time.Millisecond,
			phase1Total:    50 * time.Millisecond,
			phase2Timeout:  20 * time.Millisecond,
			phase3Timeout:  20 * time.Millisecond,
			phase4Timeout:  100 * time.Millisecond,
		})
		if !errors.Is(err, errShutdownIncomplete) {
			t.Fatalf("runGracefulShutdown err = %v, want errShutdownIncomplete", err)
		}
		if storeClosed.Load() {
			t.Fatal("closeStore ran even though a transport handler never stopped")
		}
	})
}

func TestProbeAndWaitForDaemonReady_RequiresMatchingPIDAndNonce(t *testing.T) {
	t.Run("rejects non-JSON 200 response", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("plain text ok"))
		}))
		defer srv.Close()

		res, err := probeDaemonHealthOnce(srv.URL, false)
		if err != nil {
			t.Fatalf("probeDaemonHealthOnce: %v", err)
		}
		if res.ready || res.migrating || res.validJSON {
			t.Fatalf("non-JSON 200 must not report ready/migrating/validJSON: %+v", res)
		}
	})

	t.Run("rejects mismatched pid or boot_nonce and accepts exact match", func(t *testing.T) {
		var mode atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode.Load() {
			case 0:
				_, _ = w.Write([]byte(`{"status":"ok","pid":999999,"boot_nonce":"nonce-expected"}`))
			case 1:
				_, _ = w.Write([]byte(`{"status":"ok","pid":4242,"boot_nonce":"wrong-nonce"}`))
			default:
				_, _ = w.Write([]byte(`{"status":"ok","pid":4242,"boot_nonce":"nonce-expected"}`))
			}
		}))
		defer srv.Close()

		exitCh := make(chan error, 1)
		errMismatchPID := waitForDaemonReady(context.Background(), daemonReadyOptions{
			healthURL:      srv.URL,
			expectedPID:    4242,
			expectedNonce:  "nonce-expected",
			startupTimeout: 60 * time.Millisecond,
			pollInterval:   15 * time.Millisecond,
		}, exitCh, func() bool { return true })
		if errMismatchPID == nil {
			t.Fatal("waitForDaemonReady accepted mismatched PID")
		}

		mode.Store(1)
		errMismatchNonce := waitForDaemonReady(context.Background(), daemonReadyOptions{
			healthURL:      srv.URL,
			expectedPID:    4242,
			expectedNonce:  "nonce-expected",
			startupTimeout: 60 * time.Millisecond,
			pollInterval:   15 * time.Millisecond,
		}, exitCh, func() bool { return true })
		if errMismatchNonce == nil {
			t.Fatal("waitForDaemonReady accepted mismatched boot_nonce")
		}

		mode.Store(2)
		if err := waitForDaemonReady(context.Background(), daemonReadyOptions{
			healthURL:      srv.URL,
			expectedPID:    4242,
			expectedNonce:  "nonce-expected",
			startupTimeout: time.Second,
			pollInterval:   15 * time.Millisecond,
		}, exitCh, func() bool { return true }); err != nil {
			t.Fatalf("waitForDaemonReady rejected exact pid+boot_nonce match: %v", err)
		}
	})
}

func TestMigrationHealthProbes_ServeMigratingAnd503ReadyThenHandoff(t *testing.T) {
	bound, err := preBindListeners(context.Background(), []listenerSpec{
		{name: "mcp", addr: "127.0.0.1:0"},
		{name: "rest", addr: "127.0.0.1:0"},
	}, 1, 10*time.Millisecond, nil)
	if err != nil {
		t.Fatalf("preBindListeners: %v", err)
	}
	defer bound.CloseAll()

	mcpAddr := bound.Addr("mcp")
	restAddr := bound.Addr("rest")
	const nonce = "test-migration-nonce-01"
	setPhase, stopProbes := startMigrationHealthProbes(bound.Peek("mcp"), bound.Peek("rest"), nil, os.Getpid(), nonce)
	setPhase("migrating", "schema_v2")

	client := &http.Client{Timeout: time.Second}
	checkHealth := func(u string) {
		t.Helper()
		resp, err := client.Get(u)
		if err != nil {
			t.Fatalf("GET %s: %v", u, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", u, resp.StatusCode)
		}
		var payload map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			t.Fatalf("decode %s: %v", u, err)
		}
		if payload["status"] != "migrating" {
			t.Fatalf("%s status = %v, want migrating", u, payload["status"])
		}
		if payload["phase"] != "schema_v2" {
			t.Fatalf("%s phase = %v, want schema_v2", u, payload["phase"])
		}
		if payload["boot_nonce"] != nonce {
			t.Fatalf("%s boot_nonce = %v, want %q", u, payload["boot_nonce"], nonce)
		}
		if int(payload["pid"].(float64)) != os.Getpid() {
			t.Fatalf("%s pid = %v, want %d", u, payload["pid"], os.Getpid())
		}
	}

	checkHealth("http://" + mcpAddr + "/mcp/health")
	checkHealth("http://" + restAddr + "/api/health")

	readyResp, err := client.Get("http://" + restAddr + "/api/ready")
	if err != nil {
		t.Fatalf("GET /api/ready during migration: %v", err)
	}
	readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/ready during migration = %d, want 503", readyResp.StatusCode)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	stopProbes(stopCtx)
	stopCancel()

	realREST := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"status":"ok","pid":%d,"boot_nonce":%q}`, os.Getpid(), nonce)
		}),
	}
	restLn := bound.Take("rest")
	go func() { _ = realREST.Serve(restLn) }()
	defer realREST.Close()

	afterResp, err := client.Get("http://" + restAddr + "/api/health")
	if err != nil {
		t.Fatalf("GET /api/health after handoff: %v", err)
	}
	body, _ := io.ReadAll(afterResp.Body)
	afterResp.Body.Close()
	if afterResp.StatusCode != http.StatusOK {
		t.Fatalf("after handoff status = %d body=%q", afterResp.StatusCode, string(body))
	}
	res, err := probeDaemonHealthOnce("http://"+restAddr+"/api/health", false)
	if err != nil || !res.ready || res.pid != os.Getpid() || res.bootNonce != nonce {
		t.Fatalf("probeDaemonHealthOnce after handoff = (%+v, %v), want ready=true matching pid/nonce", res, err)
	}
}
