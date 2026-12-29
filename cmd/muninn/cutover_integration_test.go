//go:build integration

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/config"
	"github.com/scrypster/muninndb/internal/replication"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/migrate"
	"github.com/scrypster/muninndb/internal/v2/policy"
	v2replication "github.com/scrypster/muninndb/internal/v2/replication"
	v2storage "github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/stretchr/testify/require"
)

func daemonRequest(t *testing.T, client *http.Client, url, body string, want int) (http.Header, string) {
	t.Helper()
	var resp *http.Response
	var err error
	if body == "" {
		resp, err = client.Get(url)
	} else {
		resp, err = client.Post(url, "application/json", strings.NewReader(body))
	}
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, want, resp.StatusCode, "%s: %s", url, data)
	return resp.Header, string(data)
}

func waitHTTP(ctx context.Context, url string, status int, fragment string) error {
	for ctx.Err() == nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode == status && bytes.Contains(data, []byte(fragment)) {
				return nil
			}
		}
		if err := waitLease(ctx, 10*time.Millisecond); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func TestDaemonClusterCutover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	nodes := make([]map[string]string, 2)
	var members []config.ClusterMember
	for i, id := range []string{"alpha", "beta"} {
		addrs, err := allocateAddresses("rest", "ui", "grpc", "mbp", "mcp", "cluster", "metrics")
		require.NoError(t, err)
		nodes[i] = addrs
		members = append(members, config.ClusterMember{ID: id, Addr: addrs["cluster"], Role: []string{"primary", "replica"}[i]})
	}
	ca := t.TempDir()
	issuer := replication.NewClusterTLS(config.TLSConfig{Enabled: true, AutoGenDir: ca})
	require.NoError(t, issuer.Bootstrap("probe", ca))
	tlsConfig, err := issuer.ClientTLSConfig()
	require.NoError(t, err)
	peerClient := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}, Timeout: 5 * time.Second}
	defer peerClient.CloseIdleConnections()
	dirs := []string{}
	var stops []func()
	var stoppedHead v2replication.Position
	for i, node := range nodes {
		dir := t.TempDir()
		cfg := config.ClusterDefaults()
		dirs = append(dirs, dir)
		cfg.Enabled = true
		require.NoError(t, issuer.RotateCert(members[i].ID))
		certDir := t.TempDir()
		cfg.TLS = config.TLSConfig{Enabled: true, CAFile: filepath.Join(ca, "ca.crt"), CertFile: filepath.Join(certDir, "peer.crt"), KeyFile: filepath.Join(certDir, "peer.key")}
		for name, path := range map[string]string{"node.crt": cfg.TLS.CertFile, "node.key": cfg.TLS.KeyFile} {
			raw, err := os.ReadFile(filepath.Join(ca, name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0600))
		}
		cfg.NodeID = members[i].ID
		cfg.Role = members[i].Role
		cfg.BindAddr = node["cluster"]
		cfg.ClusterSecret = strings.Repeat("q", 32)
		cfg.Members = members
		cfg.HeartbeatMS = 50
		cfg.LeaseTTL = 1
		require.NoError(t, config.SaveClusterConfig(dir, cfg))
		cmd := daemonCommand(dir, node, "--daemon", "--data", dir, "--metrics-addr", node["metrics"], "--log-level", "debug")
		cmd.Env = append(cmd.Env, "MUNINN_LOCAL_EMBED=0")
		var output bytes.Buffer
		cmd.Stderr = &output
		require.NoError(t, cmd.Start())
		stop := sync.OnceFunc(func() {
			start := time.Now()
			_ = cmd.Process.Signal(os.Interrupt)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("daemon exit: %v", err)
				}
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				<-done
				t.Error("shutdown timeout")
			}
			if t.Failed() {
				t.Log(output.String())
				return
			}
			elapsed := time.Since(start)
			require.Less(t, elapsed, time.Second)
			t.Logf("%s shutdown %s", cfg.NodeID, elapsed)
			for _, addr := range node {
				ln, err := net.Listen("tcp", addr)
				require.NoError(t, err)
				ln.Close()
			}
			db, err := v2storage.Open(v2storage.Options{Path: filepath.Join(dir, "pebble-v2"), Clock: policy.NewSystemClock(), ReadOnly: true})
			require.NoError(t, err)
			state, err := db.Cluster().Load()
			require.NoError(t, err)
			require.NoError(t, db.Close())
			if stoppedHead.Seq != 0 {
				require.Equal(t, stoppedHead, state.Head)
			}
			stoppedHead = state.Head
		})
		stops = append(stops, stop)
		t.Cleanup(stop)
	}
	leader := "http://" + nodes[0]["rest"]
	follower := "http://" + nodes[1]["rest"]
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	client := &http.Client{Jar: jar, Timeout: 5 * time.Second}
	for _, base := range []string{leader, follower} {
		require.NoError(t, waitHTTP(ctx, base+"/api/ready", 200, ""))
	}
	for _, version := range []string{`{"PeerProtocol":2,"StorageSchema":3}`, `{"PeerProtocol":3,"StorageSchema":2}`} {
		for _, op := range []string{"hello", "join"} {
			body := `{"Version":` + version + `}`
			if op == "join" {
				body = `{"Hello":` + body + `}`
			}
			_, result := daemonRequest(t, peerClient, "https://"+nodes[0]["cluster"]+"/v2/cluster/"+op, body, 426)
			require.Contains(t, result, `"PeerProtocol":3`)
			require.Contains(t, result, `"StorageSchema":3`)
		}
	}
	for _, sub := range []string{"info", "status"} {
		out, err := daemonCommand(dirs[0], nodes[0], "cluster", sub, "--json", "--addr", leader).CombinedOutput()
		require.NoError(t, err, string(out))
		require.Contains(t, string(out), "beta")
	}
	daemonRequest(t, client, "http://"+nodes[0]["ui"]+"/api/auth/login", `{"username":"root","password":"password"}`, 200)
	events, err := client.Get(leader + "/api/admin/cluster/events")
	require.NoError(t, err)
	defer events.Body.Close()
	require.Equal(t, 200, events.StatusCode)
	const write = `{"vault":"default","concept":"tree","content":"pear orchard"}`
	_, data := daemonRequest(t, client, leader+"/api/engrams", write, 201)
	var row struct{ ID string }
	require.NoError(t, json.Unmarshal([]byte(data), &row))
	require.NotEmpty(t, row.ID)
	require.NoError(t, waitHTTP(ctx, follower+"/api/engrams/"+row.ID+"?read_only=true", 200, "pear orchard"))
	_, stats := daemonRequest(t, http.DefaultClient, follower+"/api/stats", "", 200)
	require.Contains(t, stats, "\"engram_count\":1")
	require.NoError(t, waitHTTP(ctx, follower+"/api/ready", 200, "ready"))
	headers, _ := daemonRequest(t, client, follower+"/api/engrams", write, 421)
	require.Equal(t, nodes[0]["cluster"], headers.Get("X-Muninn-Cortex"))
	line, err := bufio.NewReader(events.Body).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "event: entry\n", line)
	events.Body.Close()
	out, err := daemonCommand(dirs[0], nodes[0], "cluster", "failover", "--target", "beta", "--addr", leader, "--yes").CombinedOutput()
	require.NoError(t, err, string(out))
	require.NoError(t, waitHTTP(ctx, follower+"/api/ready", 200, ""))
	_, data = daemonRequest(t, client, follower+"/api/engrams", `{"vault":"default","concept":"fruit","content":"apple orchard"}`, 201)
	require.NoError(t, json.Unmarshal([]byte(data), &row))
	require.NoError(t, waitHTTP(ctx, leader+"/api/engrams/"+row.ID+"?read_only=true", 200, "apple orchard"))
	for _, base := range []string{leader, follower} {
		_, stats := daemonRequest(t, http.DefaultClient, base+"/api/stats", "", 200)
		require.Contains(t, stats, "\"engram_count\":2")
	}
	require.NoError(t, waitHTTP(ctx, leader+"/api/ready", 200, "ready"))
	stops[1]()
	require.NoError(t, waitHTTP(ctx, leader+"/api/ready", 503, "unavailable"))
	daemonRequest(t, client, leader+"/api/engrams", write, 503)
}

func TestStartMigratesLegacy(t *testing.T) {
	dir := t.TempDir()
	raw, err := storage.OpenPebble(filepath.Join(dir, "pebble"), storage.DefaultOptions())
	require.NoError(t, err)
	require.NoError(t, replication.CheckAndSetSchemaVersion(raw))
	runner := migrate.NewRunner(raw)
	migrate.RegisterMigrations(runner)
	_, err = runner.Run()
	require.NoError(t, err)
	legacy := storage.NewPebbleStore(raw, storage.PebbleStoreConfig{})
	ws := legacy.VaultPrefix("default")
	require.NoError(t, legacy.WriteVaultName(ws, "default"))
	var key storage.ULID
	for i := range 1000 {
		key, err = legacy.WriteEngram(t.Context(), ws, &storage.Engram{Concept: "tree", Content: fmt.Sprintf("orchard notes %d", i), Confidence: 1, State: storage.StateActive})
		require.NoError(t, err)
	}
	require.NoError(t, legacy.Close())
	addr, err := allocateAddresses("cluster")
	require.NoError(t, err)
	cfg := config.ClusterDefaults()
	cfg.Enabled, cfg.Role, cfg.BindAddr = true, "primary", addr["cluster"]
	cfg.ClusterSecret = strings.Repeat("s", 32)
	cfg.LeaseTTL, cfg.HeartbeatMS = 1, 50
	require.NoError(t, config.SaveClusterConfig(dir, cfg))
	cmd := muninnCmd(dir, "start")
	cmd.Env = append(cmd.Env, "MUNINN_LOCAL_EMBED=0")
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { muninnCmd(dir, "stop").Run(); waitForDead(5 * time.Second) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = waitHTTP(ctx, "http://"+integrationAddrs["mcp"]+"/mcp/health", 200, `"status":"migrating"`)
	rest := "http://" + integrationAddrs["rest"]
	if err == nil {
		err = waitHTTP(ctx, rest+"/api/ready", 503, `"status":"migrating"`)
	}
	startErr := cmd.Wait()
	require.NoError(t, startErr, output.String())
	require.NoError(t, err)
	_, data := daemonRequest(t, http.DefaultClient, rest+"/api/engrams/"+key.String()+"?read_only=true", "", 200)
	require.Contains(t, data, "orchard notes 999")
	result := mcpTool(t, readTokenFile(), "muninn_read", map[string]any{"vault": "default", "id": key.String()})
	require.Equal(t, "orchard notes 999", result["content"])
	require.DirExists(t, filepath.Join(dir, "pebble"))
	require.DirExists(t, filepath.Join(dir, "pebble-v2"))
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	client := &http.Client{Jar: jar, Timeout: 5 * time.Second}
	daemonRequest(t, client, "http://"+integrationAddrs["ui"]+"/api/auth/login", `{"username":"root","password":"password"}`, 200)
	backup := filepath.Join(t.TempDir(), "backup")
	body, err := json.Marshal(map[string]string{"output_dir": backup})
	require.NoError(t, err)
	daemonRequest(t, client, rest+"/api/admin/backup", string(body), 200)
	_, store, err := openReadOnlyStore(backup)
	require.NoError(t, err)
	defer store.Close()
	memory, err := store.GetEngram(t.Context(), store.VaultPrefix("default"), key)
	require.NoError(t, err)
	require.Equal(t, "orchard notes 999", memory.Content)
	require.FileExists(t, filepath.Join(backup, "auth_secret"))
}
