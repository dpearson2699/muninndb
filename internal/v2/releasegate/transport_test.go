package releasegate

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/mcp"
	"github.com/scrypster/muninndb/internal/stream"
	"github.com/stretchr/testify/require"
)

func serveMCP(t *testing.T, s *mcp.MCPServer) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- s.ServeListener(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		defer s.Close()
		require.NoError(t, s.Shutdown(ctx))
		require.ErrorIs(t, <-done, http.ErrServerClosed)
	})
	return "http://" + ln.Addr().String()
}

func rpc(t *testing.T, url, body string) *http.Response {
	t.Helper()
	method := http.MethodPost
	if body == "" {
		method = http.MethodGet
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer sample")
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func TestGate_Issue07_StreamPreAdmissionAndParallelShutdown(t *testing.T) {
	registry := stream.NewRegistry(stream.Config{GlobalMaxBytes: 16384, ReserveWait: time.Millisecond, RetryAfter: 2 * time.Second})
	server := mcp.New("", nil, "sample", nil, nil, nil)
	server.SetStreamRegistry(registry)
	var dispatched atomic.Int32
	server.SetWriteGate(func() error { dispatched.Add(1); return errors.New("dispatch reached") })
	base := serveMCP(t, server)
	sse := rpc(t, base+"/mcp", "")
	require.Equal(t, http.StatusOK, sse.StatusCode)
	scanner := bufio.NewScanner(sse.Body)
	require.True(t, scanner.Scan())
	require.Equal(t, "event: endpoint", scanner.Text())
	require.True(t, scanner.Scan())
	endpoint := base + strings.TrimPrefix(scanner.Text(), "data: ")
	held, err := registry.Register(t.Context(), stream.StreamMeta{Kind: stream.KindMCPSSE})
	require.NoError(t, err)
	defer held.Close()
	permit, err := held.Reserve(t.Context(), 16384)
	require.NoError(t, err)
	const body = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"muninn_remember","arguments":{"content":"quartzite"}}}`
	refused := rpc(t, endpoint, body)
	require.Equal(t, http.StatusTooManyRequests, refused.StatusCode)
	require.Equal(t, "2", refused.Header.Get("Retry-After"))
	require.Zero(t, dispatched.Load())
	permit.Release()
	accepted := rpc(t, endpoint, body)
	require.Equal(t, http.StatusOK, accepted.StatusCode)
	require.Equal(t, int32(1), dispatched.Load())
	require.Less(t, shutdownStreams(t), time.Second)
}

func shutdownStreams(t testing.TB) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	reg := stream.NewRegistry(stream.DefaultConfig())
	var workers, ready sync.WaitGroup
	const n = 200
	ready.Add(n)
	for i := range n {
		handle, err := reg.Register(ctx, stream.StreamMeta{Kind: stream.KindMCPSSE, SessionID: fmt.Sprint(i)})
		require.NoError(t, err)
		_, err = handle.Reserve(ctx, 1024)
		require.NoError(t, err)
		workers.Go(func() {
			ready.Done()
			<-handle.Context().Done()
			handle.Close()
		})
	}
	ready.Wait()
	require.Equal(t, n, reg.ActiveCount())
	start := time.Now()
	count := reg.SealAndCancel("shutdown")
	workers.Wait()
	elapsed := time.Since(start)
	require.NoError(t, ctx.Err())
	require.Equal(t, n, count)
	require.Zero(t, reg.ActiveCount())
	require.Zero(t, reg.GlobalReservedBytes())
	_, err := reg.Register(ctx, stream.StreamMeta{})
	require.ErrorIs(t, err, stream.ErrRegistrySealed)
	return elapsed
}

type sessionSource struct{ mcp.EngineInterface }

func (*sessionSource) Session(_ context.Context, _ string, req mcp.SessionRequest) (*mcp.SessionSummary, error) {
	result := &mcp.SessionSummary{Since: req.Since, Total: 2}
	for _, id := range []string{"01ARZ3NDEKTSV4RRFFQ69G5FAW", "01ARZ3NDEKTSV4RRFFQ69G5FAV"} {
		if req.Before == "" || id < req.Before {
			result.Writes = append(result.Writes, mcp.SessionEntry{ID: id, Concept: "雪\"\\<>&" + strings.Repeat("q", 20000), CreatedAt: req.Since.Add(time.Hour)})
		}
	}
	return result, nil
}

func TestGate_Issue13_PageEncoderBudgetSignedCursorsAndImmutableHNSW(t *testing.T) {
	t.Parallel()
	t.Run("MCP wire", func(t *testing.T) {
		s := mcp.New("", &sessionSource{}, "sample", nil, nil, nil)
		url := serveMCP(t, s) + "/mcp"
		fetch := func(cursor string, valid bool) mcp.SessionSummary {
			t.Helper()
			req := fmt.Sprintf(`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"muninn_session","arguments":{"since":"2026-01-01T00:00:00Z","max_bytes":99999,"cursor":%q}}}`, cursor)
			resp := rpc(t, url, req)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			wire, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			var reply struct {
				Result struct{ Content []struct{ Text string } }
				Error  *mcp.JSONRPCError
			}
			require.NoError(t, json.Unmarshal(wire, &reply))
			if !valid {
				require.NotNil(t, reply.Error)
				require.Equal(t, -32602, reply.Error.Code)
				return mcp.SessionSummary{}
			}
			require.Nil(t, reply.Error)
			require.Len(t, wire, 16<<10)
			require.Len(t, reply.Result.Content, 1)
			var summary mcp.SessionSummary
			require.NoError(t, json.Unmarshal([]byte(reply.Result.Content[0].Text), &summary))
			require.Len(t, summary.Writes, 1)
			require.Contains(t, summary.Writes[0].TruncatedFields, "concept")
			require.True(t, strings.HasPrefix(summary.Writes[0].Concept, "雪\"\\<>&"))
			return summary
		}
		first := fetch("", true)
		require.NotEmpty(t, first.NextCursor)
		require.Equal(t, first.Writes[0].ID, first.NextBefore)
		payload, sig, ok := strings.Cut(first.NextCursor, ".")
		require.True(t, ok)
		fetch(payload+"."+strings.Repeat("A", len(sig)), false)
		second := fetch(first.NextCursor, true)
		require.Less(t, second.Writes[0].ID, first.Writes[0].ID)
		require.Empty(t, second.NextCursor)
	})
	t.Run("packed graph and delta", graphGeneration)
}
