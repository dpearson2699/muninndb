package mcp

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
)

func TestConsolidateRejectsMalformedRequests(t *testing.T) {
	for _, tc := range []struct {
		name, ids, content string
	}{
		{"null after valid IDs", `%[1]q,%[2]q,null`, "East closure"},
		{"over limit", `%[1]q,%[2]q` + strings.Repeat(",5", 49), "East closure"},
		{"invalid ID", `%[1]q,"bad"`, "East closure"},
		{"duplicate source", `%[1]q,%[3]q`, "East closure"},
		{"blank content", `%[1]q,%[2]q`, " \t "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, srv, store, cleanup := newDebtServer(t)
			defer cleanup()
			at := time.Date(2025, 1, 2, 12, 0, 0, 0, time.UTC)
			a := sessionWrite(t, srv, "default", "signals", "The east signal is red.", at)
			b := sessionWrite(t, srv, "default", "tracks", "The east track is closed.", at)
			eng.WaitWriteTimeIdle()
			ids := fmt.Sprintf(tc.ids, a, b, strings.ToLower(a))
			body := fmt.Sprintf(`{"jsonrpc":"2.0","method":"tools/call","id":1,"params":{"name":"muninn_consolidate","arguments":{"ids":[%s],"merged_content":%q}}}`, ids, tc.content)
			rec := postRPC(t, srv, body)
			resp := decodeResp(t, rec.Body.String())
			if resp.Error == nil || resp.Error.Code != -32602 {
				t.Errorf("want invalid params, got %s", rec.Body)
			}
			eng.WaitWriteTimeIdle()
			ws := store.ResolveVaultPrefix("default")
			if err := store.ScanEngrams(t.Context(), ws, func(row *storage.Engram) error {
				if row.State != storage.StateActive || (row.ID.String() != a && row.ID.String() != b) {
					t.Errorf("unexpected record %s in state %v", row.ID, row.State)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
