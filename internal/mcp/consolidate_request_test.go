package mcp

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

func TestConsolidateRejectsMalformedRequests(t *testing.T) {
	const signal = "The east signal is red."
	for _, tc := range []struct {
		name, ids, content string
		code               int
	}{
		{"null after valid IDs", `%[1]q,%[2]q,null`, "East closure", -32602},
		{"over limit", `%[1]q,%[2]q` + strings.Repeat(",5", 49), "East closure", -32602},
		{"invalid ID", `%[1]q,"bad"`, "East closure", -32602},
		{"duplicate source", `%[1]q,%[3]q`, "East closure", -32602},
		{"blank content", `%[1]q,%[2]q`, " \t ", -32602},
		{"conflicting link", `%[1]q,%[2]q`, signal, -32009},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, srv, store, cleanup := newDebtServer(t)
			defer cleanup()
			at := time.Date(2025, 1, 2, 12, 0, 0, 0, time.UTC)
			a := sessionWrite(t, srv, "default", "signals", signal, at)
			b := sessionWrite(t, srv, "default", "tracks", "The east track is closed.", at)
			if _, err := eng.Link(t.Context(), &mbp.LinkRequest{Vault: "default", SourceID: a, TargetID: b, RelType: uint16(storage.RelSupports), Weight: 1}); err != nil {
				t.Fatal(err)
			}
			eng.WaitWriteTimeIdle()
			ids := fmt.Sprintf(tc.ids, a, b, strings.ToLower(a))
			body := fmt.Sprintf(`{"jsonrpc":"2.0","method":"tools/call","id":1,"params":{"name":"muninn_consolidate","arguments":{"ids":[%s],"merged_content":%q}}}`, ids, tc.content)
			rec := postRPC(t, srv, body)
			resp := decodeResp(t, rec.Body.String())
			if resp.Error == nil || resp.Error.Code != tc.code {
				t.Errorf("want JSON-RPC error %d, got %s", tc.code, rec.Body)
			}
			eng.WaitWriteTimeIdle()
			ws := store.ResolveVaultPrefix("default")
			count := 0
			if err := store.ScanEngrams(t.Context(), ws, func(row *storage.Engram) error {
				count++
				if row.State != storage.StateActive || (row.ID.String() != a && row.ID.String() != b) {
					t.Errorf("unexpected record %s in state %v", row.ID, row.State)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if count != 2 {
				t.Errorf("got %d records, want both originals only", count)
			}
		})
	}
}
