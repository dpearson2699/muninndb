package rest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

func TestConsolidateEndpointRejectsMalformedRequests(t *testing.T) {
	const first = "01J0000000000000000000007Y"
	const second = "01J0000000000000000000007Z"
	for _, tc := range []struct {
		name, id, content, suffix string
		status                    int
	}{
		{"punctuation aliases second source", "01J0000000000000000000007!", "Combined rows", "", http.StatusUnprocessableEntity},
		{"duplicate source", strings.ToLower(first), "Combined rows", "", http.StatusUnprocessableEntity},
		{"blank content", second, " \t ", "", http.StatusUnprocessableEntity},
		{"trailing object", second, "Combined rows", " {}", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng := newRESTEngine(t)
			store := eng.Store()
			ws := store.ResolveVaultPrefix("default")
			for _, text := range []string{first, second} {
				id, err := storage.ParseULID(text)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := store.WriteEngram(t.Context(), ws, &storage.Engram{ID: id, Concept: "row", Content: text, State: storage.StateActive}); err != nil {
					t.Fatal(err)
				}
			}
			s := NewServer("", NewEngineWrapper(eng, nil), nil, nil, nil, EmbedInfo{}, EnrichInfo{}, nil, "", nil)
			body := fmt.Sprintf(`{"ids":[%q,%q],"merged_content":%q}%s`, first, tc.id, tc.content, tc.suffix)
			rec := httptest.NewRecorder()
			s.mux.ServeHTTP(rec, withFullCtx(httptest.NewRequest(http.MethodPost, "/api/consolidate", strings.NewReader(body))))
			if rec.Code != tc.status {
				t.Errorf("got HTTP %d, want %d: %s", rec.Code, tc.status, rec.Body)
			}
			eng.WaitWriteTimeIdle()
			count := 0
			if err := store.ScanEngrams(t.Context(), ws, func(row *storage.Engram) error {
				count++
				if row.State != storage.StateActive || row.Content != row.ID.String() {
					t.Errorf("unexpected row %s: state %v, content %q", row.ID, row.State, row.Content)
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

func TestConsolidateEndpointConflictingLink(t *testing.T) {
	eng := newRESTEngine(t)
	ctx := t.Context()
	const content = "The east signal is red."
	a, err := eng.Write(ctx, &WriteRequest{Vault: "default", Concept: "signals", Content: content})
	if err != nil {
		t.Fatal(err)
	}
	b, err := eng.Write(ctx, &WriteRequest{Vault: "default", Concept: "tracks", Content: "The east track is closed."})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Link(ctx, &mbp.LinkRequest{Vault: "default", SourceID: a.ID, TargetID: b.ID, RelType: uint16(storage.RelSupports), Weight: 1}); err != nil {
		t.Fatal(err)
	}
	eng.WaitWriteTimeIdle()
	s := NewServer("", NewEngineWrapper(eng, nil), nil, nil, nil, EmbedInfo{}, EnrichInfo{}, nil, "", nil)
	body := fmt.Sprintf(`{"ids":[%q,%q],"merged_content":%q}`, a.ID, b.ID, content)
	rec := httptest.NewRecorder()
	s.mux.ServeHTTP(rec, withFullCtx(httptest.NewRequest(http.MethodPost, "/api/consolidate", strings.NewReader(body))))
	if rec.Code != http.StatusConflict {
		t.Errorf("got HTTP %d, want 409: %s", rec.Code, rec.Body)
	}
}
