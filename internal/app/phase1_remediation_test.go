package app

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/scrypster/muninndb/internal/storage"
)

func TestResolveRESTLinkRelation_TwoDifferentUnknownNamesConflict(t *testing.T) {
	if _, _, _, err := ResolveRESTLinkRelation("custom_alpha", "custom_beta"); err == nil {
		t.Fatal("expected conflict error for two different unknown relation names")
	} else {
		var appErr *Error
		if !errors.As(err, &appErr) || appErr.Code != CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument, got %v", err)
		}
	}

	relType, known, _, err := ResolveRESTLinkRelation("custom_alpha", "CUSTOM_ALPHA")
	if err != nil {
		t.Fatalf("matching unknown relation names should succeed, got: %v", err)
	}
	if known || relType != uint16(storage.RelRelatesTo) {
		t.Fatalf("expected unknown fallback (relType=%d, known=false), got (%d, %v)", storage.RelRelatesTo, relType, known)
	}

	if _, err := ResolveInlineRelationStrings("custom_a", "custom_b"); err == nil {
		t.Fatal("expected conflict error from ResolveInlineRelationStrings for differing unknown names")
	} else {
		var appErr *Error
		if !errors.As(err, &appErr) || appErr.Code != CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument, got %v", err)
		}
	}

	if _, _, _, err := ResolveRESTLinkRelation("custom_a", float64(0)); err == nil {
		t.Fatal("expected conflict when unknown relation string paired with numeric rel_type 0")
	}
}

func TestEncodePage_RejectsImpossibleBudget(t *testing.T) {
	type env struct {
		Header string   `json:"header"`
		Items  []string `json:"items"`
	}
	_, err := EncodePage(PageSpec[string, env]{
		Items:    []string{"hello"},
		MaxBytes: 10,
		BuildEnvelope: func(items []string, _ string, _ bool) env {
			return env{Header: "this-header-alone-exceeds-ten-bytes", Items: items}
		},
		MeasureWire: func(e env) (int, error) {
			b, err := json.Marshal(e)
			return len(b), err
		},
	})
	if err == nil {
		t.Fatal("expected EncodePage to fail when empty envelope exceeds MaxBytes")
	}
	var appErr *Error
	if !errors.As(err, &appErr) || appErr.Code != CodeTooLarge {
		t.Fatalf("expected CodeTooLarge error, got %v", err)
	}
}
