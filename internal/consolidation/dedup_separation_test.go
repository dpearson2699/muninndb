package consolidation

import (
	"context"
	"testing"

	"github.com/scrypster/muninndb/internal/storage"
)

func eng(concept, content string) *storage.Engram {
	return &storage.Engram{ID: storage.NewULID(), Concept: concept, Content: content, Embedding: []float32{1}}
}

// TestDedup_SeparationGuard_KeepsDivergingNearDuplicate is the end-to-end wiring
// proof: two memories with IDENTICAL embeddings that differ only in a number
// ("$99" vs "$149") must BOTH survive dedup — neither archived — because they are
// distinct facts, not duplicates. Before the fix, the higher-scored one is kept and
// the other is silently archived (destroyed).
func TestDedup_SeparationGuard_KeepsDivergingNearDuplicate(t *testing.T) {
	store, db, cleanup := testStoreWithDB(t)
	defer cleanup()
	ctx := context.Background()
	vault := "dedup_sep"
	ws := store.ResolveVaultPrefix(vault)
	embed := []float32{1, 0, 0, 0} // identical vectors → cosine 1.0

	id99 := writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "Founder pricing is $99 per month",
		Confidence: 0.9, Relevance: 0.9, Stability: 30, Embedding: embed,
	})
	id149 := writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "Founder pricing is $149 per month",
		Confidence: 0.5, Relevance: 0.5, Stability: 30, Embedding: embed,
	})

	w := &Worker{Engine: &mockEngineInterface{store: store}, MaxDedup: 100, MaxTransitive: 100}
	report := &ConsolidationReport{}
	if err := w.runPhase2Dedup(ctx, store, ws, report, vault); err != nil {
		t.Fatal(err)
	}

	if report.MergedEngrams != 0 {
		t.Errorf("MergedEngrams = %d, want 0 (diverging facts must not merge)", report.MergedEngrams)
	}
	if report.DedupSeparated != 1 {
		t.Errorf("DedupSeparated = %d, want 1", report.DedupSeparated)
	}
	for _, id := range []storage.ULID{id99, id149} {
		got, err := store.GetEngram(ctx, ws, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State == storage.StateArchived {
			t.Errorf("engram %s was archived — a distinct fact was destroyed", got.Content)
		}
	}
}

// TestDedup_SeparationGuard_NoTagContamination pins the refute-pass blocking bug:
// in a mixed cluster (survivor + a true duplicate + a numeric-diverging member),
// the survivor must absorb the TRUE duplicate's tag but NEVER the separated
// member's tag — a fact the guard declared distinct must not have its provenance
// cross-labeled onto the survivor.
func TestDedup_SeparationGuard_NoTagContamination(t *testing.T) {
	store, db, cleanup := testStoreWithDB(t)
	defer cleanup()
	ctx := context.Background()
	vault := "dedup_tagcontam"
	ws := store.ResolveVaultPrefix(vault)
	embed := []float32{1, 0, 0, 0}

	repID := writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "Founder pricing is $99 per month",
		Confidence: 0.9, Relevance: 0.9, Stability: 30, Embedding: embed, Tags: []string{"rep_tag"},
	})
	// True duplicate of the survivor (same number) — its tag SHOULD be absorbed.
	writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "Founder pricing is $99 per month",
		Confidence: 0.5, Relevance: 0.5, Stability: 30, Embedding: embed, Tags: []string{"truedup_tag"},
	})
	// Numeric-diverging member — its tag MUST NOT leak onto the survivor.
	writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "Founder pricing is $149 per month",
		Confidence: 0.4, Relevance: 0.4, Stability: 30, Embedding: embed, Tags: []string{"diverging_tag"},
	})
	writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "Company pricing is $149 per month",
		Confidence: 0.4, Relevance: 0.4, Stability: 30, Embedding: embed, Tags: []string{"company"},
	})
	writeEngramWithEmbedding(t, ctx, store, db, ws, &storage.Engram{
		Concept: "pricing", Content: "The founder plan costs $99/mo",
		Confidence: 0.5, Relevance: 0.5, Stability: 30, Embedding: embed, Tags: []string{"paraphrase"},
	})

	w := &Worker{Engine: &mockEngineInterface{store: store}, MaxDedup: 100, MaxTransitive: 100}
	if err := w.runPhase2Dedup(ctx, store, ws, &ConsolidationReport{}, vault); err != nil {
		t.Fatal(err)
	}

	rep, err := store.GetEngram(ctx, ws, repID)
	if err != nil {
		t.Fatal(err)
	}
	tags := map[string]bool{}
	for _, tg := range rep.Tags {
		tags[tg] = true
	}
	if !tags["truedup_tag"] {
		t.Error("survivor should absorb the TRUE duplicate's tag")
	}
	if !tags["paraphrase"] {
		t.Error("survivor should absorb the $99 paraphrase's tag")
	}
	if tags["diverging_tag"] || tags["company"] {
		t.Errorf("CONTAMINATION: survivor absorbed the separated $149 member's tag; tags=%v", rep.Tags)
	}
}

// TestDivergesOnLoadBearingToken is the pattern-separation core: memories that
// differ in a number, date, or negation must be judged DISTINCT (guard=true) even
// though they'd embed nearly identically; true paraphrases must be judged mergeable
// (guard=false). Bias: refuse-to-merge over destroy — but never so trigger-happy it
// blocks genuine duplicates.
func TestDivergesOnLoadBearingToken(t *testing.T) {
	cases := []struct {
		name        string
		a, b        *storage.Engram
		wantDiverge bool
	}{
		// The strategy's exact destruction cases — MUST be kept apart.
		{"pricing number differs", eng("pricing", "Founder pricing is $99 per month"),
			eng("pricing", "Founder pricing is $149 per month"), true},
		{"runway number differs", eng("runway", "Runway was 8 months in May"),
			eng("runway", "Runway is 11 months after the bridge"), true},
		{"cac number differs", eng("cac", "CAC ceiling is 80 dollars"),
			eng("cac", "CAC ceiling raised to 120 dollars"), true},
		{"contraction", eng("policy", "We ship"), eng("policy", "We don't ship"), true},
		{"curly contraction", eng("policy", "We should ship"), eng("policy", "We shouldn’t ship"), true},
		{"signed amount", eng("floor", "+5"), eng("floor", "-5"), true},
		{"signed fraction", eng("floor", "+.5"), eng("floor", "−.5"), true},
		{"month order", eng("launch", "March to April"), eng("launch", "April to March"), true},
		{"date order", eng("launch", "2025-03-04"), eng("launch", "2025-04-03"), true},
		{"negation asymmetry", eng("policy", "We ship on Fridays"),
			eng("policy", "We do not ship on Fridays"), true},
		{"correction marker", eng("vendor", "The contract with Acme is active"),
			eng("vendor", "The contract with Acme was cancelled"), true},
		{"year differs", eng("launch", "Launch planned for 2025"),
			eng("launch", "Launch planned for 2026"), true},
		{"month differs", eng("review", "Board review in March"),
			eng("review", "Board review in April"), true},

		// True duplicates / benign paraphrases — MUST remain mergeable.
		{"same number reworded", eng("pricing", "Founder pricing is $99 per month"),
			eng("pricing", "The founder plan costs $99/mo"), false},
		{"pure paraphrase no numbers", eng("dana", "Dana owns brand and design"),
			eng("dana", "Dana is responsible for branding and design"), false},
		{"US thousands separator equivalent", eng("arr", "ARR crossed 1,000,000"),
			eng("arr", "ARR crossed 1000000"), false},
		{"identical", eng("x", "the sky is blue"), eng("x", "the sky is blue"), false},

		// Conservative normalization — ambiguous formats are treated as DISTINCT
		// (safe over-fire) so a real numeric difference can never collapse.
		{"trailing-zero decimal kept distinct (safe)", eng("rate", "Conversion is 2.50 percent"),
			eng("rate", "Conversion is 2.5 percent"), true},
		{"european thousands not collapsed to 1", eng("cost", "Cost is 1.000 dollars"),
			eng("cost", "Cost is 1 dollar"), true},
		{"european decimal not collapsed to 15", eng("margin", "Margin is 1,5 percent"),
			eng("margin", "Margin is 15 percent"), true},

		{"same number different currency", eng("price", "It costs $99"),
			eng("price", "It costs 99 euros"), true},
		{"currency symbols", eng("price", "It costs £99"), eng("price", "It costs €99"), true},
		{"attached units", eng("dose", "Take 10mg daily"), eng("dose", "Take 10g daily"), true},
		{"entity swap", eng("office", "The office is in Boston"),
			eng("office", "The office is in NYC"), true},
		{"spelled-out numbers", eng("runway", "Runway is eight months"),
			eng("runway", "Runway is nine months"), true},
		{"two substitutions", eng("schedule", "Marta covers the morning shift"),
			eng("schedule", "Ari covers the afternoon shift"), true},
		{"role reversal", eng("policy", "Marta must approve Ari"),
			eng("policy", "Ari must approve Marta"), true},
		{"different environments", eng("staging", "Maintenance starts on Friday."),
			eng("production", "Maintenance starts on Friday."), true},
		{"reordered roles", eng("finance sales", "Requires approval."),
			eng("sales finance", "Requires approval."), true},
		{"different offices", eng("New York", "The office is open."),
			eng("Boston", "The office is open."), true},
		{"same concept", eng("East campus", "Maintenance starts on Friday."),
			eng("east campus", "Maintenance starts on Friday."), false},
		{"repeated name", eng("policy", "Marta must approve Marta"),
			eng("policy", "Marta must approve Marta."), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := Worker{DryRun: true, MaxDedup: 1}
			for _, pair := range [][]*storage.Engram{{tc.a, tc.b}, {tc.b, tc.a}} {
				report := &ConsolidationReport{}
				if err := w.deduplicate(t.Context(), [8]byte{}, report, pair); err != nil {
					t.Fatal(err)
				}
				if (report.DedupSeparated == 1) != tc.wantDiverge || report.DedupSeparated+report.MergedEngrams != 1 {
					t.Errorf("%q and %q: separated %d, merged %d, want divergence %v", pair[0].Content, pair[1].Content, report.DedupSeparated, report.MergedEngrams, tc.wantDiverge)
				}
			}
		})
	}
}

func TestDreamPreservesDistinctClaims(t *testing.T) {
	const vault = "notes"
	rows := dreamRows(20)
	for i := 2; i <= 5; i++ {
		rows[i] = rows[1]
	}
	rows[1].Trust = storage.TrustInferred
	rows[2].Trust = storage.TrustUntrusted
	rows[3].Importance = .98
	rows[4].MemoryType = storage.TypeDecision
	rows[5].State = storage.StatePaused
	rows[6].Content = "My favourite colour is purple."
	rows[7].Content = "My favourite colour is cyan."
	rows[7].Embedding = rows[6].Embedding
	rows[8].Content = "I have a favourite colour."
	rows[8].Confidence = 1
	rows[8].Embedding = rows[6].Embedding
	w, ids := writeDreamRows(t, vault, rows)
	store := w.Engine.Store()
	ws := store.ResolveVaultPrefix(vault)
	for _, dry := range []bool{true, false} {
		r := runDream(t, w, vault, dry).Reports[0]
		if r.DedupClusters != 2 || r.DedupSeparated != 6 || r.MergedEngrams != 1 {
			t.Errorf("dry=%t: got %d clusters, %d separated, %d merged, want 2, 6, 1", dry, r.DedupClusters, r.DedupSeparated, r.MergedEngrams)
		}
		for i, id := range ids[:9] {
			row, err := store.GetEngramUncached(t.Context(), ws, id)
			if err != nil {
				t.Fatal(err)
			}
			want := storage.StateActive
			if i == 5 {
				want = storage.StatePaused
			} else if i == 1 && !dry {
				want = storage.StateArchived
			}
			if row.State != want {
				t.Errorf("dry=%t: row %d is %s, want %s", dry, i, row.State, want)
			}
		}
	}
}

func TestDreamSeparatesSubjectsAcrossClusters(t *testing.T) {
	const vault = "maintenance"
	rows := dreamRows(7)
	rows[0].Concept, rows[0].Content = "development", "The service window opens on Friday."
	rows[1].Concept, rows[1].Content = "production", "Service starts Friday for Σ"
	rows[1].Tags = []string{"production"}
	rows[2].Concept, rows[2].Content = "site Σ", " Service starts Friday for ς "
	rows[3] = rows[2]
	rows[3].Concept, rows[3].Confidence = " SITE ς ", .5
	rows[4].Concept, rows[4].Content = "staging", "Testing starts Monday."
	rows[5] = rows[4]
	rows[5].Concept = "production"
	rows[6] = rows[4]
	rows[6].Content, rows[6].Confidence = "Testing starts Monday", 1
	w, ids := writeDreamRows(t, vault, rows)
	w.MinDedupVaultSize = 3
	w.MaxDedup = 1
	store := w.Engine.Store()
	ws := store.ResolveVaultPrefix(vault)
	for pass, wantMerges := range []int{1, 1, 0} {
		dry := pass == 0
		r := runDream(t, w, vault, dry).Reports[0]
		if r.MergedEngrams != wantMerges {
			t.Errorf("pass %d: merged %d, want %d", pass, r.MergedEngrams, wantMerges)
		}
		for i, id := range ids {
			row, err := store.GetEngramUncached(t.Context(), ws, id)
			if err != nil {
				t.Fatal(err)
			}
			want := storage.StateActive
			if !dry && i == 3 {
				want = storage.StateArchived
			}
			if row.State != want || i == 0 && len(row.Tags) != 0 {
				t.Errorf("dry=%t: row %d is %s with tags %v, want %s and original tags, merged %d", dry, i, row.State, row.Tags, want, r.MergedEngrams)
			}
		}
	}
}
