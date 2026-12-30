package consolidation

import (
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/scrypster/muninndb/internal/storage"
)

// Pattern separation for dedup. The dentate gyrus exists to ORTHOGONALIZE
// near-identical inputs — precisely the memories that differ in one load-bearing
// token (a number, a negation, a date) yet embed nearly identically. Cosine
// similarity alone is pattern COMPLETION with no separation stage, so at a 0.95
// threshold a small embedder will happily merge "pricing is $99" with "pricing is
// $149", or "runway was 8 months" with "runway is 11 months" — destroying a
// distinct fact and, worse, folding the loser's access-count into the survivor
// (assimilation + a frequency illusion). This guard is the separation stage:
// before dedup archives a near-duplicate, it must agree with the survivor on every
// load-bearing token. A difference means they are NOT duplicates — they are an
// update or a contradiction — and both are kept (recall's supersedes-aware ranking
// and contradiction surfacing handle them). Bias: refuse-to-merge over destroy.
//
// SCOPE — this guard catches divergence on NUMBERS, DATES, and NEGATION only.
// Known blind spots (a merge here can still destroy a distinct fact), all documented
// follow-ups, none of which this increment claims to solve:
//   - Entity/noun swaps: "office in Boston" vs "…NYC", "we use Postgres" vs "…Mongo".
//   - Same-magnitude currency/unit swaps: "$99" vs "99 euros" (symbols are dropped;
//     only the number 99 is compared). Adjacent to the headline example, so called out.
//   - Spelled-out numbers: "eight months" vs "nine months" (words, not digits).
// Broadening to content-word/entity divergence needs NER or a token-set diff and is a
// separate increment.

var (
	negatedContraction = regexp.MustCompile(`n['’]t\b`)
	// numbers: digit runs with optional thousands separators / decimals, so
	// "$1,299.00" and "80" are captured. NOTE: currency/unit SYMBOLS are dropped by
	// tokenization, so "$99" and "99 euros" both reduce to "99" and are NOT
	// distinguished — a same-magnitude currency swap is a documented blind spot
	// (see the follow-ups note below), same class as the entity-swap gap.
	reNumber = regexp.MustCompile(`[+−-]?(?:\d[\d,]*(?:\.\d+)?|\.\d+)`)
	// 4-digit years (1900–2099) — the common date token in memories.
	reYear = regexp.MustCompile(`\b(?:19|20)\d{2}\b`)
	// US thousands grouping only: 1-3 digits then one-or-more ",ddd" groups, whole
	// token. Used to safely strip commas ONLY when unambiguous.
	reUSThousands = regexp.MustCompile(`^[+−-]?\d{1,3}(?:,\d{3})+$`)
)

// negationMarkers are words whose presence flips or corrects a claim. If one
// memory carries a negation the other does not, they assert different things.
var negationMarkers = map[string]bool{
	"not": true, "never": true, "no": true, "none": true, "cannot": true,
	"cant": true, "dont": true, "doesnt": true, "didnt": true, "isnt": true,
	"arent": true, "wasnt": true, "werent": true, "wont": true, "without": true,
	"rejected": true, "denied": true, "declined": true, "reversed": true,
	"deprecated": true, "cancelled": true, "canceled": true, "invalid": true,
}

var monthMarkers = map[string]bool{
	"january": true, "february": true, "march": true, "april": true, "may": true,
	"june": true, "july": true, "august": true, "september": true, "october": true,
	"november": true, "december": true, "jan": true, "feb": true, "mar": true,
	"apr": true, "jun": true, "jul": true, "aug": true, "sep": true, "sept": true,
	"oct": true, "nov": true, "dec": true,
}

func divergesOnLoadBearingToken(a, b *storage.Engram) bool {
	ta := loadBearingText(a)
	tb := loadBearingText(b)
	return !slices.Equal(numbers(ta), numbers(tb)) ||
		!slices.Equal(dateTokens(ta), dateTokens(tb)) ||
		!maps.Equal(negationSet(ta), negationSet(tb))
}

func loadBearingText(e *storage.Engram) string {
	// Concept + Content carry the claim; Summary is derived, so skip it.
	return strings.ToLower(e.Concept + " " + e.Content)
}

func numbers(s string) []string {
	matches := reNumber.FindAllString(s, -1)
	for i, n := range matches {
		matches[i] = normalizeNumber(n)
	}
	return matches
}

// normalizeNumber collapses ONLY unambiguous formatting equivalences, and leaves
// every ambiguous form intact so a genuine numeric difference can never silently
// collapse (refuse-to-merge over destroy). Concretely:
//   - commas are stripped only for the US thousands pattern "1,000" (→ "1000"); a
//     European decimal like "1,5" is left as-is (so it never equals "15").
//   - decimals are NOT trimmed: "1.000" (which may be European thousands = 1000)
//     stays "1.000" and never collapses to "1". The cost is that "2.50" and "2.5"
//     are treated as distinct (a harmless over-fire that keeps both), which is the
//     safe side of the line.
func normalizeNumber(n string) string {
	if reUSThousands.MatchString(n) {
		n = strings.ReplaceAll(n, ",", "")
	}
	return n
}

func dateTokens(s string) []string {
	out := reYear.FindAllString(s, -1)
	for _, w := range strings.FieldsFunc(s, splitNonWord) {
		if monthMarkers[w] {
			out = append(out, canonicalMonth(w))
		}
	}
	return out
}

func canonicalMonth(m string) string {
	if len(m) >= 3 {
		return m[:3]
	}
	return m
}

func negationSet(s string) map[string]bool {
	out := map[string]bool{}
	if negatedContraction.MatchString(s) {
		out["not"] = true
	}
	for _, w := range strings.FieldsFunc(s, splitNonWord) {
		if negationMarkers[w] {
			out[w] = true
		}
	}
	return out
}

func splitNonWord(r rune) bool {
	return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
}
