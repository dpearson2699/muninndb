package consolidation

import (
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/scrypster/muninndb/internal/storage"
)

var (
	negatedContraction = regexp.MustCompile(`n['’]t\b`)
	reWord             = regexp.MustCompile(`[\p{L}\p{M}]+`)
	reQuantity         = regexp.MustCompile(`[\p{Sc}%‰°]|[+−-]?(?:\d[\d,]*(?:\.\d+)?|\.\d+)`)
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
	sameConcept := strings.EqualFold(strings.TrimSpace(a.Concept), strings.TrimSpace(b.Concept))
	if !sameConcept && strings.EqualFold(strings.TrimSpace(a.Content), strings.TrimSpace(b.Content)) {
		return true
	}
	ta := loadBearingText(a)
	tb := loadBearingText(b)
	return !slices.Equal(quantityTokens(ta), quantityTokens(tb)) ||
		!slices.Equal(dateTokens(ta), dateTokens(tb)) ||
		!maps.Equal(negationSet(ta), negationSet(tb)) ||
		substitutedWords(a.Content, b.Content, sameConcept) ||
		substitutedWords(a.Concept, b.Concept, false)
}

func substitutedWords(a, b string, sameConcept bool) bool {
	if a == b {
		return false
	}
	left, right := reWord.FindAllString(a, -1), reWord.FindAllString(b, -1)
	if len(left) != len(right) || len(left) < 3 && !sameConcept {
		return false
	}
	changes := 0
	for i, word := range left {
		if !strings.EqualFold(word, right[i]) {
			changes++
		}
	}
	return changes == 1 || changes == 2 && len(left) > 2
}

func loadBearingText(e *storage.Engram) string {
	// Concept + Content carry the claim; Summary is derived, so skip it.
	return strings.ToLower(e.Concept + " " + e.Content)
}

func quantityTokens(s string) []string {
	matches := reQuantity.FindAllString(s, -1)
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
