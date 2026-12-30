package consolidation

import (
	"context"
	"maps"
	"regexp"
	"slices"
	"strings"
	"unicode"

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

func foldedText(s string) string {
	return strings.Map(func(r rune) rune {
		for {
			next := unicode.SimpleFold(r)
			if next <= r {
				return next
			}
			r = next
		}
	}, strings.TrimSpace(s))
}

func sharedContent(ctx context.Context, candidates []*storage.Engram) (map[string]bool, error) {
	firstConcept := make(map[string]string)
	shared := make(map[string]bool)
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		content := foldedText(candidate.Content)
		concept := strings.TrimSpace(candidate.Concept)
		if first, ok := firstConcept[content]; !ok {
			firstConcept[content] = concept
		} else if !strings.EqualFold(first, concept) {
			shared[content] = true
		}
	}
	return shared, nil
}

type claimMarkers struct{ quantities, dates, negations string }

type dedupClaim struct {
	concept, content           string
	shared                     bool
	conceptWords, contentWords claimWords
	markers                    claimMarkers
}

func clusterClaims(ctx context.Context, members []*storage.Engram, shared map[string]bool) (map[*storage.Engram]*dedupClaim, error) {
	type text struct{ concept, content string }
	unique := make(map[text]*dedupClaim)
	claims := make(map[*storage.Engram]*dedupClaim, len(members))
	groups := make(map[claimMarkers][]*dedupClaim)
	for _, member := range members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := text{member.Concept, member.Content}
		if claim := unique[key]; claim != nil {
			claims[member] = claim
			continue
		}
		s := loadBearingText(member)
		claim := &dedupClaim{
			concept: foldedText(member.Concept),
			content: foldedText(member.Content),
			markers: claimMarkers{
				quantities: strings.Join(quantityTokens(s), "\x00"),
				dates:      strings.Join(dateTokens(s), "\x00"),
				negations:  strings.Join(slices.Sorted(maps.Keys(negationSet(s))), "\x00"),
			},
		}
		claim.shared = shared[claim.content]
		groups[claim.markers] = append(groups[claim.markers], claim)
		unique[key] = claim
		claims[member] = claim
	}
	for _, group := range groups {
		if len(group) < 2 {
			continue
		}
		concepts, contents := wordIndex{}, wordIndex{}
		for _, claim := range group {
			claim.contentWords.tokens = reWord.FindAllString(claim.content, -1)
			claim.conceptWords.tokens = reWord.FindAllString(claim.concept, -1)
			contents.add(claim.concept, &claim.contentWords)
			if len(claim.conceptWords.tokens) > maxWordSubstitutions {
				concepts.add("", &claim.conceptWords)
			}
		}
		if err := concepts.markSubstitutions(ctx); err != nil {
			return nil, err
		}
		if err := contents.markSubstitutions(ctx); err != nil {
			return nil, err
		}
	}
	return claims, nil
}

const maxWordSubstitutions = 2

type claimWords struct {
	tokens   []string
	distinct bool
}

type wordKey struct {
	length    int
	position  int
	signature string
}

type wordIndex map[wordKey][]*claimWords

func (index wordIndex) add(concept string, words *claimWords) {
	n := len(words.tokens)
	if n <= maxWordSubstitutions {
		key := wordKey{n, 0, concept}
		index[key] = append(index[key], words)
		return
	}
	const parts = maxWordSubstitutions + 1
	for pos := range parts {
		var part strings.Builder
		for i := pos; i < n; i += parts {
			part.WriteString(words.tokens[i])
			part.WriteByte(0)
		}
		key := wordKey{n, pos, part.String()}
		index[key] = append(index[key], words)
	}
}

func (index wordIndex) markSubstitutions(ctx context.Context) error {
	for _, group := range index {
		hasVariants := slices.ContainsFunc(group[1:], func(words *claimWords) bool {
			return !slices.Equal(words.tokens, group[0].tokens)
		})
		if !hasVariants {
			continue
		}
		for _, a := range group {
			if err := ctx.Err(); err != nil {
				return err
			}
			if a.distinct {
				continue
			}
			for _, b := range group {
				if a != b && substitutedWords(a.tokens, b.tokens) {
					a.distinct, b.distinct = true, true
					break
				}
			}
		}
	}
	return ctx.Err()
}

func (winner *dedupClaim) canAbsorb(member *dedupClaim) bool {
	if member.shared && winner.content != member.content {
		return false
	}
	requireConcept := winner.shared || member.shared || winner.conceptWords.distinct || member.conceptWords.distinct
	if requireConcept && winner.concept != member.concept {
		return false
	}
	requireWording := winner.contentWords.distinct || member.contentWords.distinct
	if requireWording && !slices.Equal(winner.contentWords.tokens, member.contentWords.tokens) {
		return false
	}
	return winner.markers == member.markers
}

func substitutedWords(left, right []string) bool {
	changes := 0
	for i, word := range left {
		if word != right[i] {
			changes++
			if changes > maxWordSubstitutions {
				return false
			}
		}
	}
	return changes == 1 || changes == maxWordSubstitutions && len(left) > maxWordSubstitutions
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
