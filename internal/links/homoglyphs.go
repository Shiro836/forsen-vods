package links

const defaultMaxCandidates = 50

// ExpandHomoglyphs generates OCR homoglyph candidate variants for rawID in
// Hamming-distance order (original rawID always at index 0, then 1-char flips,
// then 2-char flips, etc.), capped at maxCandidates (default 50).
// Confusable groups: {'I','l','1'} and {'0','O','Q','o'}.
func ExpandHomoglyphs(rawID string, maxCandidates int) []string {
	if rawID == "" {
		return nil
	}
	if maxCandidates <= 0 {
		maxCandidates = defaultMaxCandidates
	}

	out := make([]string, 0, min(maxCandidates, 16))
	out = append(out, rawID)
	if maxCandidates == 1 {
		return out
	}

	type confPos struct {
		idx  int
		alts []byte
	}
	var positions []confPos
	for i := 0; i < len(rawID); i++ {
		if alts := homoglyphAlternatives(rawID[i]); len(alts) > 0 {
			positions = append(positions, confPos{idx: i, alts: alts})
		}
	}
	if len(positions) == 0 {
		return out
	}

	buf := []byte(rawID)
	var emit func(startPos, remaining int)
	emit = func(startPos, remaining int) {
		if len(out) >= maxCandidates {
			return
		}
		if remaining == 0 {
			out = append(out, string(buf))
			return
		}
		limit := len(positions) - remaining
		for p := startPos; p <= limit; p++ {
			cp := positions[p]
			orig := buf[cp.idx]
			for _, alt := range cp.alts {
				buf[cp.idx] = alt
				emit(p+1, remaining-1)
				if len(out) >= maxCandidates {
					buf[cp.idx] = orig
					return
				}
			}
			buf[cp.idx] = orig
		}
	}

	for dist := 1; dist <= len(positions) && len(out) < maxCandidates; dist++ {
		emit(0, dist)
	}
	return out
}

func homoglyphAlternatives(c byte) []byte {
	switch c {
	case 'I':
		return []byte{'l', '1'}
	case 'l':
		return []byte{'I', '1'}
	case '1':
		return []byte{'I', 'l'}
	case '0':
		return []byte{'O', 'Q', 'o'}
	case 'O':
		return []byte{'0', 'Q', 'o'}
	case 'Q':
		return []byte{'0', 'O', 'o'}
	case 'o':
		return []byte{'0', 'O', 'Q'}
	default:
		return nil
	}
}

// ExpandSecondaryOCRVariants generates second-stage OCR recovery candidates for rawID
// using single-position same-shape case/glyph flips (and, if batch capacity remains,
// 1-primary + 1-secondary pairs), capped at maxCandidates (default 50).
// Intended strictly for batched YouTube Data API v3 calls (<=50 IDs in 1 API unit)
// when primary homoglyph resolution returns 0 matches.
func ExpandSecondaryOCRVariants(rawID string, maxCandidates int) []string {
	if rawID == "" {
		return nil
	}
	if maxCandidates <= 0 {
		maxCandidates = defaultMaxCandidates
	}

	seen := map[string]struct{}{rawID: {}}
	out := make([]string, 0, min(maxCandidates, 32))
	buf := []byte(rawID)

	// Stage 2A: single-position same-shape case/glyph flips (Hamming distance 1).
	for i := 0; i < len(rawID) && len(out) < maxCandidates; i++ {
		alts := secondaryOCRAlternatives(rawID[i])
		if len(alts) == 0 {
			continue
		}
		orig := buf[i]
		for _, alt := range alts {
			buf[i] = alt
			cand := string(buf)
			if _, dup := seen[cand]; !dup {
				seen[cand] = struct{}{}
				out = append(out, cand)
				if len(out) >= maxCandidates {
					break
				}
			}
		}
		buf[i] = orig
	}

	// Stage 2B: if batch slots remain, pair 1 primary homoglyph flip with 1 secondary flip
	// at a distinct position so simultaneous OCR errors (e.g. 'U'->'u' + '0'->'Q') resolve
	// within the same single 50-ID API v3 request.
	for i := 0; i < len(rawID) && len(out) < maxCandidates; i++ {
		pAlts := homoglyphAlternatives(rawID[i])
		if len(pAlts) == 0 {
			continue
		}
		origI := buf[i]
		for _, pAlt := range pAlts {
			buf[i] = pAlt
			for j := 0; j < len(rawID) && len(out) < maxCandidates; j++ {
				if j == i {
					continue
				}
				sAlts := secondaryOCRAlternatives(rawID[j])
				if len(sAlts) == 0 {
					continue
				}
				origJ := buf[j]
				for _, sAlt := range sAlts {
					buf[j] = sAlt
					cand := string(buf)
					if _, dup := seen[cand]; !dup {
						seen[cand] = struct{}{}
						out = append(out, cand)
						if len(out) >= maxCandidates {
							break
						}
					}
				}
				buf[j] = origJ
			}
		}
		buf[i] = origI
	}

	return out
}

func secondaryOCRAlternatives(c byte) []byte {
	switch c {
	case 'c':
		return []byte{'C'}
	case 'C':
		return []byte{'c'}
	case 'u':
		return []byte{'U'}
	case 'U':
		return []byte{'u'}
	case 'p':
		return []byte{'P'}
	case 'P':
		return []byte{'p'}
	case 'v':
		return []byte{'V'}
	case 'V':
		return []byte{'v'}
	case 'w':
		return []byte{'W'}
	case 'W':
		return []byte{'w'}
	case 's':
		return []byte{'S', '5'}
	case 'S':
		return []byte{'s', '5'}
	case '5':
		return []byte{'S', 's'}
	case 'x':
		return []byte{'X'}
	case 'X':
		return []byte{'x'}
	case 'z':
		return []byte{'Z', '2'}
	case 'Z':
		return []byte{'z', '2'}
	case '2':
		return []byte{'Z', 'z'}
	case 'k':
		return []byte{'K'}
	case 'K':
		return []byte{'k'}
	case 'j':
		return []byte{'J'}
	case 'J':
		// Adjacent underscore + vertical stroke (e.g. "_l", "_I") can read as "_J" at 1x resolution.
		return []byte{'j', 'l', 'I', '1'}
	case 'i':
		return []byte{'l', 'I', '1'}
	case 'l':
		return []byte{'i', 'L'}
	case 'L':
		return []byte{'l', 'I', '1'}
	case 'I', '1':
		return []byte{'i'}
	case '8':
		return []byte{'B'}
	case 'B':
		return []byte{'8'}
	case '6':
		return []byte{'G'}
	case 'G':
		return []byte{'6'}
	case 'n':
		return []byte{'h'}
	case 'h':
		return []byte{'n'}
	default:
		return nil
	}
}
