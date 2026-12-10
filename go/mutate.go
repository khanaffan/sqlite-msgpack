package msgpackblob

import "math"

const (
	editSet      = 0
	editInsert   = 1
	editReplace  = 2
	editRemove   = 3
	editArrayIns = 4
)

func mapKey(a []byte, n, i int) ([]byte, bool) {
	kb := a[i]
	var klen, koff int
	switch {
	case kb >= 0xa0 && kb <= 0xbf:
		klen, koff = int(kb&0x1f), i+1
	case kb == mpStr8 && i+2 <= n:
		klen, koff = int(a[i+1]), i+2
	case kb == mpStr16 && i+3 <= n:
		klen, koff = int(read16(a, i+1)), i+3
	case kb == mpStr32 && i+5 <= n:
		klen, koff = int(read32(a, i+1)), i+5
	default:
		return nil, false
	}
	// Bounds guard (matches decode keyAt): a truncated key length must not slice
	// past the end of the blob — the C++ reference defers to skipOne, which fails
	// the pair and aborts the edit gracefully.
	if klen > n-koff {
		return nil, false
	}
	return a[koff : koff+klen], true
}

func editMap(out *[]byte, a []byte, n, icur int, zkey []byte, zpath string, pi int, newBin []byte, mode int) int {
	if icur >= n {
		return rcError
	}
	b := a[icur]
	var count, dataOff int
	if b >= 0x80 && b <= 0x8f {
		count, dataOff = int(b&0x0f), icur+1
	} else if b == mpMap16 {
		if icur+3 > n {
			return rcError
		}
		count, dataOff = int(read16(a, icur+1)), icur+3
	} else if b == mpMap32 {
		if icur+5 > n {
			return rcError
		}
		count, dataOff = int(read32(a, icur+1)), icur+5
	} else {
		if mode == editReplace || mode == editRemove {
			iend := skipOne(a, n, icur)
			if iend != 0 {
				*out = append(*out, a[icur:iend]...)
			}
			return rcOK
		}
		return rcError
	}

	newCount := uint32(count)
	var tmp []byte
	cur2 := dataOff
	foundKey := false

	for j := 0; j < count; j++ {
		if cur2 >= n {
			return rcError
		}
		kstr, kok := mapKey(a, n, cur2)
		valOff := skipOne(a, n, cur2)
		if valOff == 0 {
			return rcError
		}
		pairEnd := skipOne(a, n, valOff)
		if pairEnd == 0 {
			return rcError
		}

		isMatch := kok && bytesEqual(kstr, zkey)

		if isMatch {
			foundKey = true
			if mode == editInsert {
				tmp = append(tmp, a[cur2:pairEnd]...)
			} else {
				var vbuf []byte
				rc, skip := editStep(&vbuf, a, n, valOff, zpath, pi, newBin, mode)
				if rc != rcOK {
					return rc
				}
				if skip {
					newCount--
				} else {
					tmp = append(tmp, a[cur2:valOff]...)
					tmp = append(tmp, vbuf...)
				}
			}
		} else {
			tmp = append(tmp, a[cur2:pairEnd]...)
		}
		cur2 = pairEnd
	}

	if !foundKey {
		if mode == editSet || mode == editInsert {
			kind, _, _, _ := pathStep(zpath, pi)
			if kind != stepEnd {
				iend := skipOne(a, n, icur)
				if iend != 0 {
					*out = append(*out, a[icur:iend]...)
				}
				return rcOK
			}
			encString(&tmp, zkey)
			tmp = append(tmp, newBin...)
			newCount++
		} else {
			iend := skipOne(a, n, icur)
			if iend != 0 {
				*out = append(*out, a[icur:iend]...)
			}
			return rcOK
		}
	}

	encMapHeader(out, newCount)
	*out = append(*out, tmp...)
	return rcOK
}

func editArray(out *[]byte, a []byte, n, icur int, stepIdx int64, zpath string, pi int, newBin []byte, mode int) int {
	if icur >= n {
		return rcError
	}
	b := a[icur]
	var count, dataOff int
	if b >= 0x90 && b <= 0x9f {
		count, dataOff = int(b&0x0f), icur+1
	} else if b == mpArray16 {
		if icur+3 > n {
			return rcError
		}
		count, dataOff = int(read16(a, icur+1)), icur+3
	} else if b == mpArray32 {
		if icur+5 > n {
			return rcError
		}
		count, dataOff = int(read32(a, icur+1)), icur+5
	} else {
		if mode == editReplace || mode == editRemove {
			iend := skipOne(a, n, icur)
			if iend != 0 {
				*out = append(*out, a[icur:iend]...)
			}
			return rcOK
		}
		return rcError
	}

	newCount := uint32(count)
	var tmp []byte
	cur2 := dataOff
	foundIt := false

	for j := 0; j < count; j++ {
		eEnd := skipOne(a, n, cur2)
		if eEnd == 0 {
			return rcError
		}

		if int64(j) == stepIdx {
			foundIt = true
			if mode == editArrayIns {
				tmp = append(tmp, newBin...)
				tmp = append(tmp, a[cur2:eEnd]...)
				newCount++
			} else if mode == editInsert {
				tmp = append(tmp, a[cur2:eEnd]...)
			} else {
				var ebuf []byte
				rc, skip := editStep(&ebuf, a, n, cur2, zpath, pi, newBin, mode)
				if rc != rcOK {
					return rc
				}
				if skip {
					newCount--
				} else {
					tmp = append(tmp, ebuf...)
				}
			}
		} else {
			tmp = append(tmp, a[cur2:eEnd]...)
		}
		cur2 = eEnd
	}

	if !foundIt {
		if mode == editArrayIns {
			tmp = append(tmp, newBin...)
			newCount++
		} else if (mode == editSet || mode == editInsert) && stepIdx == int64(count) {
			tmp = append(tmp, newBin...)
			newCount++
		} else if mode == editReplace || mode == editRemove {
			iend := skipOne(a, n, icur)
			if iend != 0 {
				*out = append(*out, a[icur:iend]...)
			}
			return rcOK
		} else {
			return rcNotFound
		}
	}

	encArrayHeader(out, newCount)
	*out = append(*out, tmp...)
	return rcOK
}

// editStep returns (rc, skip).
func editStep(out *[]byte, a []byte, n, icur int, zpath string, pi int, newBin []byte, mode int) (int, bool) {
	kind, npi, key, stepIdx := pathStep(zpath, pi)

	switch kind {
	case stepEnd:
		if mode == editRemove {
			return rcOK, true
		}
		if mode == editArrayIns {
			return rcError, false
		}
		if mode == editInsert {
			iend := skipOne(a, n, icur)
			if iend != 0 {
				*out = append(*out, a[icur:iend]...)
			}
			return rcOK, false
		}
		*out = append(*out, newBin...)
		return rcOK, false
	case stepErr:
		return rcError, false
	case stepKey:
		return editMap(out, a, n, icur, []byte(key), zpath, npi, newBin, mode), false
	default: // stepIndex
		return editArray(out, a, n, icur, stepIdx, zpath, npi, newBin, mode), false
	}
}

// applyEdit applies a path-targeted edit; returns (rc, outBytes).
func applyEdit(a []byte, n int, zpath string, newBin []byte, mode int) (int, []byte) {
	if len(zpath) == 0 || zpath[0] != '$' {
		return rcError, nil
	}
	var out []byte
	rc, _ := editStep(&out, a, n, 0, zpath, 1, newBin, mode)
	return rc, out
}

// ── merge patch (RFC 7386) ──────────────────────────────────────────

// mergePatch applies an RFC 7386 merge patch; returns (rc, outBytes).
func mergePatch(a []byte, n, ia int, p []byte, np, ip int) (int, []byte) {
	var out []byte
	rc := mergePatchInto(&out, a, n, ia, p, np, ip, 0)
	return rc, out
}

type patchEntry struct {
	keyOff, valOff, pairEnd int
	matched                 bool
}

func mergePatchInto(out *[]byte, a []byte, n, ia int, p []byte, np, ip, depth int) int {
	if ip >= np {
		return rcError
	}
	if depth > MaxDepth {
		return rcError
	}
	pb := p[ip]

	if pb == mpNil {
		*out = append(*out, mpNil)
		return rcOK
	}

	pIsMap := (pb >= 0x80 && pb <= 0x8f) || pb == mpMap16 || pb == mpMap32
	if !pIsMap {
		pEnd := skipOne(p, np, ip)
		if pEnd != 0 {
			*out = append(*out, p[ip:pEnd]...)
		}
		return rcOK
	}

	var ab byte
	if ia < n {
		ab = a[ia]
	}
	aIsMap := (ab >= 0x80 && ab <= 0x8f) || ab == mpMap16 || ab == mpMap32

	var pCount, pDataOff int
	if pb >= 0x80 && pb <= 0x8f {
		pCount, pDataOff = int(pb&0x0f), ip+1
	} else if pb == mpMap16 {
		if ip+3 > np {
			return rcError
		}
		pCount, pDataOff = int(read16(p, ip+1)), ip+3
	} else {
		if ip+5 > np {
			return rcError
		}
		pCount, pDataOff = int(read32(p, ip+1)), ip+5
	}

	aCount, aDataOff := 0, 0
	if aIsMap {
		if ab >= 0x80 && ab <= 0x8f {
			aCount, aDataOff = int(ab&0x0f), ia+1
		} else if ab == mpMap16 {
			if ia+3 > n {
				aIsMap = false
			} else {
				aCount, aDataOff = int(read16(a, ia+1)), ia+3
			}
		} else if ia+5 > n {
			aIsMap = false
		} else {
			aCount, aDataOff = int(read32(a, ia+1)), ia+5
		}
	}

	// Pre-scan patch keys.
	if pCount > (np-pDataOff)/2+1 {
		return rcError
	}
	pIdx := make([]patchEntry, 0, pCount)
	pc2 := pDataOff
	for k := 0; k < pCount; k++ {
		if pc2 >= np {
			return rcError
		}
		valOff := skipOne(p, np, pc2)
		if valOff == 0 {
			return rcError
		}
		pairEnd := skipOne(p, np, valOff)
		if pairEnd == 0 {
			return rcError
		}
		pIdx = append(pIdx, patchEntry{keyOff: pc2, valOff: valOff, pairEnd: pairEnd})
		pc2 = pairEnd
	}

	var tmp []byte
	var newCount uint32

	if aIsMap {
		ac := aDataOff
		for j := 0; j < aCount; j++ {
			if ac >= n {
				return rcError
			}
			kstr, kok := mapKey(a, n, ac)
			aValOff := skipOne(a, n, ac)
			if aValOff == 0 {
				return rcError
			}
			aPairEnd := skipOne(a, n, aValOff)
			if aPairEnd == 0 {
				return rcError
			}

			foundInPatch := false
			patchIsNil := false
			pMatchVal := 0
			for k := range pIdx {
				pkey, pok := mapKey(p, np, pIdx[k].keyOff)
				if pok && kok && bytesEqual(pkey, kstr) {
					foundInPatch = true
					pMatchVal = pIdx[k].valOff
					patchIsNil = pIdx[k].valOff < np && p[pIdx[k].valOff] == mpNil
					pIdx[k].matched = true
					break
				}
			}

			if foundInPatch && patchIsNil {
				// drop
			} else if foundInPatch {
				var mb []byte
				mrc := mergePatchInto(&mb, a, n, aValOff, p, np, pMatchVal, depth+1)
				if mrc == rcOK {
					tmp = append(tmp, a[ac:aValOff]...)
					tmp = append(tmp, mb...)
					newCount++
				}
			} else {
				tmp = append(tmp, a[ac:aPairEnd]...)
				newCount++
			}
			ac = aPairEnd
		}
	}

	for k := range pIdx {
		if !pIdx[k].matched && pIdx[k].valOff < np && p[pIdx[k].valOff] != mpNil {
			tmp = append(tmp, p[pIdx[k].keyOff:pIdx[k].pairEnd]...)
			newCount++
		}
	}

	encMapHeader(out, newCount)
	*out = append(*out, tmp...)
	return rcOK
}

// ── integer-keyed property bags ───────────────────────────────────────

func propMapHeader(a []byte, n int) (count int, off int, ok bool) {
	if n == 0 {
		return 0, 0, false
	}
	b := a[0]
	var raw uint32
	switch {
	case (b & 0xf0) == mpFixmapMask:
		raw, off = uint32(b&0x0f), 1
	case b == mpMap16 && n >= 3:
		raw, off = read16(a, 1), 3
	case b == mpMap32 && n >= 5:
		raw, off = read32(a, 1), 5
	default:
		return 0, 0, false
	}
	if uint64(raw) > uint64(n-off)/2 {
		return 0, 0, false
	}
	return int(raw), off, true
}

// decodePropID decodes a map key at offset off as a property ID.
// Returns:
//
//	 1: valid nonnegative integer key in [0, math.MaxInt64] (id, next set)
//	 0: non-integer key (e.g. string); next set to end of key
//	-1: negative integer, uint64 > math.MaxInt64, or malformed key
func decodePropID(a []byte, n, off int) (status int, id int64, next int) {
	if off >= n {
		return -1, 0, 0
	}
	b := a[off]
	if b <= 0x7f {
		return 1, int64(b), off + 1
	}
	if b >= 0xe0 {
		return -1, 0, 0
	}
	switch b {
	case mpUint8:
		if off+2 > n {
			return -1, 0, 0
		}
		return 1, int64(a[off+1]), off + 2
	case mpUint16:
		if off+3 > n {
			return -1, 0, 0
		}
		return 1, int64(read16(a, off+1)), off + 3
	case mpUint32:
		if off+5 > n {
			return -1, 0, 0
		}
		return 1, int64(read32(a, off+1)), off + 5
	case mpUint64:
		if off+9 > n {
			return -1, 0, 0
		}
		u := read64(a, off+1)
		if u > math.MaxInt64 {
			return -1, 0, 0
		}
		return 1, int64(u), off + 9
	case mpInt8:
		if off+2 > n {
			return -1, 0, 0
		}
		v := int8(a[off+1])
		if v < 0 {
			return -1, 0, 0
		}
		return 1, int64(v), off + 2
	case mpInt16:
		if off+3 > n {
			return -1, 0, 0
		}
		v := int16(read16(a, off+1))
		if v < 0 {
			return -1, 0, 0
		}
		return 1, int64(v), off + 3
	case mpInt32:
		if off+5 > n {
			return -1, 0, 0
		}
		v := int32(read32(a, off+1))
		if v < 0 {
			return -1, 0, 0
		}
		return 1, int64(v), off + 5
	case mpInt64:
		if off+9 > n {
			return -1, 0, 0
		}
		v := int64(read64(a, off+1))
		if v < 0 {
			return -1, 0, 0
		}
		return 1, v, off + 9
	}
	nxt := skipOne(a, n, off)
	if nxt == 0 {
		return -1, 0, 0
	}
	return 0, 0, nxt
}

type propEdit struct {
	id         int64
	encodedVal []byte
	isDelete   bool
	used       bool
}

func propApplyEdits(a []byte, edits []propEdit, index map[int64]int) ([]byte, bool) {
	n := len(a)
	count, cur, ok := propMapHeader(a, n)
	if !ok {
		return nil, false
	}

	seen := make(map[int64]struct{}, count)
	var tmp []byte
	var kept uint32

	for j := 0; j < count; j++ {
		kr, id, valOff := decodePropID(a, n, cur)
		if kr < 0 {
			return nil, false
		}
		pairEnd := skipOne(a, n, valOff)
		if pairEnd == 0 {
			return nil, false
		}

		if kr == 1 {
			if _, dup := seen[id]; dup {
				return nil, false
			}
			seen[id] = struct{}{}
			if idx, found := index[id]; found {
				ed := &edits[idx]
				ed.used = true
				if !ed.isDelete {
					encUnsigned(&tmp, uint64(id))
					tmp = append(tmp, ed.encodedVal...)
					kept++
				}
			} else {
				tmp = append(tmp, a[cur:pairEnd]...)
				kept++
			}
		} else {
			tmp = append(tmp, a[cur:pairEnd]...)
			kept++
		}
		cur = pairEnd
	}
	if cur != n {
		return nil, false
	}

	for i := range edits {
		ed := &edits[i]
		if ed.used || ed.isDelete {
			continue
		}
		encUnsigned(&tmp, uint64(ed.id))
		tmp = append(tmp, ed.encodedVal...)
		kept++
	}

	if len(tmp)+5 > MaxOutput {
		return nil, false
	}
	out := make([]byte, 0, len(tmp)+5)
	encMapHeader(&out, kept)
	out = append(out, tmp...)
	return out, true
}

func propObject(entries []PropEntry) ([]byte, bool) {
	if len(entries) > MaxOutput {
		return nil, false
	}
	seen := make(map[int64]struct{}, len(entries))
	var tmp []byte
	for _, e := range entries {
		if e.Key < 0 {
			return nil, false
		}
		if _, dup := seen[e.Key]; dup {
			return nil, false
		}
		seen[e.Key] = struct{}{}
		encUnsigned(&tmp, uint64(e.Key))
		encodeValue(&tmp, e.Value)
		if len(tmp)+5 > MaxOutput {
			return nil, false
		}
	}
	out := make([]byte, 0, len(tmp)+5)
	encMapHeader(&out, uint32(len(entries)))
	out = append(out, tmp...)
	return out, true
}

func propGet(a []byte, key int64) Value {
	if key < 0 {
		return Nil()
	}
	n := len(a)
	count, cur, ok := propMapHeader(a, n)
	if !ok {
		return Nil()
	}

	found := false
	foundStart, foundEnd := 0, 0
	for j := 0; j < count; j++ {
		kr, id, valOff := decodePropID(a, n, cur)
		if kr < 0 {
			return Nil()
		}
		pairEnd := skipOne(a, n, valOff)
		if pairEnd == 0 {
			return Nil()
		}
		if kr == 1 && id == key {
			if found {
				return Nil()
			}
			found = true
			foundStart = valOff
			foundEnd = pairEnd
		}
		cur = pairEnd
	}
	if cur != n || !found {
		return Nil()
	}
	return decodeElement(a, n, foundStart, foundEnd)
}

func propHas(a []byte, key int64) bool {
	if key < 0 {
		return false
	}
	n := len(a)
	count, cur, ok := propMapHeader(a, n)
	if !ok {
		return false
	}

	found := false
	for j := 0; j < count; j++ {
		kr, id, valOff := decodePropID(a, n, cur)
		if kr < 0 {
			return false
		}
		pairEnd := skipOne(a, n, valOff)
		if pairEnd == 0 {
			return false
		}
		if kr == 1 && id == key {
			if found {
				return false
			}
			found = true
		}
		cur = pairEnd
	}
	return cur == n && found
}

func propSetMany(a []byte, editsIn []PropEntry) ([]byte, bool) {
	if len(editsIn) == 0 {
		return nil, false
	}
	edits := make([]propEdit, 0, len(editsIn))
	index := make(map[int64]int, len(editsIn))

	for _, e := range editsIn {
		if e.Key < 0 {
			return nil, false
		}
		if _, dup := index[e.Key]; dup {
			return nil, false
		}
		var valBuf []byte
		encodeValue(&valBuf, e.Value)
		index[e.Key] = len(edits)
		edits = append(edits, propEdit{id: e.Key, encodedVal: valBuf})
	}
	return propApplyEdits(a, edits, index)
}

func propRemove(a []byte, keys []int64) ([]byte, bool) {
	if len(keys) == 0 {
		return nil, false
	}
	edits := make([]propEdit, 0, len(keys))
	index := make(map[int64]int, len(keys))

	for _, k := range keys {
		if k < 0 {
			return nil, false
		}
		if _, dup := index[k]; !dup {
			index[k] = len(edits)
			edits = append(edits, propEdit{id: k, isDelete: true})
		}
	}
	return propApplyEdits(a, edits, index)
}

func propPatch(a []byte, p []byte) ([]byte, bool) {
	pn := len(p)
	pCount, pCur, ok := propMapHeader(p, pn)
	if !ok {
		return nil, false
	}

	edits := make([]propEdit, 0, pCount)
	index := make(map[int64]int, pCount)

	for j := 0; j < pCount; j++ {
		kr, id, valOff := decodePropID(p, pn, pCur)
		if kr != 1 {
			return nil, false
		}
		pairEnd := skipOne(p, pn, valOff)
		if pairEnd == 0 {
			return nil, false
		}
		if _, dup := index[id]; dup {
			return nil, false
		}

		ed := propEdit{id: id}
		if pairEnd-valOff == 1 && p[valOff] == mpNil {
			ed.isDelete = true
		} else {
			ed.encodedVal = p[valOff:pairEnd]
		}
		index[id] = len(edits)
		edits = append(edits, ed)
		pCur = pairEnd
	}
	if pCur != pn {
		return nil, false
	}
	return propApplyEdits(a, edits, index)
}
