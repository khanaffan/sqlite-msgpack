/*
** msgpack_blob_mutate.cpp — copy-on-write mutation
**
** Part of the standalone C++ MsgPack Blob library (see msgpack_blob.hpp).
** Contains: path-targeted edits (set/insert/replace/remove/array_insert),
** RFC 7386 merge patch, and the public Blob mutation methods. Every
** operation produces a brand-new blob; the source is never modified.
*/

#include "msgpack_blob_detail.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace msgpack {
namespace detail {

/* ── Mutation internals ───────────────────────────────────────────── */

static int edit_step(Buf& out, const uint8_t* a, uint32_t n, uint32_t iCur,
                     const char* zPath, int pi,
                     const uint8_t* newBin, uint32_t nNew,
                     int mode, int* pSkip);

static int edit_map(
    Buf& out, const uint8_t* a, uint32_t n, uint32_t iCur,
    const char* zKey, int nKey,
    const char* zPath, int pi,
    const uint8_t* newBin, uint32_t nNew, int mode
) {
    if (iCur >= n) return RC_ERROR;
    uint8_t b = a[iCur];
    uint32_t count, dataOff;

    if (b >= 0x80 && b <= 0x8f) { count = b & 0x0f; dataOff = iCur + 1; }
    else if (b == MP_MAP16) {
        if (iCur + 3 > n) return RC_ERROR;
        count = read16(a + iCur + 1); dataOff = iCur + 3;
    } else if (b == MP_MAP32) {
        if (iCur + 5 > n) return RC_ERROR;
        count = read32(a + iCur + 1); dataOff = iCur + 5;
    } else {
        if (mode == EDIT_REPLACE || mode == EDIT_REMOVE) {
            uint32_t iEnd = skip_one(a, n, iCur);
            if (iEnd) out.append(a + iCur, iEnd - iCur);
            return RC_OK;
        }
        return RC_ERROR;
    }

    uint32_t newCount = count;
    Buf tmp;
    uint32_t cur2 = dataOff;
    bool foundKey = false;
    int rc = RC_OK;

    for (uint32_t j = 0; j < count; j++) {
        if (cur2 >= n) return RC_ERROR;
        uint8_t kb = a[cur2];
        const char* kStr = nullptr; uint32_t kLen = 0;
        if (kb >= 0xa0 && kb <= 0xbf) {
            kLen = kb & 0x1f; kStr = reinterpret_cast<const char*>(a + cur2 + 1);
        } else if (kb == MP_STR8 && cur2 + 2 <= n) {
            kLen = a[cur2 + 1]; kStr = reinterpret_cast<const char*>(a + cur2 + 2);
        } else if (kb == MP_STR16 && cur2 + 3 <= n) {
            kLen = read16(a + cur2 + 1); kStr = reinterpret_cast<const char*>(a + cur2 + 3);
        } else if (kb == MP_STR32 && cur2 + 5 <= n) {
            kLen = read32(a + cur2 + 1); kStr = reinterpret_cast<const char*>(a + cur2 + 5);
        }

        uint32_t valOff = skip_one(a, n, cur2);
        if (!valOff) return RC_ERROR;
        uint32_t pairEnd = skip_one(a, n, valOff);
        if (!pairEnd) return RC_ERROR;

        bool isMatch = (kStr && static_cast<int>(kLen) == nKey &&
                        std::memcmp(kStr, zKey, static_cast<size_t>(nKey)) == 0);

        if (isMatch) {
            foundKey = true;
            if (mode == EDIT_INSERT) {
                tmp.append(a + cur2, pairEnd - cur2);
            } else {
                Buf vbuf; int skip = 0;
                rc = edit_step(vbuf, a, n, valOff, zPath, pi, newBin, nNew, mode, &skip);
                if (rc != RC_OK) return rc;
                if (skip) {
                    newCount--;
                } else {
                    tmp.append(a + cur2, valOff - cur2);
                    tmp.append(vbuf.ptr(), vbuf.size());
                }
            }
        } else {
            tmp.append(a + cur2, pairEnd - cur2);
        }
        cur2 = pairEnd;
    }

    if (!foundKey) {
        if (mode == EDIT_SET || mode == EDIT_INSERT) {
            int pi2 = pi; const char* zk2; int nk2; int64_t idx2;
            if (path_step(zPath, &pi2, &zk2, &nk2, &idx2) != 0) {
                uint32_t iEnd = skip_one(a, n, iCur);
                if (iEnd) out.append(a + iCur, iEnd - iCur);
                return RC_OK;
            }
            encode_string(tmp, zKey, static_cast<uint32_t>(nKey));
            tmp.append(newBin, nNew);
            newCount++;
        } else {
            uint32_t iEnd = skip_one(a, n, iCur);
            if (iEnd) out.append(a + iCur, iEnd - iCur);
            return RC_OK;
        }
    }

    encode_map_header(out, newCount);
    out.append(tmp.ptr(), tmp.size());
    return RC_OK;
}

static int edit_array(
    Buf& out, const uint8_t* a, uint32_t n, uint32_t iCur,
    int64_t stepIdx,
    const char* zPath, int pi,
    const uint8_t* newBin, uint32_t nNew, int mode
) {
    if (iCur >= n) return RC_ERROR;
    uint8_t b = a[iCur];
    uint32_t count, dataOff;

    if (b >= 0x90 && b <= 0x9f) { count = b & 0x0f; dataOff = iCur + 1; }
    else if (b == MP_ARRAY16) {
        if (iCur + 3 > n) return RC_ERROR;
        count = read16(a + iCur + 1); dataOff = iCur + 3;
    } else if (b == MP_ARRAY32) {
        if (iCur + 5 > n) return RC_ERROR;
        count = read32(a + iCur + 1); dataOff = iCur + 5;
    } else {
        if (mode == EDIT_REPLACE || mode == EDIT_REMOVE) {
            uint32_t iEnd = skip_one(a, n, iCur);
            if (iEnd) out.append(a + iCur, iEnd - iCur);
            return RC_OK;
        }
        return RC_ERROR;
    }

    uint32_t newCount = count;
    Buf tmp;
    uint32_t cur2 = dataOff;
    bool foundIt = false;
    int rc = RC_OK;

    for (uint32_t j = 0; j < count; j++) {
        uint32_t eEnd = skip_one(a, n, cur2);
        if (!eEnd) return RC_ERROR;

        if (static_cast<int64_t>(j) == stepIdx) {
            foundIt = true;
            if (mode == EDIT_ARRAY_INS) {
                tmp.append(newBin, nNew);
                tmp.append(a + cur2, eEnd - cur2);
                newCount++;
            } else if (mode == EDIT_INSERT) {
                tmp.append(a + cur2, eEnd - cur2);
            } else {
                Buf ebuf; int skip = 0;
                rc = edit_step(ebuf, a, n, cur2, zPath, pi, newBin, nNew, mode, &skip);
                if (rc != RC_OK) return rc;
                if (skip) {
                    newCount--;
                } else {
                    tmp.append(ebuf.ptr(), ebuf.size());
                }
            }
        } else {
            tmp.append(a + cur2, eEnd - cur2);
        }
        cur2 = eEnd;
    }

    if (!foundIt) {
        if (mode == EDIT_ARRAY_INS) {
            tmp.append(newBin, nNew);
            newCount++;
        } else if ((mode == EDIT_SET || mode == EDIT_INSERT) &&
                   static_cast<uint64_t>(stepIdx) == count) {
            tmp.append(newBin, nNew);
            newCount++;
        } else if (mode == EDIT_REPLACE || mode == EDIT_REMOVE) {
            uint32_t iEnd = skip_one(a, n, iCur);
            if (iEnd) out.append(a + iCur, iEnd - iCur);
            return RC_OK;
        } else {
            return RC_NOTFOUND;
        }
    }

    encode_array_header(out, newCount);
    out.append(tmp.ptr(), tmp.size());
    return RC_OK;
}

static int edit_step(
    Buf& out, const uint8_t* a, uint32_t n, uint32_t iCur,
    const char* zPath, int pi,
    const uint8_t* newBin, uint32_t nNew,
    int mode, int* pSkip
) {
    const char* zKey = nullptr; int nKey = 0; int64_t stepIdx = 0;
    int step = path_step(zPath, &pi, &zKey, &nKey, &stepIdx);
    if (pSkip) *pSkip = 0;

    if (step == 0) {
        if (mode == EDIT_REMOVE) {
            if (pSkip) *pSkip = 1;
            return RC_OK;
        }
        if (mode == EDIT_ARRAY_INS) return RC_ERROR;
        if (mode == EDIT_INSERT) {
            uint32_t iEnd = skip_one(a, n, iCur);
            if (iEnd) out.append(a + iCur, iEnd - iCur);
            return RC_OK;
        }
        out.append(newBin, nNew);
        return RC_OK;
    }
    if (step < 0) return RC_ERROR;

    if (step == 'k') {
        return edit_map(out, a, n, iCur, zKey, nKey, zPath, pi, newBin, nNew, mode);
    } else {
        return edit_array(out, a, n, iCur, stepIdx, zPath, pi, newBin, nNew, mode);
    }
}

static int apply_edit(
    Buf& out,
    const uint8_t* a, uint32_t n,
    const char* zPath,
    const uint8_t* newBin, uint32_t nNew,
    int mode
) {
    if (!zPath || zPath[0] != '$') return RC_ERROR;
    return edit_step(out, a, n, 0, zPath, 1, newBin, nNew, mode, nullptr);
}

/* ── merge_patch (RFC 7386) ───────────────────────────────────────── */

static int merge_patch(
    Buf& out,
    const uint8_t* a, uint32_t n, uint32_t ia,
    const uint8_t* p, uint32_t np, uint32_t ip,
    int depth
) {
    if (ip >= np) return RC_ERROR;
    if (depth > kMaxDepth) return RC_ERROR;
    uint8_t pb = p[ip];

    if (pb == MP_NIL) { out.append1(MP_NIL); return RC_OK; }

    bool pIsMap = (pb >= 0x80 && pb <= 0x8f) || pb == MP_MAP16 || pb == MP_MAP32;
    if (!pIsMap) {
        uint32_t pEnd = skip_one(p, np, ip);
        if (pEnd) out.append(p + ip, pEnd - ip);
        return RC_OK;
    }

    uint8_t ab = (ia < n) ? a[ia] : 0;
    bool aIsMap = (ab >= 0x80 && ab <= 0x8f) || ab == MP_MAP16 || ab == MP_MAP32;

    uint32_t pCount, pDataOff;
    if (pb >= 0x80 && pb <= 0x8f) { pCount = pb & 0x0f; pDataOff = ip + 1; }
    else if (pb == MP_MAP16) {
        if (ip + 3 > np) return RC_ERROR;
        pCount = read16(p + ip + 1); pDataOff = ip + 3;
    } else {
        if (ip + 5 > np) return RC_ERROR;
        pCount = read32(p + ip + 1); pDataOff = ip + 5;
    }

    uint32_t aCount = 0, aDataOff = 0;
    if (aIsMap) {
        if (ab >= 0x80 && ab <= 0x8f) { aCount = ab & 0x0f; aDataOff = ia + 1; }
        else if (ab == MP_MAP16) {
            if (ia + 3 > n) { aIsMap = false; }
            else { aCount = read16(a + ia + 1); aDataOff = ia + 3; }
        } else {
            if (ia + 5 > n) { aIsMap = false; }
            else { aCount = read32(a + ia + 1); aDataOff = ia + 5; }
        }
    }

    /* Pre-scan patch keys */
    struct PatchEntry {
        const char* zKey; uint32_t nKey;
        uint32_t keyOff, valOff, pairEnd;
        bool matched;
    };
    /* Sanity: each map pair needs at least 2 bytes; reject implausible counts */
    if (pCount > (np - pDataOff) / 2 + 1) return RC_ERROR;
    std::vector<PatchEntry> pIdx(pCount);
    {
        uint32_t pc2 = pDataOff;
        for (uint32_t k = 0; k < pCount; k++) {
            if (pc2 >= np) return RC_ERROR;
            uint8_t pkb = p[pc2];
            pIdx[k] = {nullptr, 0, pc2, 0, 0, false};
            if (pkb >= 0xa0 && pkb <= 0xbf) {
                pIdx[k].nKey = pkb & 0x1f;
                pIdx[k].zKey = reinterpret_cast<const char*>(p + pc2 + 1);
            } else if (pkb == MP_STR8 && pc2 + 2 <= np) {
                pIdx[k].nKey = p[pc2 + 1];
                pIdx[k].zKey = reinterpret_cast<const char*>(p + pc2 + 2);
            } else if (pkb == MP_STR16 && pc2 + 3 <= np) {
                pIdx[k].nKey = read16(p + pc2 + 1);
                pIdx[k].zKey = reinterpret_cast<const char*>(p + pc2 + 3);
            } else if (pkb == MP_STR32 && pc2 + 5 <= np) {
                pIdx[k].nKey = read32(p + pc2 + 1);
                pIdx[k].zKey = reinterpret_cast<const char*>(p + pc2 + 5);
            }
            pIdx[k].valOff = skip_one(p, np, pc2);
            if (!pIdx[k].valOff) return RC_ERROR;
            pIdx[k].pairEnd = skip_one(p, np, pIdx[k].valOff);
            if (!pIdx[k].pairEnd) return RC_ERROR;
            pc2 = pIdx[k].pairEnd;
        }
    }

    Buf tmp;
    uint32_t newCount = 0;

    /* Phase 1: iterate target pairs */
    if (aIsMap) {
        uint32_t ac = aDataOff;
        for (uint32_t j = 0; j < aCount; j++) {
            if (ac >= n) return RC_ERROR;
            uint8_t kb = a[ac];
            const char* kStr = nullptr; uint32_t kLen = 0;
            if (kb >= 0xa0 && kb <= 0xbf) {
                kLen = kb & 0x1f; kStr = reinterpret_cast<const char*>(a + ac + 1);
            } else if (kb == MP_STR8 && ac + 2 <= n) {
                kLen = a[ac + 1]; kStr = reinterpret_cast<const char*>(a + ac + 2);
            } else if (kb == MP_STR16 && ac + 3 <= n) {
                kLen = read16(a + ac + 1); kStr = reinterpret_cast<const char*>(a + ac + 3);
            } else if (kb == MP_STR32 && ac + 5 <= n) {
                kLen = read32(a + ac + 1); kStr = reinterpret_cast<const char*>(a + ac + 5);
            }

            uint32_t aValOff = skip_one(a, n, ac);
            if (!aValOff) return RC_ERROR;
            uint32_t aPairEnd = skip_one(a, n, aValOff);
            if (!aPairEnd) return RC_ERROR;

            bool foundInPatch = false, patchIsNil = false;
            uint32_t pMatchVal = 0;
            for (uint32_t k = 0; k < pCount; k++) {
                if (pIdx[k].zKey && kStr && pIdx[k].nKey == kLen &&
                    std::memcmp(pIdx[k].zKey, kStr, kLen) == 0) {
                    foundInPatch = true;
                    pMatchVal = pIdx[k].valOff;
                    patchIsNil = (pIdx[k].valOff < np && p[pIdx[k].valOff] == MP_NIL);
                    pIdx[k].matched = true;
                    break;
                }
            }

            if (foundInPatch && patchIsNil) {
                /* Drop this pair */
            } else if (foundInPatch) {
                Buf mb;
                int mrc = merge_patch(mb, a, n, aValOff, p, np, pMatchVal, depth + 1);
                if (mrc == RC_OK) {
                    tmp.append(a + ac, aValOff - ac);
                    tmp.append(mb.ptr(), mb.size());
                    newCount++;
                }
            } else {
                tmp.append(a + ac, aPairEnd - ac);
                newCount++;
            }
            ac = aPairEnd;
        }
    }

    /* Phase 2: add unmatched patch pairs */
    for (uint32_t k = 0; k < pCount; k++) {
        if (!pIdx[k].matched && pIdx[k].valOff < np && p[pIdx[k].valOff] != MP_NIL) {
            tmp.append(p + pIdx[k].keyOff, pIdx[k].pairEnd - pIdx[k].keyOff);
            newCount++;
        }
    }

    encode_map_header(out, newCount);
    out.append(tmp.ptr(), tmp.size());
    return RC_OK;
}

}  /* namespace detail */

using namespace detail;

/* ══════════════════════════════════════════════════════════════════════
** Public API: Blob mutation (copy-on-write)
** ══════════════════════════════════════════════════════════════════════ */

static Blob apply_mutation(const Blob& blob, const char* path, const Value& val, int mode) {
    Builder enc;
    enc.value(val);
    Buf out;
    int rc = apply_edit(out, blob.data(), static_cast<uint32_t>(blob.size()),
                        path, enc.buf_data(), static_cast<uint32_t>(enc.buf_size()), mode);
    if (rc != RC_OK) return blob;
    return Blob(std::move(out.data));
}

Blob Blob::set(const char* path, const Value& val) const {
    return apply_mutation(*this, path, val, EDIT_SET);
}

Blob Blob::set(const char* path, const Blob& sub) const {
    Buf out;
    int rc = apply_edit(out, data_.data(), static_cast<uint32_t>(data_.size()),
                        path, sub.data(), static_cast<uint32_t>(sub.size()), EDIT_SET);
    if (rc != RC_OK) return *this;
    return Blob(std::move(out.data));
}

Blob Blob::insert(const char* path, const Value& val) const {
    return apply_mutation(*this, path, val, EDIT_INSERT);
}

Blob Blob::replace(const char* path, const Value& val) const {
    return apply_mutation(*this, path, val, EDIT_REPLACE);
}

Blob Blob::remove(const char* path) const {
    Buf out;
    int rc = apply_edit(out, data_.data(), static_cast<uint32_t>(data_.size()),
                        path, nullptr, 0, EDIT_REMOVE);
    if (rc != RC_OK) return *this;
    return Blob(std::move(out.data));
}

Blob Blob::array_insert(const char* path, const Value& val) const {
    return apply_mutation(*this, path, val, EDIT_ARRAY_INS);
}

Blob Blob::patch(const Blob& mp) const {
    Buf out;
    int rc = merge_patch(out,
                         data_.data(), static_cast<uint32_t>(data_.size()), 0,
                         mp.data(), static_cast<uint32_t>(mp.size()), 0, 0);
    if (rc != RC_OK) return *this;
    return Blob(std::move(out.data));
}

/* ── Integer-keyed property bags ──────────────────────────────────────── */

namespace {

static bool prop_map_header(const uint8_t* a, uint32_t n, uint32_t* pCount, uint32_t* pOff) {
    if (n == 0) return false;
    uint8_t b = a[0];
    if ((b & 0xf0) == MP_FIXMAP_MASK) {
        *pCount = b & 0x0f;
        *pOff = 1;
        return true;
    }
    if (b == MP_MAP16 && n >= 3) {
        *pCount = read16(a + 1);
        *pOff = 3;
        return true;
    }
    if (b == MP_MAP32 && n >= 5) {
        *pCount = read32(a + 1);
        *pOff = 5;
        return true;
    }
    return false;
}

/*
** Decode a map key at offset `off` as a property ID.
** Returns:
**   1  : valid nonnegative integer key in [0, INT64_MAX] (*pId, *pNext set)
**   0  : non-integer key (e.g. string); *pNext set to end of key
**  -1  : negative integer, uint64 > INT64_MAX, or malformed key
*/
static int decode_prop_id(const uint8_t* a, uint32_t n, uint32_t off,
                          int64_t* pId, uint32_t* pNext) {
    if (off >= n) return -1;
    uint8_t b = a[off];
    if (b <= 0x7f) {
        *pId = static_cast<int64_t>(b);
        *pNext = off + 1;
        return 1;
    }
    if (b >= 0xe0) return -1; /* negative fixint */
    if (b == MP_UINT8) {
        if (off + 2 > n) return -1;
        *pId = static_cast<int64_t>(a[off + 1]);
        *pNext = off + 2;
        return 1;
    }
    if (b == MP_UINT16) {
        if (off + 3 > n) return -1;
        *pId = static_cast<int64_t>(read16(a + off + 1));
        *pNext = off + 3;
        return 1;
    }
    if (b == MP_UINT32) {
        if (off + 5 > n) return -1;
        *pId = static_cast<int64_t>(read32(a + off + 1));
        *pNext = off + 5;
        return 1;
    }
    if (b == MP_UINT64) {
        if (off + 9 > n) return -1;
        uint64_t u = read64(a + off + 1);
        if (u > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) return -1;
        *pId = static_cast<int64_t>(u);
        *pNext = off + 9;
        return 1;
    }
    if (b == MP_INT8) {
        if (off + 2 > n) return -1;
        int8_t v = static_cast<int8_t>(a[off + 1]);
        if (v < 0) return -1;
        *pId = static_cast<int64_t>(v);
        *pNext = off + 2;
        return 1;
    }
    if (b == MP_INT16) {
        if (off + 3 > n) return -1;
        int16_t v = static_cast<int16_t>(read16(a + off + 1));
        if (v < 0) return -1;
        *pId = static_cast<int64_t>(v);
        *pNext = off + 3;
        return 1;
    }
    if (b == MP_INT32) {
        if (off + 5 > n) return -1;
        int32_t v = static_cast<int32_t>(read32(a + off + 1));
        if (v < 0) return -1;
        *pId = static_cast<int64_t>(v);
        *pNext = off + 5;
        return 1;
    }
    if (b == MP_INT64) {
        if (off + 9 > n) return -1;
        int64_t v = static_cast<int64_t>(read64(a + off + 1));
        if (v < 0) return -1;
        *pId = v;
        *pNext = off + 9;
        return 1;
    }
    uint32_t next = skip_one(a, n, off);
    if (!next) return -1;
    *pNext = next;
    return 0;
}

static void encode_prop_id(Buf& buf, int64_t id) {
    uint64_t u = static_cast<uint64_t>(id);
    if (u <= 0x7f) {
        buf.append1(static_cast<uint8_t>(u));
    } else if (u <= 0xff) {
        buf.append1(MP_UINT8);
        buf.append1(static_cast<uint8_t>(u));
    } else if (u <= 0xffff) {
        buf.append1(MP_UINT16);
        write16(buf.reserve(2), static_cast<uint16_t>(u));
    } else if (u <= 0xffffffffULL) {
        buf.append1(MP_UINT32);
        write32(buf.reserve(4), static_cast<uint32_t>(u));
    } else {
        buf.append1(MP_UINT64);
        write64(buf.reserve(8), u);
    }
}

struct PropEdit {
    int64_t id;
    std::vector<uint8_t> encoded_val;
    bool is_delete = false;
    bool used = false;
};

static bool prop_apply_edits(const uint8_t* a, uint32_t n,
                             std::vector<PropEdit>& edits,
                             const std::unordered_map<int64_t, size_t>& index,
                             Buf& out) {
    uint32_t count = 0, cur = 0;
    if (!prop_map_header(a, n, &count, &cur) || count > (n - cur) / 2) return false;

    std::unordered_set<int64_t> seen;
    seen.reserve(count);
    Buf tmp;
    uint32_t kept = 0;

    for (uint32_t j = 0; j < count; j++) {
        int64_t id = 0;
        uint32_t valOff = 0;
        int kr = decode_prop_id(a, n, cur, &id, &valOff);
        if (kr < 0) return false;
        uint32_t pairEnd = skip_one(a, n, valOff);
        if (!pairEnd) return false;

        if (kr == 1) {
            if (!seen.insert(id).second) return false; /* duplicate key */
            auto it = index.find(id);
            if (it != index.end()) {
                PropEdit& ed = edits[it->second];
                ed.used = true;
                if (!ed.is_delete) {
                    encode_prop_id(tmp, id);
                    tmp.append(ed.encoded_val.data(), ed.encoded_val.size());
                    kept++;
                }
            } else {
                tmp.append(a + cur, pairEnd - cur);
                kept++;
            }
        } else {
            tmp.append(a + cur, pairEnd - cur);
            kept++;
        }
        cur = pairEnd;
    }
    if (cur != n) return false; /* trailing bytes */

    for (const auto& ed : edits) {
        if (ed.used || ed.is_delete) continue;
        encode_prop_id(tmp, ed.id);
        tmp.append(ed.encoded_val.data(), ed.encoded_val.size());
        kept++;
    }

    if (tmp.size() + 5 > kMaxOutput) return false;
    encode_map_header(out, kept);
    out.append(tmp.ptr(), tmp.size());
    return true;
}

} /* anonymous namespace */

Blob Blob::prop_object(const std::vector<std::pair<int64_t, Value>>& entries) {
    if (entries.size() > kMaxOutput) return Blob();
    std::unordered_set<int64_t> seen;
    seen.reserve(entries.size());
    Buf tmp;
    for (const auto& kv : entries) {
        if (kv.first < 0) return Blob();
        if (!seen.insert(kv.first).second) return Blob();
        encode_prop_id(tmp, kv.first);
        Builder b;
        b.value(kv.second);
        tmp.append(b.buf_data(), b.buf_size());
        if (tmp.size() + 5 > kMaxOutput) return Blob();
    }
    Buf out;
    encode_map_header(out, static_cast<uint32_t>(entries.size()));
    out.append(tmp.ptr(), tmp.size());
    return Blob(std::move(out.data));
}

Value Blob::prop_get(int64_t key) const {
    if (key < 0) return Value::nil();
    const uint8_t* a = data_.data();
    uint32_t n = static_cast<uint32_t>(data_.size());
    uint32_t count = 0, cur = 0;
    if (!prop_map_header(a, n, &count, &cur) || count > (n - cur) / 2) return Value::nil();

    bool found = false;
    uint32_t foundStart = 0, foundEnd = 0;
    for (uint32_t j = 0; j < count; j++) {
        int64_t id = 0;
        uint32_t valOff = 0;
        int kr = decode_prop_id(a, n, cur, &id, &valOff);
        if (kr < 0) return Value::nil();
        uint32_t pairEnd = skip_one(a, n, valOff);
        if (!pairEnd) return Value::nil();
        if (kr == 1 && id == key) {
            if (found) return Value::nil(); /* duplicate matching key */
            found = true;
            foundStart = valOff;
            foundEnd = pairEnd;
        }
        cur = pairEnd;
    }
    if (cur != n || !found) return Value::nil();
    return decode_element(a, n, foundStart, foundEnd);
}

bool Blob::prop_has(int64_t key) const {
    if (key < 0) return false;
    const uint8_t* a = data_.data();
    uint32_t n = static_cast<uint32_t>(data_.size());
    uint32_t count = 0, cur = 0;
    if (!prop_map_header(a, n, &count, &cur) || count > (n - cur) / 2) return false;

    bool found = false;
    for (uint32_t j = 0; j < count; j++) {
        int64_t id = 0;
        uint32_t valOff = 0;
        int kr = decode_prop_id(a, n, cur, &id, &valOff);
        if (kr < 0) return false;
        uint32_t pairEnd = skip_one(a, n, valOff);
        if (!pairEnd) return false;
        if (kr == 1 && id == key) {
            if (found) return false; /* duplicate matching key */
            found = true;
        }
        cur = pairEnd;
    }
    return cur == n && found;
}

Blob Blob::prop_set(int64_t key, const Value& val) const {
    return prop_set(std::vector<std::pair<int64_t, Value>>{{key, val}});
}

Blob Blob::prop_set(const std::vector<std::pair<int64_t, Value>>& edits_in) const {
    if (edits_in.empty()) return *this;
    std::vector<PropEdit> edits;
    edits.reserve(edits_in.size());
    std::unordered_map<int64_t, size_t> index;
    index.reserve(edits_in.size());

    for (const auto& kv : edits_in) {
        if (kv.first < 0) return *this;
        if (index.find(kv.first) != index.end()) return *this;
        Builder b;
        b.value(kv.second);
        PropEdit ed;
        ed.id = kv.first;
        ed.encoded_val.assign(b.buf_data(), b.buf_data() + b.buf_size());
        ed.is_delete = false;
        index[kv.first] = edits.size();
        edits.push_back(std::move(ed));
    }

    Buf out;
    if (!prop_apply_edits(data_.data(), static_cast<uint32_t>(data_.size()), edits, index, out)) {
        return *this;
    }
    return Blob(std::move(out.data));
}

Blob Blob::prop_remove(int64_t key) const {
    return prop_remove(std::vector<int64_t>{key});
}

Blob Blob::prop_remove(const std::vector<int64_t>& keys) const {
    if (keys.empty()) return *this;
    std::vector<PropEdit> edits;
    edits.reserve(keys.size());
    std::unordered_map<int64_t, size_t> index;
    index.reserve(keys.size());

    for (int64_t k : keys) {
        if (k < 0) return *this;
        if (index.find(k) == index.end()) {
            PropEdit ed;
            ed.id = k;
            ed.is_delete = true;
            index[k] = edits.size();
            edits.push_back(std::move(ed));
        }
    }

    Buf out;
    if (!prop_apply_edits(data_.data(), static_cast<uint32_t>(data_.size()), edits, index, out)) {
        return *this;
    }
    return Blob(std::move(out.data));
}

Blob Blob::prop_patch(const Blob& patch) const {
    const uint8_t* p = patch.data();
    uint32_t pn = static_cast<uint32_t>(patch.size());
    uint32_t pCount = 0, pCur = 0;
    if (!prop_map_header(p, pn, &pCount, &pCur) || pCount > (pn - pCur) / 2) return *this;

    std::vector<PropEdit> edits;
    edits.reserve(pCount);
    std::unordered_map<int64_t, size_t> index;
    index.reserve(pCount);

    for (uint32_t j = 0; j < pCount; j++) {
        int64_t id = 0;
        uint32_t valOff = 0;
        int kr = decode_prop_id(p, pn, pCur, &id, &valOff);
        if (kr != 1) return *this; /* patch keys must be nonnegative integers */
        uint32_t pairEnd = skip_one(p, pn, valOff);
        if (!pairEnd) return *this;
        if (index.find(id) != index.end()) return *this; /* duplicate key in patch */

        PropEdit ed;
        ed.id = id;
        if (pairEnd - valOff == 1 && p[valOff] == MP_NIL) {
            ed.is_delete = true;
        } else {
            ed.is_delete = false;
            ed.encoded_val.assign(p + valOff, p + pairEnd);
        }
        index[id] = edits.size();
        edits.push_back(std::move(ed));
        pCur = pairEnd;
    }
    if (pCur != pn) return *this; /* trailing bytes in patch */

    Buf out;
    if (!prop_apply_edits(data_.data(), static_cast<uint32_t>(data_.size()), edits, index, out)) {
        return *this;
    }
    return Blob(std::move(out.data));
}

}  /* namespace msgpack */
