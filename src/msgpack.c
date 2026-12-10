/*
** SQLite MessagePack Extension — v1.8.0
**
** A full-featured SQLite extension for creating, querying, and manipulating
** MessagePack binary data (stored as BLOBs), mirroring the JSON1 extension API.
**
** Functions provided:
**
**   Encoding & validation
**     msgpack_version()                  -- extension version string
**     msgpack_valid(mp [,path])          -- 1 if well-formed, 0 otherwise
**     msgpack_error_position(mp)         -- byte offset of first error, or 0
**     msgpack_quote(value)               -- encode a SQL value as msgpack BLOB
**     msgpack(mp)                        -- validate and return unchanged
**
**   Construction
**     msgpack_array(v1, v2, ...)         -- build array
**     msgpack_object(k1, v1, ...)        -- build map
**
**   Extraction
**     msgpack_extract(mp, path, ...)     -- extract element(s)
**     msgpack_type(mp [,path])           -- type string
**     msgpack_array_length(mp [,path])   -- element count
**
**   Mutation (copy-on-write)
**     msgpack_set(mp, path, val, ...)    -- insert or replace
**     msgpack_insert(mp, path, val, ...) -- insert only
**     msgpack_replace(mp, path, val, ..) -- replace only
**     msgpack_remove(mp, path, ...)      -- remove element(s)
**     msgpack_array_insert(mp, path, v)  -- insert before index
**     msgpack_patch(mp, patch)           -- RFC 7386 merge-patch
**     msgpack_strip_nulls(mp)            -- recursively drop nil-valued map keys
**
**   JSON conversion
**     msgpack_from_json(json_text)       -- JSON → msgpack
**     msgpack_to_json(mp)                -- msgpack → JSON text
**     msgpack_to_jsonb(mp)               -- alias for msgpack_to_json
**     msgpack_pretty(mp [,indent])       -- pretty-printed JSON
**
**   Typed constructors
**     msgpack_nil() / msgpack_true() / msgpack_false()
**     msgpack_bool(value)                -- integer → bool
**     msgpack_float32(value)             -- force float32 encoding
**     msgpack_int8/16/32(value)          -- fixed-width signed integers
**     msgpack_uint8/16/32/64(value)      -- fixed-width unsigned integers
**     msgpack_bin(blob)                  -- force bin encoding (no auto-embed)
**     msgpack_ext(type_code, data)       -- extension type
**
**   Timestamp (ext type -1)
**     msgpack_timestamp(seconds)         -- create timestamp from seconds
**     msgpack_timestamp_s(mp)            -- extract whole seconds
**     msgpack_timestamp_ns(mp)           -- extract nanoseconds component
**
**   Aggregates (also window functions)
**     msgpack_group_array(value)         -- rows → array
**     msgpack_group_object(key, value)   -- rows → map
**
**   Table-valued functions
**     msgpack_each(mp [,path])           -- iterate direct children
**     msgpack_tree(mp [,path])           -- recursive depth-first traversal
**
**   Schema validation
**     msgpack_schema_validate(mp, schema) -- validate against schema
**
** Build:
**   cmake -B build && cmake --build build
**
** Usage in SQLite shell:
**   .load ./msgpack
**   SELECT hex(msgpack_quote(42));
**   SELECT msgpack_valid(msgpack_quote(42));
*/

#include "sqlite3ext.h"
SQLITE_EXTENSION_INIT1

#define SQLITE_MSGPACK_VERSION       "1.8.0"
#define SQLITE_MSGPACK_VERSION_NUMBER 1008000  /* major*1000000 + minor*1000 + patch */

#include <stdint.h>
#include <string.h>
#include <assert.h>
#include <math.h>
#include <stdlib.h>
#include <time.h>

/* Unsigned integer types */
typedef unsigned char  u8;
typedef unsigned short u16;
typedef unsigned int   u32;
typedef sqlite3_int64  i64;
typedef sqlite3_uint64 u64;

/* Maximum nesting depth for recursive operations (JSON conversion, merge-patch) */
#define MP_MAX_DEPTH 200

/* Maximum output buffer size to prevent runaway allocation on malformed input */
#define MP_MAX_OUTPUT (64*1024*1024)

/*
** MessagePack format constants
*/
#define MP_NIL         0xc0
#define MP_FALSE       0xc2
#define MP_TRUE        0xc3
#define MP_BIN8        0xc4
#define MP_BIN16       0xc5
#define MP_BIN32       0xc6
#define MP_EXT8        0xc7
#define MP_EXT16       0xc8
#define MP_EXT32       0xc9
#define MP_FLOAT32     0xca
#define MP_FLOAT64     0xcb
#define MP_UINT8       0xcc
#define MP_UINT16      0xcd
#define MP_UINT32      0xce
#define MP_UINT64      0xcf
#define MP_INT8        0xd0
#define MP_INT16       0xd1
#define MP_INT32       0xd2
#define MP_INT64       0xd3
#define MP_FIXEXT1     0xd4
#define MP_FIXEXT2     0xd5
#define MP_FIXEXT4     0xd6
#define MP_FIXEXT8     0xd7
#define MP_FIXEXT16    0xd8
#define MP_STR8        0xd9
#define MP_STR16       0xda
#define MP_STR32       0xdb
#define MP_ARRAY16     0xdc
#define MP_ARRAY32     0xdd
#define MP_MAP16       0xde
#define MP_MAP32       0xdf

/* Masks for "fix" types */
#define MP_FIXMAP_MASK    0x80   /* 0x80-0x8f */
#define MP_FIXARRAY_MASK  0x90   /* 0x90-0x9f */
#define MP_FIXSTR_MASK    0xa0   /* 0xa0-0xbf */
#define MP_NEGFIXINT_MASK 0xe0   /* 0xe0-0xff */
#define MP_POSFIXINT_MAX  0x7f

#define MP_TIMESTAMP_TYPE 0xFFu  /* ext type -1 (the official timestamp ext) */

/*
** ============================================================
** Big-endian byte-order helpers (no htonl/ntohl dependency)
** ============================================================
*/
static u16 mpRead16(const u8 *p){
  return (u16)(((u16)p[0]<<8)|p[1]);
}
static u32 mpRead32(const u8 *p){
  return ((u32)p[0]<<24)|((u32)p[1]<<16)|((u32)p[2]<<8)|p[3];
}
static u64 mpRead64(const u8 *p){
  return ((u64)mpRead32(p)<<32)|(u64)mpRead32(p+4);
}
static void mpWrite16(u8 *p, u16 v){
  p[0]=(u8)(v>>8); p[1]=(u8)v;
}
static void mpWrite32(u8 *p, u32 v){
  p[0]=(u8)(v>>24); p[1]=(u8)(v>>16); p[2]=(u8)(v>>8); p[3]=(u8)v;
}
static void mpWrite64(u8 *p, u64 v){
  mpWrite32(p,(u32)(v>>32)); mpWrite32(p+4,(u32)v);
}

/*
** ============================================================
** SIMD byte scanners (JSON string fast paths)
** ============================================================
**
** MessagePack navigation (mpSkipOne/mpLookup) is a serial length-prefixed
** pointer-chase and cannot be vectorized.  The one place byte throughput
** dominates is scanning JSON *string* bodies during msgpack<->JSON
** conversion:
**
**   mpJpParseString  (from_json)  — scan for '"' or '\\'
**   mpJsonEscapeStr  (to_json)    — scan for '"', '\\' or a control byte (<0x20)
**
** Both loops previously advanced one byte at a time.  The helpers below find
** the first "interesting" byte in a run using 128-bit SIMD (ARM NEON or x86
** SSE2), letting the callers bulk-copy the safe span in between.  Only full
** 16-byte loads are used (i+16<=len) so we never read past the buffer; the
** short tail falls back to a scalar loop.  Only the always-available 128-bit
** baseline ISA is used, so no runtime CPU dispatch is required.
**
** Define MSGPACK_DISABLE_SIMD to force the portable scalar path (used to
** A/B benchmark the speedup, and for exotic targets).
*/
#if !defined(MSGPACK_DISABLE_SIMD)
#  if defined(__ARM_NEON) || defined(__ARM_NEON__)
#    include <arm_neon.h>
#    define MSGPACK_HAVE_NEON 1
#  elif defined(__SSE2__) || (defined(_MSC_VER) && (defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP>=2)))
#    include <emmintrin.h>
#    define MSGPACK_HAVE_SSE2 1
#  endif
#endif
#ifndef MSGPACK_HAVE_NEON
#  define MSGPACK_HAVE_NEON 0
#endif
#ifndef MSGPACK_HAVE_SSE2
#  define MSGPACK_HAVE_SSE2 0
#endif

#if MSGPACK_HAVE_NEON
/* Index (0..15) of the first matching lane in a NEON compare result whose
** lanes are 0x00 (no match) or 0xff (match), or 16 if none matched.
** Uses the shift-narrow trick: each source byte becomes a nibble in a 64-bit
** word, so (ctz/4) is the byte index of the first match. */
static inline u32 mpSimdFirstNeon(uint8x16_t cmp){
  uint8x8_t narrowed = vshrn_n_u16(vreinterpretq_u16_u8(cmp), 4);
  u64 m = vget_lane_u64(vreinterpret_u64_u8(narrowed), 0);
  if( m==0 ) return 16;
  return (u32)(__builtin_ctzll(m) >> 2);
}
#endif
#if MSGPACK_HAVE_SSE2
#  if defined(_MSC_VER)
#    include <intrin.h>
#  endif
/* Index (0..15) of the first matching byte in an SSE2 compare result, or 16. */
static inline u32 mpSimdFirstSse(__m128i cmp){
  unsigned m = (unsigned)_mm_movemask_epi8(cmp);
  if( m==0 ) return 16;
#  if defined(_MSC_VER)
  { unsigned long idx; _BitScanForward(&idx, m); return (u32)idx; }
#  else
  return (u32)__builtin_ctz(m);
#  endif
}
#endif

/* Return the offset of the first byte in s[0..len) equal to '"' or '\\',
** or len if there is none. */
static u32 mpScanStr(const u8 *s, u32 len){
  u32 i = 0;
#if MSGPACK_HAVE_NEON || MSGPACK_HAVE_SSE2
  /* Cheap first-byte check: on escape-dense input (matches back-to-back) this
  ** returns immediately, avoiding SIMD load/compare setup cost per byte. */
  if( len && (s[0]=='"' || s[0]=='\\') ) return 0;
#endif
#if MSGPACK_HAVE_NEON
  const uint8x16_t vq  = vdupq_n_u8('"');
  const uint8x16_t vbs = vdupq_n_u8('\\');
  for( ; i+16<=len; i+=16 ){
    uint8x16_t v = vld1q_u8(s+i);
    uint8x16_t m = vorrq_u8(vceqq_u8(v,vq), vceqq_u8(v,vbs));
    u32 k = mpSimdFirstNeon(m);
    if( k<16 ) return i+k;
  }
#elif MSGPACK_HAVE_SSE2
  const __m128i vq  = _mm_set1_epi8('"');
  const __m128i vbs = _mm_set1_epi8('\\');
  for( ; i+16<=len; i+=16 ){
    __m128i v = _mm_loadu_si128((const __m128i*)(s+i));
    __m128i m = _mm_or_si128(_mm_cmpeq_epi8(v,vq), _mm_cmpeq_epi8(v,vbs));
    u32 k = mpSimdFirstSse(m);
    if( k<16 ) return i+k;
  }
#endif
  for( ; i<len; i++ ){
    u8 c = s[i];
    if( c=='"' || c=='\\' ) return i;
  }
  return len;
}

/* Return the offset of the first byte in s[0..len) that needs JSON escaping,
** i.e. a control byte (<0x20), '"' or '\\'; or len if there is none. */
static u32 mpScanEsc(const u8 *s, u32 len){
  u32 i = 0;
#if MSGPACK_HAVE_NEON || MSGPACK_HAVE_SSE2
  /* Cheap first-byte check: on escape-dense input (matches back-to-back) this
  ** returns immediately, avoiding SIMD load/compare setup cost per byte. */
  if( len && (s[0]<0x20 || s[0]=='"' || s[0]=='\\') ) return 0;
#endif
#if MSGPACK_HAVE_NEON
  const uint8x16_t vq  = vdupq_n_u8('"');
  const uint8x16_t vbs = vdupq_n_u8('\\');
  const uint8x16_t vsp = vdupq_n_u8(0x20);
  for( ; i+16<=len; i+=16 ){
    uint8x16_t v = vld1q_u8(s+i);
    uint8x16_t m = vcltq_u8(v, vsp);              /* v < 0x20 */
    m = vorrq_u8(m, vceqq_u8(v,vq));
    m = vorrq_u8(m, vceqq_u8(v,vbs));
    u32 k = mpSimdFirstNeon(m);
    if( k<16 ) return i+k;
  }
#elif MSGPACK_HAVE_SSE2
  const __m128i vq  = _mm_set1_epi8('"');
  const __m128i vbs = _mm_set1_epi8('\\');
  const __m128i vlo = _mm_set1_epi8(0x1f);
  for( ; i+16<=len; i+=16 ){
    __m128i v  = _mm_loadu_si128((const __m128i*)(s+i));
    /* v < 0x20 (unsigned) <=> min(v,0x1f)==v */
    __m128i lt = _mm_cmpeq_epi8(_mm_min_epu8(v, vlo), v);
    __m128i m  = _mm_or_si128(lt, _mm_cmpeq_epi8(v,vq));
    m = _mm_or_si128(m, _mm_cmpeq_epi8(v,vbs));
    u32 k = mpSimdFirstSse(m);
    if( k<16 ) return i+k;
  }
#endif
  for( ; i<len; i++ ){
    u8 c = s[i];
    if( c<0x20 || c=='"' || c=='\\' ) return i;
  }
  return len;
}

/*
** ============================================================
** MpBuf — growable output buffer (stack-allocated until it grows)
** ============================================================
*/
#define MPBUF_INITSIZE 256

typedef struct MpBuf {
  u8  *aBuf;           /* current buffer pointer (aSpace or heap) */
  u32  nUsed;          /* bytes written */
  u32  nAlloc;         /* bytes allocated */
  u8   bErr;           /* error flag */
  sqlite3_context *pCtx; /* for sqlite3_result_error_nomem */
  u8   aSpace[MPBUF_INITSIZE]; /* initial stack storage */
} MpBuf;

static void mpBufInit(MpBuf *p, sqlite3_context *pCtx){
  p->aBuf   = p->aSpace;
  p->nUsed  = 0;
  p->nAlloc = MPBUF_INITSIZE;
  p->bErr   = 0;
  p->pCtx   = pCtx;
}

static void mpBufReset(MpBuf *p){
  if( p->aBuf != p->aSpace ){
    sqlite3_free(p->aBuf);
    p->aBuf   = p->aSpace;
    p->nAlloc = MPBUF_INITSIZE;
  }
  p->nUsed = 0;
  p->bErr  = 0;
}

static int mpBufGrow(MpBuf *p, u32 nNeeded){
  u32 nNew;
  u8 *aNew;
  if( p->bErr ) return 0;
  if( nNeeded > MP_MAX_OUTPUT ){
    p->bErr = 1;
    if(p->pCtx) sqlite3_result_error(p->pCtx, "msgpack output too large", -1);
    return 0;
  }
  nNew = p->nAlloc;
  while( nNew < nNeeded ) nNew *= 2;
  if( p->aBuf == p->aSpace ){
    aNew = sqlite3_malloc(nNew);
    if( !aNew ){ p->bErr=1; if(p->pCtx) sqlite3_result_error_nomem(p->pCtx); return 0; }
    memcpy(aNew, p->aSpace, p->nUsed);
  } else {
    aNew = sqlite3_realloc(p->aBuf, nNew);
    if( !aNew ){ p->bErr=1; if(p->pCtx) sqlite3_result_error_nomem(p->pCtx); return 0; }
  }
  p->aBuf   = aNew;
  p->nAlloc = nNew;
  return 1;
}

static void mpBufAppend(MpBuf *p, const u8 *pData, u32 n){
  if( p->bErr ) return;
  if( n > MP_MAX_OUTPUT - p->nUsed ){ p->bErr=1; return; }
  if( n > p->nAlloc - p->nUsed ){
    if( !mpBufGrow(p, p->nUsed + n) ) return;
  }
  memcpy(p->aBuf + p->nUsed, pData, n);
  p->nUsed += n;
}

static void mpBufAppend1(MpBuf *p, u8 b){
  if( p->bErr ) return;
  if( p->nUsed >= MP_MAX_OUTPUT ){ p->bErr=1; return; }
  if( p->nUsed + 1 > p->nAlloc ){
    if( !mpBufGrow(p, p->nUsed + 1) ) return;
  }
  p->aBuf[p->nUsed++] = b;
}

/* Reserve N bytes and return a pointer to them, or NULL on OOM */
static u8 *mpBufReserve(MpBuf *p, u32 n){
  u8 *ret;
  if( p->bErr ) return 0;
  if( n > MP_MAX_OUTPUT - p->nUsed ){ p->bErr=1; return 0; }
  if( n > p->nAlloc - p->nUsed ){
    if( !mpBufGrow(p, p->nUsed + n) ) return 0;
  }
  ret = p->aBuf + p->nUsed;
  p->nUsed += n;
  return ret;
}

/* Transfer ownership of the buffer to the caller (caller must sqlite3_free) */
static u8 *mpBufFinish(MpBuf *p, u32 *pnOut){
  u8 *result;
  *pnOut = p->nUsed;
  if( p->bErr ) return 0;
  if( p->aBuf == p->aSpace ){
    result = sqlite3_malloc(p->nUsed ? p->nUsed : 1);
    if( !result ){ if(p->pCtx) sqlite3_result_error_nomem(p->pCtx); return 0; }
    memcpy(result, p->aSpace, p->nUsed);
  } else {
    result = p->aBuf;
    p->aBuf   = p->aSpace;
    p->nAlloc = MPBUF_INITSIZE;
  }
  p->nUsed = 0;
  return result;
}

/* Emit a finished MpBuf as a BLOB result without extra malloc for small buffers */
static void mpReturnBuf(sqlite3_context *ctx, MpBuf *p){
  if( p->bErr ){
    mpBufReset(p);
    return;
  }
  if( p->aBuf == p->aSpace ){
    sqlite3_result_blob(ctx, p->aSpace, (int)p->nUsed, SQLITE_TRANSIENT);
    p->nUsed = 0;
  } else {
    u8 *res = p->aBuf;
    u32 n   = p->nUsed;
    p->aBuf   = p->aSpace;
    p->nAlloc = MPBUF_INITSIZE;
    p->nUsed  = 0;
    sqlite3_result_blob(ctx, res, (int)n, sqlite3_free);
  }
}

/* Emit a finished MpBuf as a TEXT result (NUL-terminated when heap-transferred) */
static void mpReturnTextBuf(sqlite3_context *ctx, MpBuf *p){
  if( p->bErr ){
    mpBufReset(p);
    return;
  }
  if( p->aBuf == p->aSpace ){
    sqlite3_result_text(ctx, (const char*)p->aSpace, (int)p->nUsed, SQLITE_TRANSIENT);
    p->nUsed = 0;
  } else {
    u32 n = p->nUsed;
    mpBufAppend1(p, 0);
    if( p->bErr ){ mpBufReset(p); return; }
    u8 *res = p->aBuf;
    p->aBuf   = p->aSpace;
    p->nAlloc = MPBUF_INITSIZE;
    p->nUsed  = 0;
    sqlite3_result_text(ctx, (char*)res, (int)n, sqlite3_free);
  }
}

/* Fast decimal formatting into MpBuf (avoids sqlite3_snprintf + strlen) */
static void mpBufAppendU64(MpBuf *p, u64 v){
  u8 tmp[24];
  u32 pos = sizeof(tmp);
  do {
    tmp[--pos] = (u8)('0' + (v % 10));
    v /= 10;
  } while( v );
  mpBufAppend(p, tmp + pos, (u32)(sizeof(tmp) - pos));
}

static void mpBufAppendI64(MpBuf *p, i64 v){
  u8 tmp[24];
  u32 pos = sizeof(tmp);
  u64 uv;
  int neg = 0;
  if( v < 0 ){
    neg = 1;
    uv = (u64)(-(v + 1)) + 1ULL;
  } else {
    uv = (u64)v;
  }
  do {
    tmp[--pos] = (u8)('0' + (uv % 10));
    uv /= 10;
  } while( uv );
  if( neg ) tmp[--pos] = '-';
  mpBufAppend(p, tmp + pos, (u32)(sizeof(tmp) - pos));
}

/*
** ============================================================
** Encode a single SQL value into p as msgpack
** ============================================================
*/

/* Forward declaration — defined after mpSkipOne below */
static int mpIsValid(const u8 *a, u32 n);

/* Forward declarations for timestamp helpers — defined before Phase 9 */
static int  mpExtGetTypeByte(const u8 *a, u32 n, u32 i);
static int  mpDecodeTimestamp(const u8 *a, u32 n, u32 i, i64 *pSec, u32 *pNsec);
static int  mpFormatTimestamp(char *buf, i64 sec, u32 nsec);

static void mpEncodeSqlValue(MpBuf *p, sqlite3_value *v){
  int t = sqlite3_value_type(v);
  switch( t ){
    case SQLITE_NULL: {
      mpBufAppend1(p, MP_NIL);
      break;
    }
    case SQLITE_INTEGER: {
      i64 x = sqlite3_value_int64(v);
      if( x >= 0 ){
        if( x <= 0x7f ){
          mpBufAppend1(p, (u8)x);              /* positive fixint */
        } else if( x <= 0xff ){
          u8 b[2] = { MP_UINT8, (u8)x };
          mpBufAppend(p, b, 2);
        } else if( x <= 0xffff ){
          u8 b[3]; b[0]=MP_UINT16; mpWrite16(b+1,(u16)x);
          mpBufAppend(p, b, 3);
        } else if( x <= (i64)0xffffffff ){
          u8 b[5]; b[0]=MP_UINT32; mpWrite32(b+1,(u32)x);
          mpBufAppend(p, b, 5);
        } else {
          u8 b[9]; b[0]=MP_UINT64; mpWrite64(b+1,(u64)x);
          mpBufAppend(p, b, 9);
        }
      } else {
        if( x >= -32 ){
          mpBufAppend1(p, (u8)(i64)x);         /* negative fixint */
        } else if( x >= -128 ){
          u8 b[2] = { MP_INT8, (u8)(i64)x };
          mpBufAppend(p, b, 2);
        } else if( x >= -32768 ){
          u8 b[3]; b[0]=MP_INT16; mpWrite16(b+1,(u16)(i64)x);
          mpBufAppend(p, b, 3);
        } else if( x >= (i64)-2147483648LL ){
          u8 b[5]; b[0]=MP_INT32; mpWrite32(b+1,(u32)(i64)x);
          mpBufAppend(p, b, 5);
        } else {
          u8 b[9]; b[0]=MP_INT64; mpWrite64(b+1,(u64)(i64)x);
          mpBufAppend(p, b, 9);
        }
      }
      break;
    }
    case SQLITE_FLOAT: {
      double d = sqlite3_value_double(v);
      u8 b[9];
      u64 bits;
      b[0] = MP_FLOAT64;
      memcpy(&bits, &d, 8);
      mpWrite64(b+1, bits);
      mpBufAppend(p, b, 9);
      break;
    }
    case SQLITE_TEXT: {
      const u8 *z = (const u8*)sqlite3_value_text(v);
      u32 n = z ? (u32)sqlite3_value_bytes(v) : 0;
      if( n <= 31 ){
        mpBufAppend1(p, (u8)(MP_FIXSTR_MASK | n));
      } else if( n <= 0xff ){
        u8 b[2] = { MP_STR8, (u8)n };
        mpBufAppend(p, b, 2);
      } else if( n <= 0xffff ){
        u8 b[3]; b[0]=MP_STR16; mpWrite16(b+1,(u16)n);
        mpBufAppend(p, b, 3);
      } else {
        u8 b[5]; b[0]=MP_STR32; mpWrite32(b+1,n);
        mpBufAppend(p, b, 5);
      }
      if( z ) mpBufAppend(p, z, n);
      break;
    }
    case SQLITE_BLOB: {
      const u8 *z = (const u8*)sqlite3_value_blob(v);
      u32 n = z ? (u32)sqlite3_value_bytes(v) : 0;
      /* If this BLOB is itself valid msgpack, embed it directly as a nested
      ** element (equivalent to json1's json() wrapper, but automatic).
      ** Otherwise encode as msgpack bin type for raw binary data. */
      if( z && n > 0 && mpIsValid(z, n) ){
        mpBufAppend(p, z, n);
      } else {
        if( n <= 0xff ){
          u8 b[2] = { MP_BIN8, (u8)n };
          mpBufAppend(p, b, 2);
        } else if( n <= 0xffff ){
          u8 b[3]; b[0]=MP_BIN16; mpWrite16(b+1,(u16)n);
          mpBufAppend(p, b, 3);
        } else {
          u8 b[5]; b[0]=MP_BIN32; mpWrite32(b+1,n);
          mpBufAppend(p, b, 5);
        }
        if( z ) mpBufAppend(p, z, n);
      }
      break;
    }
  }
}

/*
** ============================================================
** mpSkipOne — skip one complete msgpack element at offset i
** in blob (a, n). Returns offset of next element, or 0 on error.
** ============================================================
*/
static u32 mpSkipOneD(const u8 *a, u32 n, u32 i, int depth);
static u32 mpSkipOne(const u8 *a, u32 n, u32 i){
  return mpSkipOneD(a, n, i, 0);
}
static u32 mpSkipOneD(const u8 *a, u32 n, u32 i, int depth){
  u32 count, j;
  if( depth > MP_MAX_DEPTH ) return 0;
  if( i >= n ) return 0;
  u8 b = a[i++];

  /* positive fixint */
  if( b <= 0x7f ) return i;
  /* negative fixint */
  if( b >= 0xe0 ) return i;
  /* fixstr: 0xa0-0xbf — checked early; it is the most common element type
  ** (all map keys plus short strings) on the extract/lookup hot path. */
  if( (b & 0xe0) == 0xa0 ){
    u32 sz = b & 0x1f;
    return (i+sz<=n)?i+sz:0;
  }

  switch( b ){
    /* fixed-length scalars */
    case MP_NIL: case MP_FALSE: case MP_TRUE:
      return i;
    case MP_FLOAT32:
      return (i+4 <= n) ? i+4 : 0;
    case MP_FLOAT64: case MP_INT64: case MP_UINT64:
      return (i+8 <= n) ? i+8 : 0;
    case MP_UINT8: case MP_INT8:
      return (i+1 <= n) ? i+1 : 0;
    case MP_UINT16: case MP_INT16:
      return (i+2 <= n) ? i+2 : 0;
    case MP_UINT32: case MP_INT32:
      return (i+4 <= n) ? i+4 : 0;

    /* bin */
    case MP_BIN8:
      if( i+1 > n ) return 0;
      { u32 sz = a[i]; i++; return (sz<=n-i)?i+sz:0; }
    case MP_BIN16:
      if( i+2 > n ) return 0;
      { u32 sz = mpRead16(a+i); i+=2; return (sz<=n-i)?i+sz:0; }
    case MP_BIN32:
      if( i+4 > n ) return 0;
      { u32 sz = mpRead32(a+i); i+=4; return (sz<=n-i)?i+sz:0; }

    /* str */
    case MP_STR8:
      if( i+1 > n ) return 0;
      { u32 sz = a[i]; i++; return (sz<=n-i)?i+sz:0; }
    case MP_STR16:
      if( i+2 > n ) return 0;
      { u32 sz = mpRead16(a+i); i+=2; return (sz<=n-i)?i+sz:0; }
    case MP_STR32:
      if( i+4 > n ) return 0;
      { u32 sz = mpRead32(a+i); i+=4; return (sz<=n-i)?i+sz:0; }

    /* fixext */
    case MP_FIXEXT1:  return (i+2<=n)?i+2:0;
    case MP_FIXEXT2:  return (i+3<=n)?i+3:0;
    case MP_FIXEXT4:  return (i+5<=n)?i+5:0;
    case MP_FIXEXT8:  return (i+9<=n)?i+9:0;
    case MP_FIXEXT16: return (i+17<=n)?i+17:0;

    /* ext */
    case MP_EXT8:
      if( i+2 > n ) return 0;
      { u32 sz = a[i]; i+=2; return (sz<=n-i)?i+sz:0; } /* skip type byte */
    case MP_EXT16:
      if( i+3 > n ) return 0;
      { u32 sz = mpRead16(a+i); i+=3; return (sz<=n-i)?i+sz:0; }
    case MP_EXT32:
      if( i+5 > n ) return 0;
      { u32 sz = mpRead32(a+i); i+=5; return (sz<=n-i)?i+sz:0; }

    /* array16 */
    case MP_ARRAY16:
      if( i+2 > n ) return 0;
      count = mpRead16(a+i); i+=2;
      for( j=0; j<count; j++ ){ i = mpSkipOneD(a,n,i,depth+1); if(!i&&j<count-1) return 0; }
      return i;
    /* array32 */
    case MP_ARRAY32:
      if( i+4 > n ) return 0;
      count = mpRead32(a+i); i+=4;
      for( j=0; j<count; j++ ){ i = mpSkipOneD(a,n,i,depth+1); if(!i&&j<count-1) return 0; }
      return i;
    /* map16 */
    case MP_MAP16:
      if( i+2 > n ) return 0;
      count = mpRead16(a+i); i+=2;
      if( count > (u32)0xFFFFFFFF/2 ) return 0;
      for( j=0; j<count*2; j++ ){ i = mpSkipOneD(a,n,i,depth+1); if(!i&&j<count*2-1) return 0; }
      return i;
    /* map32 */
    case MP_MAP32:
      if( i+4 > n ) return 0;
      count = mpRead32(a+i); i+=4;
      if( count > (u32)0xFFFFFFFF/2 ) return 0;
      for( j=0; j<count*2; j++ ){ i = mpSkipOneD(a,n,i,depth+1); if(!i&&j<count*2-1) return 0; }
      return i;

    default:
      /* 0xc1 is unused / invalid */
      if( b == 0xc1 ) return 0;
      break;
  }

  /* fixmap: 0x80-0x8f */
  if( (b & 0xf0) == 0x80 ){
    count = b & 0x0f;
    for( j=0; j<count*2; j++ ){ i = mpSkipOneD(a,n,i,depth+1); if(!i&&j<count*2-1) return 0; }
    return i;
  }
  /* fixarray: 0x90-0x9f */
  if( (b & 0xf0) == 0x90 ){
    count = b & 0x0f;
    for( j=0; j<count; j++ ){ i = mpSkipOneD(a,n,i,depth+1); if(!i&&j<count-1) return 0; }
    return i;
  }
  /* fixstr (0xa0-0xbf) is handled early, before the switch. */
  return 0;
}

/*
** mpIsValid — return 1 if (a,n) contains exactly one well-formed msgpack element
*/
static int mpIsValid(const u8 *a, u32 n){
  u32 end;
  if( n == 0 ) return 0;
  end = mpSkipOne(a, n, 0);
  return (end == n) ? 1 : 0;
}

/*
** ============================================================
** Phase 2: Array / map header encoders
** ============================================================
*/
static void mpEncodeArrayHeader(MpBuf *p, u32 count){
  if( count <= 15 ){
    mpBufAppend1(p, (u8)(MP_FIXARRAY_MASK | count));
  } else if( count <= 0xffff ){
    u8 b[3]; b[0]=MP_ARRAY16; mpWrite16(b+1,(u16)count);
    mpBufAppend(p, b, 3);
  } else {
    u8 b[5]; b[0]=MP_ARRAY32; mpWrite32(b+1,count);
    mpBufAppend(p, b, 5);
  }
}

static void mpEncodeMapHeader(MpBuf *p, u32 count){
  if( count <= 15 ){
    mpBufAppend1(p, (u8)(MP_FIXMAP_MASK | count));
  } else if( count <= 0xffff ){
    u8 b[3]; b[0]=MP_MAP16; mpWrite16(b+1,(u16)count);
    mpBufAppend(p, b, 3);
  } else {
    u8 b[5]; b[0]=MP_MAP32; mpWrite32(b+1,count);
    mpBufAppend(p, b, 5);
  }
}

/*
** ============================================================
** Phase 3: Type helpers, path parsing, lookup, element return
** ============================================================
*/

/* Return type name string for element at offset i in (a,n) */
static const char *mpGetTypeStr(const u8 *a, u32 n, u32 i){
  u8 b;
  if( i >= n ) return "null";
  b = a[i];
  if( b <= 0x7f ) return "integer";
  if( b >= 0xe0 ) return "integer";
  if( b >= 0x80 && b <= 0x8f ) return "map";
  if( b >= 0x90 && b <= 0x9f ) return "array";
  if( b >= 0xa0 && b <= 0xbf ) return "text";
  switch( b ){
    case MP_NIL:    return "null";
    case MP_FALSE:  return "false";
    case MP_TRUE:   return "true";
    case MP_UINT8:  case MP_UINT16: case MP_UINT32: case MP_UINT64:
    case MP_INT8:   case MP_INT16:  case MP_INT32:  case MP_INT64:
      return "integer";
    case MP_FLOAT32: case MP_FLOAT64: return "real";
    case MP_STR8:  case MP_STR16:  case MP_STR32:  return "text";
    case MP_BIN8:  case MP_BIN16:  case MP_BIN32:  return "blob";
    case MP_ARRAY16: case MP_ARRAY32: return "array";
    case MP_MAP16:   case MP_MAP32:   return "map";
    case MP_EXT8:    case MP_EXT16:   case MP_EXT32:
    case MP_FIXEXT1: case MP_FIXEXT2: case MP_FIXEXT4:
    case MP_FIXEXT8: case MP_FIXEXT16:
      /* ext type -1 (0xFF) is the official msgpack timestamp; all others are "ext" */
      return (mpExtGetTypeByte(a,n,i)==(int)MP_TIMESTAMP_TYPE) ? "timestamp" : "ext";
    default: return "null";
  }
}

/* Return element count for array or map at offset i; -1 if not a container */
static i64 mpGetContainerCount(const u8 *a, u32 n, u32 i){
  u8 b;
  if( i >= n ) return -1;
  b = a[i];
  if( b >= 0x90 && b <= 0x9f ) return (i64)(b & 0x0f);
  if( b >= 0x80 && b <= 0x8f ) return (i64)(b & 0x0f);
  if( b == MP_ARRAY16 && i+3 <= n ) return (i64)mpRead16(a+i+1);
  if( b == MP_ARRAY32 && i+5 <= n ) return (i64)mpRead32(a+i+1);
  if( b == MP_MAP16   && i+3 <= n ) return (i64)mpRead16(a+i+1);
  if( b == MP_MAP32   && i+5 <= n ) return (i64)mpRead32(a+i+1);
  return -1;
}

/*
** Parse one path component from zPath at position *pi.
** On 'k': sets *pKey, *nKey.  On 'i': sets *pIdx.
** Returns 'k', 'i', 0 (end of path), or -1 (parse error).
*/
static int mpPathStep(
  const char *zPath, int *pi,
  const char **pKey, int *nKey,
  i64 *pIdx
){
  int i = *pi;
  if( zPath[i]=='\0' ) return 0;
  if( zPath[i]=='.' ){
    int start;
    i++;
    start = i;
    while( zPath[i] && zPath[i]!='.' && zPath[i]!='[' ) i++;
    *pKey = zPath + start;
    *nKey = i - start;
    *pi   = i;
    return 'k';
  }
  if( zPath[i]=='[' ){
    i64 idx = 0;
    int hasDigit = 0;
    i++;
    while( zPath[i]>='0' && zPath[i]<='9' ){
      idx = idx*10 + (zPath[i]-'0');
      i++;
      hasDigit = 1;
    }
    if( !hasDigit || zPath[i]!=']' ) return -1;
    i++;
    *pIdx = idx;
    *pi   = i;
    return 'i';
  }
  return -1;
}

/*
** Resolve path zPath in blob (a,n) starting at byte iRoot.
** On success: sets *piStart, *piEnd and returns SQLITE_OK.
** Returns SQLITE_NOTFOUND if no such element, SQLITE_ERROR on bad path/blob.
*/
static int mpLookup(
  const u8 *a, u32 n, u32 iRoot,
  const char *zPath,
  u32 *piStart, u32 *piEnd
){
  int pi;
  u32 iCur = iRoot;
  if( !zPath || zPath[0]!='$' ) return SQLITE_ERROR;
  pi = 1; /* skip '$' */

  for( ;; ){
    const char *zKey = 0;
    int nKey = 0;
    i64 idx = 0;
    int step = mpPathStep(zPath, &pi, &zKey, &nKey, &idx);

    if( step == 0 ){
      u32 iNext = mpSkipOne(a, n, iCur);
      *piStart = iCur;
      *piEnd   = iNext ? iNext : n;
      return (iNext || iCur==n) ? SQLITE_OK : SQLITE_ERROR;
    }
    if( step < 0 ) return SQLITE_ERROR;
    if( iCur >= n ) return SQLITE_NOTFOUND;

    if( step == 'i' ){
      /* Array index */
      u8 b = a[iCur];
      u32 count, elemOff;
      i64 j;
      if( b >= 0x90 && b <= 0x9f ){
        count = b & 0x0f; elemOff = iCur+1;
      } else if( b == MP_ARRAY16 ){
        if( iCur+3 > n ) return SQLITE_ERROR;
        count = mpRead16(a+iCur+1); elemOff = iCur+3;
      } else if( b == MP_ARRAY32 ){
        if( iCur+5 > n ) return SQLITE_ERROR;
        count = mpRead32(a+iCur+1); elemOff = iCur+5;
      } else {
        return SQLITE_NOTFOUND;
      }
      if( idx < 0 || (u64)idx >= (u64)count ) return SQLITE_NOTFOUND;
      iCur = elemOff;
      for( j=0; j<idx; j++ ){
        iCur = mpSkipOne(a, n, iCur);
        if( !iCur ) return SQLITE_ERROR;
      }

    } else { /* 'k' — map key */
      u8 b = a[iCur];
      u32 count, elemOff, j;
      int found = 0;
      if( b >= 0x80 && b <= 0x8f ){
        count = b & 0x0f; elemOff = iCur+1;
      } else if( b == MP_MAP16 ){
        if( iCur+3 > n ) return SQLITE_ERROR;
        count = mpRead16(a+iCur+1); elemOff = iCur+3;
      } else if( b == MP_MAP32 ){
        if( iCur+5 > n ) return SQLITE_ERROR;
        count = mpRead32(a+iCur+1); elemOff = iCur+5;
      } else {
        return SQLITE_NOTFOUND;
      }
      iCur = elemOff;
      for( j=0; j<count && !found; j++ ){
        u8 kb;
        const char *kStr = 0;
        u32 kLen = 0, valOff = 0;
        if( iCur >= n ) return SQLITE_ERROR;
        kb = a[iCur];
        /* Decode the key header and derive the value offset directly, avoiding a
        ** redundant mpSkipOne() over the (string) key on this hot lookup path. */
        if( kb >= 0xa0 && kb <= 0xbf ){
          kLen = kb & 0x1f; kStr = (const char*)(a+iCur+1); valOff = iCur+1+kLen;
        } else if( kb == MP_STR8  && iCur+2 <= n ){
          kLen = a[iCur+1]; kStr = (const char*)(a+iCur+2); valOff = iCur+2+kLen;
        } else if( kb == MP_STR16 && iCur+3 <= n ){
          kLen = mpRead16(a+iCur+1); kStr = (const char*)(a+iCur+3); valOff = iCur+3+kLen;
        } else if( kb == MP_STR32 && iCur+5 <= n ){
          kLen = mpRead32(a+iCur+1); kStr = (const char*)(a+iCur+5); valOff = iCur+5+kLen;
        } else {
          valOff = mpSkipOne(a, n, iCur);   /* non-string key */
        }
        if( !valOff || valOff > n ) return SQLITE_ERROR;
        if( kStr && (int)kLen==nKey && memcmp(kStr,zKey,(size_t)nKey)==0 ){
          iCur = valOff;
          found = 1;
        } else {
          iCur = mpSkipOne(a, n, valOff);
          if( !iCur ) return SQLITE_ERROR;
        }
      }
      if( !found ) return SQLITE_NOTFOUND;
    }
  } /* for(;;) */
}

/*
** Return the msgpack element at (a[iStart..iEnd]) as an appropriate SQL value:
**   scalars → int / real / text / null
**   containers (array, map) and bin/ext → BLOB
*/
static void mpReturnElement(
  sqlite3_context *ctx,
  const u8 *a, u32 n,
  u32 iStart, u32 iEnd
){
  u8 b;
  if( iStart >= n || iStart >= iEnd ){ sqlite3_result_null(ctx); return; }
  b = a[iStart];

  if( b == MP_NIL   ){ sqlite3_result_null(ctx); return; }
  if( b == MP_FALSE ){ sqlite3_result_int(ctx, 0); return; }
  if( b == MP_TRUE  ){ sqlite3_result_int(ctx, 1); return; }
  if( b <= 0x7f     ){ sqlite3_result_int(ctx, (int)b); return; }
  if( b >= 0xe0     ){ sqlite3_result_int(ctx, (int)(signed char)b); return; }

  switch( b ){
    case MP_UINT8:
      if( iStart+2 <= n ) sqlite3_result_int64(ctx, (i64)a[iStart+1]);
      break;
    case MP_UINT16:
      if( iStart+3 <= n ) sqlite3_result_int64(ctx, (i64)mpRead16(a+iStart+1));
      break;
    case MP_UINT32:
      if( iStart+5 <= n ) sqlite3_result_int64(ctx, (i64)mpRead32(a+iStart+1));
      break;
    case MP_UINT64: {
      if( iStart+9 <= n ){
        u64 v = mpRead64(a+iStart+1);
        if( v <= (u64)9223372036854775807ULL ){
          sqlite3_result_int64(ctx, (i64)v);
        } else {
          char buf[24];
          sqlite3_snprintf(24, buf, "%llu", (unsigned long long)v);
          sqlite3_result_text(ctx, buf, -1, SQLITE_TRANSIENT);
        }
      }
      break;
    }
    case MP_INT8:
      if( iStart+2 <= n )
        sqlite3_result_int64(ctx, (i64)(signed char)a[iStart+1]);
      break;
    case MP_INT16:
      if( iStart+3 <= n )
        sqlite3_result_int64(ctx, (i64)(short)(int)mpRead16(a+iStart+1));
      break;
    case MP_INT32:
      if( iStart+5 <= n )
        sqlite3_result_int64(ctx, (i64)(int)mpRead32(a+iStart+1));
      break;
    case MP_INT64:
      if( iStart+9 <= n )
        sqlite3_result_int64(ctx, (i64)mpRead64(a+iStart+1));
      break;
    case MP_FLOAT32: {
      if( iStart+5 <= n ){
        u32 bits = mpRead32(a+iStart+1);
        float f;
        memcpy(&f, &bits, 4);
        sqlite3_result_double(ctx, (double)f);
      }
      break;
    }
    case MP_FLOAT64: {
      if( iStart+9 <= n ){
        u64 bits = mpRead64(a+iStart+1);
        double d;
        memcpy(&d, &bits, 8);
        sqlite3_result_double(ctx, d);
      }
      break;
    }
    default: {
      /* str → TEXT */
      u32 sLen = 0, sOff = 0;
      if( b >= 0xa0 && b <= 0xbf ){
        sLen = b & 0x1f; sOff = iStart+1;
      } else if( b == MP_STR8  && iStart+2 <= n ){
        sLen = a[iStart+1]; sOff = iStart+2;
      } else if( b == MP_STR16 && iStart+3 <= n ){
        sLen = mpRead16(a+iStart+1); sOff = iStart+3;
      } else if( b == MP_STR32 && iStart+5 <= n ){
        sLen = mpRead32(a+iStart+1); sOff = iStart+5;
      }
      if( sOff ){
        if( sLen > n-sOff ) sLen = n-sOff;
        sqlite3_result_text(ctx, (const char*)(a+sOff), (int)sLen,
                            SQLITE_TRANSIENT);
        return;
      }
      /* bin / array / map / ext → BLOB
      ** Exception: ext type -1 (timestamp) → decode to INTEGER or REAL */
      { i64 tsec; u32 tnsec;
        if( mpDecodeTimestamp(a, n, iStart, &tsec, &tnsec) ){
          if( tnsec==0 ){
            sqlite3_result_int64(ctx, tsec);
          } else {
            sqlite3_result_double(ctx, (double)tsec + (double)tnsec * 1e-9);
          }
          return;
        }
      }
      sqlite3_result_blob(ctx, a+iStart, (int)(iEnd-iStart), SQLITE_TRANSIENT);
      break;
    }
  }
}

/*
** ============================================================
** SQL function implementations
** ============================================================
*/

/*
** -------------------------------------------------------
** Phase 4: Mutation (copy-on-write editing)
** -------------------------------------------------------
*/
#define MP_EDIT_SET       0  /* create or overwrite */
#define MP_EDIT_INSERT    1  /* create only if absent */
#define MP_EDIT_REPLACE   2  /* overwrite only if present */
#define MP_EDIT_REMOVE    3  /* remove element */
#define MP_EDIT_ARRAY_INS 4  /* insert before array index */

/* Forward declaration — mutually recursive with mpEditMap/mpEditArray */
static int mpEditStep(MpBuf*, const u8*, u32, u32,
                      const char*, int, const u8*, u32, int, int*);

/*
** Rebuild the map at iCur, applying the edit for string key zKey/nKey.
** pi: parse position AFTER the key step (remaining sub-path).
** out: output buffer to write rebuilt map into.
*/
static int mpEditMap(
  MpBuf *out,
  const u8 *a, u32 n, u32 iCur,
  const char *zKey, int nKey,
  const char *zPath, int pi,
  const u8 *newBin, u32 nNew,
  int mode
){
  u8 b;
  u32 count, dataOff, j, newCount;
  int foundKey = 0, rc = SQLITE_OK;
  MpBuf tmp;

  if( iCur >= n ) return SQLITE_ERROR;
  b = a[iCur];
  if( b>=0x80 && b<=0x8f ){ count=b&0x0f; dataOff=iCur+1; }
  else if( b==MP_MAP16 ){
    if(iCur+3>n) return SQLITE_ERROR;
    count=mpRead16(a+iCur+1); dataOff=iCur+3;
  } else if( b==MP_MAP32 ){
    if(iCur+5>n) return SQLITE_ERROR;
    count=mpRead32(a+iCur+1); dataOff=iCur+5;
  } else {
    /* Not a map — copy verbatim for non-creating ops, error for creating */
    if( mode==MP_EDIT_REPLACE || mode==MP_EDIT_REMOVE ){
      u32 iEnd = mpSkipOne(a,n,iCur);
      if(iEnd) mpBufAppend(out, a+iCur, iEnd-iCur);
      return SQLITE_OK;
    }
    return SQLITE_ERROR;
  }

  newCount = count;
  mpBufInit(&tmp, out->pCtx);
  u32 cur2 = dataOff;

  for( j=0; j<count; j++ ){
    if( cur2>=n ){ mpBufReset(&tmp); return SQLITE_ERROR; }
    /* Extract key string info without copying */
    u8 kb = a[cur2];
    const char *kStr=0; u32 kLen=0;
    if(kb>=0xa0&&kb<=0xbf)        { kLen=kb&0x1f;           kStr=(const char*)(a+cur2+1); }
    else if(kb==MP_STR8 &&cur2+2<=n){ kLen=a[cur2+1];         kStr=(const char*)(a+cur2+2); }
    else if(kb==MP_STR16&&cur2+3<=n){ kLen=mpRead16(a+cur2+1); kStr=(const char*)(a+cur2+3); }
    else if(kb==MP_STR32&&cur2+5<=n){ kLen=mpRead32(a+cur2+1); kStr=(const char*)(a+cur2+5); }

    u32 valOff  = mpSkipOne(a,n,cur2);
    if(!valOff){ mpBufReset(&tmp); return SQLITE_ERROR; }
    u32 pairEnd = mpSkipOne(a,n,valOff);
    if(!pairEnd){ mpBufReset(&tmp); return SQLITE_ERROR; }

    int isMatch = (kStr && (int)kLen==nKey &&
                   memcmp(kStr, zKey, (size_t)nKey)==0);

    if( isMatch ){
      foundKey = 1;
      if( mode==MP_EDIT_INSERT ){
        /* Key exists — INSERT is a no-op, copy verbatim */
        mpBufAppend(&tmp, a+cur2, pairEnd-cur2);
      } else {
        /* Write modified value into sub-buffer so we can check skip */
        MpBuf vbuf; int skip=0;
        mpBufInit(&vbuf, out->pCtx);
        rc = mpEditStep(&vbuf, a,n, valOff, zPath, pi, newBin, nNew, mode, &skip);
        if( rc!=SQLITE_OK ){ mpBufReset(&vbuf); mpBufReset(&tmp); return rc; }
        if( skip ){
          newCount--;             /* REMOVE: drop key + value entirely */
        } else {
          mpBufAppend(&tmp, a+cur2, valOff-cur2); /* key */
          mpBufAppend(&tmp, vbuf.aBuf, vbuf.nUsed); /* new/modified value */
        }
        mpBufReset(&vbuf);
      }
    } else {
      mpBufAppend(&tmp, a+cur2, pairEnd-cur2); /* copy pair verbatim */
    }
    cur2 = pairEnd;
  }

  if( !foundKey ){
    if( mode==MP_EDIT_SET || mode==MP_EDIT_INSERT ){
      /* Only create direct keys; deep creation not supported */
      int pi2=pi; const char *zk2; int nk2; i64 idx2;
      if( mpPathStep(zPath, &pi2, &zk2, &nk2, &idx2) != 0 ){
        /* Remaining sub-path — can't auto-create intermediate nodes */
        mpBufReset(&tmp);
        u32 iEnd=mpSkipOne(a,n,iCur);
        if(iEnd) mpBufAppend(out, a+iCur, iEnd-iCur);
        return SQLITE_OK;
      }
      /* Append new key/value pair */
      u32 kn=(u32)nKey;
      if(kn<=31)       { mpBufAppend1(&tmp,(u8)(MP_FIXSTR_MASK|kn)); }
      else if(kn<=0xff){ u8 h[2]={MP_STR8,(u8)kn}; mpBufAppend(&tmp,h,2); }
      else             { u8 h[3]; h[0]=MP_STR16; mpWrite16(h+1,(u16)kn); mpBufAppend(&tmp,h,3); }
      mpBufAppend(&tmp, (const u8*)zKey, kn);
      mpBufAppend(&tmp, newBin, nNew);
      newCount++;
    } else {
      /* REPLACE/REMOVE on non-existent key — copy map unchanged */
      mpBufReset(&tmp);
      u32 iEnd=mpSkipOne(a,n,iCur);
      if(iEnd) mpBufAppend(out, a+iCur, iEnd-iCur);
      return SQLITE_OK;
    }
  }

  mpEncodeMapHeader(out, newCount);
  mpBufAppend(out, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  return SQLITE_OK;
}

/*
** Rebuild the array at iCur, applying the edit at integer index stepIdx.
*/
static int mpEditArray(
  MpBuf *out,
  const u8 *a, u32 n, u32 iCur,
  i64 stepIdx,
  const char *zPath, int pi,
  const u8 *newBin, u32 nNew,
  int mode
){
  u8 b;
  u32 count, dataOff, j, newCount;
  int foundIt=0, rc=SQLITE_OK;
  MpBuf tmp;

  if( iCur>=n ) return SQLITE_ERROR;
  b = a[iCur];
  if(b>=0x90&&b<=0x9f)       { count=b&0x0f; dataOff=iCur+1; }
  else if(b==MP_ARRAY16){
    if(iCur+3>n) return SQLITE_ERROR;
    count=mpRead16(a+iCur+1); dataOff=iCur+3;
  } else if(b==MP_ARRAY32){
    if(iCur+5>n) return SQLITE_ERROR;
    count=mpRead32(a+iCur+1); dataOff=iCur+5;
  } else {
    if(mode==MP_EDIT_REPLACE || mode==MP_EDIT_REMOVE){
      u32 iEnd=mpSkipOne(a,n,iCur);
      if(iEnd) mpBufAppend(out, a+iCur, iEnd-iCur);
      return SQLITE_OK;
    }
    return SQLITE_ERROR;
  }

  newCount = count;
  mpBufInit(&tmp, out->pCtx);
  u32 cur2 = dataOff;

  for( j=0; j<count; j++ ){
    u32 eEnd = mpSkipOne(a,n,cur2);
    if(!eEnd){ mpBufReset(&tmp); return SQLITE_ERROR; }

    if( (i64)j==stepIdx ){
      foundIt = 1;
      if( mode==MP_EDIT_ARRAY_INS ){
        /* Insert newBin BEFORE element j */
        mpBufAppend(&tmp, newBin, nNew);
        mpBufAppend(&tmp, a+cur2, eEnd-cur2);
        newCount++;
      } else if( mode==MP_EDIT_INSERT ){
        mpBufAppend(&tmp, a+cur2, eEnd-cur2); /* element exists, no-op */
      } else {
        MpBuf ebuf; int skip=0;
        mpBufInit(&ebuf, out->pCtx);
        rc = mpEditStep(&ebuf, a,n, cur2, zPath, pi, newBin, nNew, mode, &skip);
        if(rc!=SQLITE_OK){ mpBufReset(&ebuf); mpBufReset(&tmp); return rc; }
        if(skip){
          newCount--;
        } else {
          mpBufAppend(&tmp, ebuf.aBuf, ebuf.nUsed);
        }
        mpBufReset(&ebuf);
      }
    } else {
      mpBufAppend(&tmp, a+cur2, eEnd-cur2);
    }
    cur2 = eEnd;
  }

  if( !foundIt ){
    if( mode==MP_EDIT_ARRAY_INS ){
      /* Insert at/beyond end → append */
      mpBufAppend(&tmp, newBin, nNew);
      newCount++;
    } else if( (mode==MP_EDIT_SET||mode==MP_EDIT_INSERT)
               && (u64)stepIdx==(u64)count ){
      mpBufAppend(&tmp, newBin, nNew);
      newCount++;
    } else if( mode==MP_EDIT_REPLACE || mode==MP_EDIT_REMOVE ){
      /* Index not found — copy unchanged */
      mpBufReset(&tmp);
      u32 iEnd=mpSkipOne(a,n,iCur);
      if(iEnd) mpBufAppend(out, a+iCur, iEnd-iCur);
      return SQLITE_OK;
    } else {
      mpBufReset(&tmp);
      return SQLITE_NOTFOUND;
    }
  }

  mpEncodeArrayHeader(out, newCount);
  mpBufAppend(out, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  return SQLITE_OK;
}

/*
** Core recursive edit function.
** iCur: offset of current element in (a,n).
** zPath/pi: full path string and current parse position.
** pSkip: set to 1 if this element was removed (parent should drop it).
*/
static int mpEditStep(
  MpBuf *out,
  const u8 *a, u32 n, u32 iCur,
  const char *zPath, int pi,
  const u8 *newBin, u32 nNew,
  int mode,
  int *pSkip
){
  const char *zKey=0; int nKey=0; i64 stepIdx=0;
  int step = mpPathStep(zPath, &pi, &zKey, &nKey, &stepIdx);
  if(pSkip) *pSkip=0;

  if( step==0 ){
    if( mode==MP_EDIT_REMOVE ){
      if(pSkip) *pSkip=1;   /* signal parent to drop this element */
      return SQLITE_OK;
    }
    if( mode==MP_EDIT_ARRAY_INS ) return SQLITE_ERROR;
    if( mode==MP_EDIT_INSERT ){
      /* Element already exists — INSERT is a no-op, copy original */
      u32 iEnd=mpSkipOne(a,n,iCur);
      if(iEnd) mpBufAppend(out, a+iCur, iEnd-iCur);
      return SQLITE_OK;
    }
    mpBufAppend(out, newBin, nNew);  /* SET or REPLACE */
    return SQLITE_OK;
  }
  if( step<0 ) return SQLITE_ERROR;

  if( step=='k' ){
    return mpEditMap(out, a,n,iCur, zKey,nKey, zPath,pi, newBin,nNew, mode);
  } else {
    return mpEditArray(out, a,n,iCur, stepIdx, zPath,pi, newBin,nNew, mode);
  }
}

/*
** Apply a single edit. zPath must start with '$'.
*/
static int mpApplyEdit(
  MpBuf *out,
  const u8 *a, u32 n,
  const char *zPath,
  const u8 *newBin, u32 nNew,
  int mode
){
  if(!zPath || zPath[0]!='$') return SQLITE_ERROR;
  return mpEditStep(out, a,n, 0, zPath, 1, newBin, nNew, mode, 0);
}

/*
** ============================================================
** Fast path for msgpack_set() with multiple top-level-key edits.
**
** The generic driver below applies each (path,value) pair with a full blob
** rebuild, which is O(nPairs * mapSize) per call. When every path is a simple
** top-level key ("$.<key>") — the dominant case for record/property storage —
** all edits are applied in a SINGLE rebuild pass, O(mapSize + nPairs). This
** keeps msgpack_set() competitive with jsonb_set()/json_set() on wide records.
** ============================================================
*/

/* One pending "$.<key> = value" edit for the batch fast path. */
typedef struct MpKeyEdit {
  const char *zKey;   /* top-level key bytes (points into the path text) */
  u32         nKey;
  const u8   *val;    /* encoded msgpack value (points into value scratch) */
  u32         nVal;
  u32         valOff; /* value offset in scratch buffer (resolved to val later) */
  int         used;   /* set once matched against an existing map key */
} MpKeyEdit;

/* FNV-1a hash over key bytes. */
static u32 mpKeyHash(const char *z, u32 n){
  u32 h = 2166136261u, i;
  for( i=0; i<n; i++ ){ h ^= (u8)z[i]; h *= 16777619u; }
  return h;
}

/* Find edit index for key z/nz in the open-addressing table, or -1. */
static int mpHashFind(const int *aH, u32 mask, const MpKeyEdit *edits,
                      const char *z, u32 nz){
  u32 pos = mpKeyHash(z,nz) & mask;
  for(;;){
    int e = aH[pos];
    if( e<0 ) return -1;
    if( edits[e].nKey==nz && memcmp(edits[e].zKey,z,nz)==0 ) return e;
    pos = (pos+1) & mask;
  }
}
static void mpHashInsert(int *aH, u32 mask, const MpKeyEdit *edits, int idx){
  u32 pos = mpKeyHash(edits[idx].zKey, edits[idx].nKey) & mask;
  while( aH[pos]>=0 ) pos = (pos+1) & mask;
  aH[pos] = idx;
}

/*
** True if zPath is exactly "$.<key>" (single top-level string key, no deeper
** steps). On success returns 1 and sets pKey/pnKey to the key bytes.
*/
static int mpPathIsSimpleKey(const char *zPath, const char **pKey, u32 *pnKey){
  int pi = 1, step;
  const char *zKey = 0; int nKey = 0; i64 idx = 0;
  if( !zPath || zPath[0]!='$' ) return 0;
  step = mpPathStep(zPath, &pi, &zKey, &nKey, &idx);
  if( step!='k' || nKey<=0 ) return 0;
  if( mpPathStep(zPath, &pi, &zKey, &nKey, &idx) != 0 ) return 0; /* must be end */
  *pKey = zKey; *pnKey = (u32)nKey;
  return 1;
}

static int mpIsTopLevelMap(const u8 *a, u32 n){
  u8 b;
  if( n<1 ) return 0;
  b = a[0];
  return (b>=0x80 && b<=0x8f) || b==MP_MAP16 || b==MP_MAP32;
}

/*
** Apply all `edits` (unique top-level keys) to the map in (a,n) in one pass,
** writing the rebuilt map into out. Existing keys are replaced in place;
** absent keys are appended in first-appearance order. Returns SQLITE_OK, or a
** non-OK code to signal the caller to fall back to the generic per-edit path.
*/
static int mpEditMapBatch(
  MpBuf *out, const u8 *a, u32 n,
  MpKeyEdit *edits, int nEdit,
  const int *aH, u32 mask
){
  u8 b = a[0];
  u32 count, dataOff, j, cur2, newCount, appended = 0;
  int i;
  MpBuf tmp;

  if( b>=0x80 && b<=0x8f ){ count=b&0x0f; dataOff=1; }
  else if( b==MP_MAP16 ){ if(3>n) return SQLITE_ERROR; count=mpRead16(a+1); dataOff=3; }
  else if( b==MP_MAP32 ){ if(5>n) return SQLITE_ERROR; count=mpRead32(a+1); dataOff=5; }
  else return SQLITE_ERROR;

  mpBufInit(&tmp, out->pCtx);
  cur2 = dataOff;
  for( j=0; j<count; j++ ){
    u8 kb; const char *kStr=0; u32 kLen=0;
    u32 valOff, pairEnd; int ei;
    if( cur2>=n ){ mpBufReset(&tmp); return SQLITE_ERROR; }
    kb = a[cur2];
    if( kb>=0xa0 && kb<=0xbf )         { kLen=kb&0x1f;            kStr=(const char*)(a+cur2+1); }
    else if( kb==MP_STR8 && cur2+2<=n ){ kLen=a[cur2+1];          kStr=(const char*)(a+cur2+2); }
    else if( kb==MP_STR16&& cur2+3<=n ){ kLen=mpRead16(a+cur2+1); kStr=(const char*)(a+cur2+3); }
    else if( kb==MP_STR32&& cur2+5<=n ){ kLen=mpRead32(a+cur2+1); kStr=(const char*)(a+cur2+5); }
    valOff  = mpSkipOne(a,n,cur2);   if(!valOff){ mpBufReset(&tmp); return SQLITE_ERROR; }
    pairEnd = mpSkipOne(a,n,valOff); if(!pairEnd){ mpBufReset(&tmp); return SQLITE_ERROR; }

    ei = kStr ? mpHashFind(aH, mask, edits, kStr, kLen) : -1;
    if( ei>=0 ){
      mpBufAppend(&tmp, a+cur2, valOff-cur2);           /* original key bytes */
      mpBufAppend(&tmp, edits[ei].val, edits[ei].nVal); /* new value */
      edits[ei].used = 1;
    } else {
      mpBufAppend(&tmp, a+cur2, pairEnd-cur2);          /* copy pair verbatim */
    }
    cur2 = pairEnd;
  }

  /* Append edits whose key was absent, in first-appearance order. */
  for( i=0; i<nEdit; i++ ){
    u32 kn = edits[i].nKey;
    if( edits[i].used ) continue;
    if( kn<=31 )        { mpBufAppend1(&tmp,(u8)(MP_FIXSTR_MASK|kn)); }
    else if( kn<=0xff ) { u8 h[2]={MP_STR8,(u8)kn}; mpBufAppend(&tmp,h,2); }
    else                { u8 h[3]; h[0]=MP_STR16; mpWrite16(h+1,(u16)kn); mpBufAppend(&tmp,h,3); }
    mpBufAppend(&tmp, (const u8*)edits[i].zKey, kn);
    mpBufAppend(&tmp, edits[i].val, edits[i].nVal);
    appended++;
  }

  if( tmp.bErr ){ mpBufReset(&tmp); return SQLITE_NOMEM; }
  newCount = count + appended;
  mpEncodeMapHeader(out, newCount);
  mpBufAppend(out, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  return out->bErr ? SQLITE_NOMEM : SQLITE_OK;
}

/*
** Drop every top-level key present in the `keys` set from the map in (a,n) in a
** single pass (all occurrences of a listed key are removed). Returns SQLITE_OK,
** or a non-OK code to signal the caller to fall back to the generic path.
** Only the zKey/nKey fields of `keys` are used.
*/
static int mpRemoveMapBatch(
  MpBuf *out, const u8 *a, u32 n,
  const MpKeyEdit *keys, const int *aH, u32 mask
){
  u8 b = a[0];
  u32 count, dataOff, j, cur2, newCount;
  MpBuf tmp;

  if( b>=0x80 && b<=0x8f ){ count=b&0x0f; dataOff=1; }
  else if( b==MP_MAP16 ){ if(3>n) return SQLITE_ERROR; count=mpRead16(a+1); dataOff=3; }
  else if( b==MP_MAP32 ){ if(5>n) return SQLITE_ERROR; count=mpRead32(a+1); dataOff=5; }
  else return SQLITE_ERROR;

  newCount = count;
  mpBufInit(&tmp, out->pCtx);
  cur2 = dataOff;
  for( j=0; j<count; j++ ){
    u8 kb; const char *kStr=0; u32 kLen=0;
    u32 valOff, pairEnd; int ei;
    if( cur2>=n ){ mpBufReset(&tmp); return SQLITE_ERROR; }
    kb = a[cur2];
    if( kb>=0xa0 && kb<=0xbf )         { kLen=kb&0x1f;            kStr=(const char*)(a+cur2+1); }
    else if( kb==MP_STR8 && cur2+2<=n ){ kLen=a[cur2+1];          kStr=(const char*)(a+cur2+2); }
    else if( kb==MP_STR16&& cur2+3<=n ){ kLen=mpRead16(a+cur2+1); kStr=(const char*)(a+cur2+3); }
    else if( kb==MP_STR32&& cur2+5<=n ){ kLen=mpRead32(a+cur2+1); kStr=(const char*)(a+cur2+5); }
    valOff  = mpSkipOne(a,n,cur2);   if(!valOff){ mpBufReset(&tmp); return SQLITE_ERROR; }
    pairEnd = mpSkipOne(a,n,valOff); if(!pairEnd){ mpBufReset(&tmp); return SQLITE_ERROR; }

    ei = kStr ? mpHashFind(aH, mask, keys, kStr, kLen) : -1;
    if( ei>=0 ) newCount--;                            /* drop this pair */
    else        mpBufAppend(&tmp, a+cur2, pairEnd-cur2); /* keep verbatim */
    cur2 = pairEnd;
  }

  if( tmp.bErr ){ mpBufReset(&tmp); return SQLITE_NOMEM; }
  mpEncodeMapHeader(out, newCount);
  mpBufAppend(out, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  return out->bErr ? SQLITE_NOMEM : SQLITE_OK;
}

/* ---- Common driver for set/insert/replace/array_insert ---- */
static void msgpackEditFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv, int mode
){
  const u8 *a; u32 n;
  int i;
  if( argc<3 || (argc%2)==0 ){
    sqlite3_result_error(ctx,
      "msgpack edit functions require mp, path, val [, path, val ...]", -1);
    return;
  }
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_null(ctx); return;
  }
  a=(const u8*)sqlite3_value_blob(argv[0]);
  n=(u32)sqlite3_value_bytes(argv[0]);

  /* ---------- Fast path: msgpack_set() with only simple top-level keys ----------
  ** Applies every "$.<key> = value" pair in a single rebuild instead of one
  ** full-blob rebuild per pair: O(mapSize + nPairs) vs O(nPairs * mapSize).
  ** Any structural surprise falls through to the generic path below.          */
  if( mode==MP_EDIT_SET && mpIsTopLevelMap(a,n) ){
    int nPairs = (argc-1)/2;
    int allSimple = 1, k;
    for( k=1; k<argc-1; k+=2 ){
      const char *zk; u32 nk;
      if( !mpPathIsSimpleKey((const char*)sqlite3_value_text(argv[k]), &zk, &nk) ){
        allSimple = 0; break;
      }
    }
    if( allSimple ){
      MpKeyEdit editsStack[32];   /* avoid heap alloc for the common small case */
      int hashStack[64];
      MpKeyEdit *edits;
      int *aH, nEdit = 0, ok = 1, heapEdits = 0, heapHash = 0;
      u32 hsize = 16;
      while( hsize < (u32)nPairs*2 ) hsize <<= 1;
      if( nPairs <= 32 ) edits = editsStack;
      else { edits = (MpKeyEdit*)sqlite3_malloc((int)(sizeof(MpKeyEdit)*nPairs)); heapEdits = 1; }
      if( hsize <= 64 ) aH = hashStack;
      else { aH = (int*)sqlite3_malloc((int)(sizeof(int)*hsize)); heapHash = 1; }
      if( edits && aH ){
        MpBuf valStore;
        u32 hi;
        for( hi=0; hi<hsize; hi++ ) aH[hi] = -1;
        mpBufInit(&valStore, ctx);
        for( k=1; k<argc-1; k+=2 ){
          const char *zKey; u32 nKey, vstart, vlen; int ei;
          mpPathIsSimpleKey((const char*)sqlite3_value_text(argv[k]), &zKey, &nKey);
          vstart = valStore.nUsed;
          mpEncodeSqlValue(&valStore, argv[k+1]);
          if( valStore.bErr ){ ok = 0; break; }
          vlen = valStore.nUsed - vstart;
          ei = mpHashFind(aH, hsize-1, edits, zKey, nKey);
          if( ei>=0 ){
            edits[ei].valOff = vstart; edits[ei].nVal = vlen; /* last write wins */
          } else {
            edits[nEdit].zKey = zKey; edits[nEdit].nKey = nKey;
            edits[nEdit].valOff = vstart; edits[nEdit].nVal = vlen; edits[nEdit].used = 0;
            mpHashInsert(aH, hsize-1, edits, nEdit);
            nEdit++;
          }
        }
        if( ok ){
          MpBuf outBuf;
          int rc, e2;
          for( e2=0; e2<nEdit; e2++ ) edits[e2].val = valStore.aBuf + edits[e2].valOff;
          mpBufInit(&outBuf, ctx);
          rc = mpEditMapBatch(&outBuf, a, n, edits, nEdit, aH, hsize-1);
          if( rc==SQLITE_OK && !outBuf.bErr ){
            if( heapEdits ) sqlite3_free(edits);
            if( heapHash ) sqlite3_free(aH);
            mpBufReset(&valStore);
            mpReturnBuf(ctx, &outBuf);
            return;
          }
          mpBufReset(&outBuf);       /* fall through to generic path */
        }
        mpBufReset(&valStore);
        if( !ok ){
          if( heapEdits ) sqlite3_free(edits);
          if( heapHash ) sqlite3_free(aH);
          return;                    /* value-encode error already reported */
        }
      }
      if( heapEdits ) sqlite3_free(edits);
      if( heapHash ) sqlite3_free(aH);
    }
  }

  /* Fast path: single edit reads directly from (a, n) with zero intermediate copy */
  if( argc == 3 ){
    const char *zPath = (const char*)sqlite3_value_text(argv[1]);
    MpBuf valBuf; mpBufInit(&valBuf, ctx);
    mpEncodeSqlValue(&valBuf, argv[2]);
    if( valBuf.bErr ){ mpBufReset(&valBuf); return; }
    MpBuf outBuf; mpBufInit(&outBuf, ctx);
    mpApplyEdit(&outBuf, a, n, zPath, valBuf.aBuf, valBuf.nUsed, mode);
    mpBufReset(&valBuf);
    mpReturnBuf(ctx, &outBuf);
    return;
  }

  /* Chain edits; cur starts as a copy of the input blob */
  u8 *cur=(u8*)sqlite3_malloc(n>0?n:1);
  if(!cur){ sqlite3_result_error_nomem(ctx); return; }
  if(n) memcpy(cur,a,n);
  u32 nCur=n;

  /* Reuse a single valBuf across iterations to amortize MpBuf init overhead */
  MpBuf valBuf; mpBufInit(&valBuf,ctx);
  for( i=1; i<argc-1; i+=2 ){
    const char *zPath=(const char*)sqlite3_value_text(argv[i]);

    /* Encode new value (reuse valBuf) */
    valBuf.nUsed = 0;
    valBuf.bErr = 0;
    mpEncodeSqlValue(&valBuf, argv[i+1]);
    if(valBuf.bErr){ sqlite3_free(cur); mpBufReset(&valBuf); return; }

    MpBuf outBuf; mpBufInit(&outBuf,ctx);
    mpApplyEdit(&outBuf, cur,nCur, zPath, valBuf.aBuf,valBuf.nUsed, mode);

    u32 nOut; u8 *outData=mpBufFinish(&outBuf,&nOut);
    sqlite3_free(cur);
    if(!outData){ mpBufReset(&valBuf); return; }
    cur=outData; nCur=nOut;
  }
  mpBufReset(&valBuf);
  sqlite3_result_blob(ctx, cur, (int)nCur, sqlite3_free);
}

/* ---- Remove: takes mp + one or more paths (no values) ---- */
static void msgpackRemoveFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a; u32 n;
  int i;
  if(argc<2){
    sqlite3_result_error(ctx,"msgpack_remove requires mp and at least one path",-1);
    return;
  }
  if(sqlite3_value_type(argv[0])!=SQLITE_BLOB){
    sqlite3_result_null(ctx); return;
  }
  a=(const u8*)sqlite3_value_blob(argv[0]);
  n=(u32)sqlite3_value_bytes(argv[0]);

  /* ---------- Fast path: remove only simple top-level keys in one pass ----------
  ** Drops all requested "$.<key>" keys in a single rebuild instead of one
  ** full-blob rebuild per path: O(mapSize + nPaths) vs O(nPaths * mapSize).    */
  if( mpIsTopLevelMap(a,n) ){
    int nPaths = argc-1, allSimple = 1, k;
    for( k=1; k<argc; k++ ){
      const char *zk; u32 nk;
      if( !mpPathIsSimpleKey((const char*)sqlite3_value_text(argv[k]), &zk, &nk) ){
        allSimple = 0; break;
      }
    }
    if( allSimple ){
      MpKeyEdit keysStack[32];
      int hashStack[64];
      MpKeyEdit *keys;
      int *aH, nKeys = 0, heapKeys = 0, heapHash = 0;
      u32 hsize = 16;
      while( hsize < (u32)nPaths*2 ) hsize <<= 1;
      if( nPaths <= 32 ) keys = keysStack;
      else { keys = (MpKeyEdit*)sqlite3_malloc((int)(sizeof(MpKeyEdit)*nPaths)); heapKeys = 1; }
      if( hsize <= 64 ) aH = hashStack;
      else { aH = (int*)sqlite3_malloc((int)(sizeof(int)*hsize)); heapHash = 1; }
      if( keys && aH ){
        MpBuf outBuf;
        u32 hi;
        int rc;
        for( hi=0; hi<hsize; hi++ ) aH[hi] = -1;
        for( k=1; k<argc; k++ ){
          const char *zKey; u32 nKey;
          mpPathIsSimpleKey((const char*)sqlite3_value_text(argv[k]), &zKey, &nKey);
          if( mpHashFind(aH, hsize-1, keys, zKey, nKey) < 0 ){
            keys[nKeys].zKey = zKey; keys[nKeys].nKey = nKey;
            mpHashInsert(aH, hsize-1, keys, nKeys);
            nKeys++;
          }
        }
        mpBufInit(&outBuf, ctx);
        rc = mpRemoveMapBatch(&outBuf, a, n, keys, aH, hsize-1);
        if( rc==SQLITE_OK && !outBuf.bErr ){
          if( heapKeys ) sqlite3_free(keys);
          if( heapHash ) sqlite3_free(aH);
          mpReturnBuf(ctx, &outBuf);
          return;
        }
        mpBufReset(&outBuf);       /* fall through to generic path */
      }
      if( heapKeys ) sqlite3_free(keys);
      if( heapHash ) sqlite3_free(aH);
    }
  }

  /* Fast path: single removal reads directly from (a, n) with zero intermediate copy */
  if( argc == 2 ){
    const char *zPath = (const char*)sqlite3_value_text(argv[1]);
    MpBuf outBuf; mpBufInit(&outBuf, ctx);
    mpApplyEdit(&outBuf, a, n, zPath, 0, 0, MP_EDIT_REMOVE);
    mpReturnBuf(ctx, &outBuf);
    return;
  }

  u8 *cur=(u8*)sqlite3_malloc(n>0?n:1);
  if(!cur){ sqlite3_result_error_nomem(ctx); return; }
  if(n) memcpy(cur,a,n);
  u32 nCur=n;

  for( i=1; i<argc; i++ ){
    const char *zPath=(const char*)sqlite3_value_text(argv[i]);
    MpBuf outBuf; mpBufInit(&outBuf,ctx);
    mpApplyEdit(&outBuf, cur,nCur, zPath, 0,0, MP_EDIT_REMOVE);
    u32 nOut; u8 *outData=mpBufFinish(&outBuf,&nOut);
    sqlite3_free(cur);
    if(!outData) return;
    cur=outData; nCur=nOut;
  }
  sqlite3_result_blob(ctx, cur, (int)nCur, sqlite3_free);
}

/* ---- RFC-7386 merge-patch ---- */
static int mpMergePatch(
  MpBuf *out,
  const u8 *a, u32 n,  u32 ia,   /* target element */
  const u8 *p, u32 np, u32 ip,   /* patch element */
  int depth
);

/* Pre-scanned patch key entry for O(n+m) merge-patch */
typedef struct MpPatchEntry {
  const char *zKey; u32 nKey;
  u32 keyOff, valOff, pairEnd;
  int matched;  /* set to 1 when target already processed this key */
} MpPatchEntry;

static int mpMergePatch(
  MpBuf *out,
  const u8 *a, u32 n,  u32 ia,
  const u8 *p, u32 np, u32 ip,
  int depth
){
  if(ip>=np) return SQLITE_ERROR;
  if(depth>MP_MAX_DEPTH) return SQLITE_ERROR;
  u8 pb = p[ip];

  /* If patch is nil → result is nil */
  if(pb==MP_NIL){ mpBufAppend1(out,MP_NIL); return SQLITE_OK; }

  /* If patch is not a map → return patch as-is */
  int pIsMap = (pb>=0x80&&pb<=0x8f)||pb==MP_MAP16||pb==MP_MAP32;
  if(!pIsMap){
    u32 pEnd=mpSkipOne(p,np,ip);
    if(pEnd) mpBufAppend(out, p+ip, pEnd-ip);
    return SQLITE_OK;
  }

  /* Patch is a map; target may or may not be a map */
  u8 ab = (ia<n)?a[ia]:0;
  int aIsMap = (ab>=0x80&&ab<=0x8f)||ab==MP_MAP16||ab==MP_MAP32;

  u32 pCount,pDataOff;
  if(pb>=0x80&&pb<=0x8f)     { pCount=pb&0x0f;           pDataOff=ip+1; }
  else if(pb==MP_MAP16){
    if(ip+3>np) return SQLITE_ERROR;
    pCount=mpRead16(p+ip+1);  pDataOff=ip+3;
  } else {
    if(ip+5>np) return SQLITE_ERROR;
    pCount=mpRead32(p+ip+1);  pDataOff=ip+5;
  }

  /* Every map pair needs at least 2 bytes (>=1-byte key + >=1-byte value), so a
  ** valid map cannot declare more than (np-pDataOff)/2 pairs.  Reject counts
  ** that cannot fit in the remaining buffer.  Besides rejecting malformed or
  ** truncated input early, this bounds pCount so the index allocations below
  ** cannot overflow.  (pDataOff<=np is guaranteed above.) */
  if( pCount > (np - pDataOff)/2 ) return SQLITE_ERROR;

  u32 aCount=0, aDataOff=0;
  if(aIsMap){
    if(ab>=0x80&&ab<=0x8f)    { aCount=ab&0x0f;           aDataOff=ia+1; }
    else if(ab==MP_MAP16){
      if(ia+3>n){ aIsMap=0; }
      else { aCount=mpRead16(a+ia+1);  aDataOff=ia+3; }
    } else {
      if(ia+5>n){ aIsMap=0; }
      else { aCount=mpRead32(a+ia+1);  aDataOff=ia+5; }
    }
  }

  /* Pre-scan patch keys into an index to avoid repeated parsing */
  MpPatchEntry pStack[16];
  MpPatchEntry *pIdx = pStack;
  if( pCount > 16 ){
    pIdx = (MpPatchEntry*)sqlite3_malloc64((sqlite3_uint64)pCount * sizeof(MpPatchEntry));
    if( !pIdx ) return SQLITE_NOMEM;
  }
  { u32 k, pc2 = pDataOff;
    for( k=0; k<pCount; k++ ){
      if(pc2>=np){ if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_ERROR; }
      u8 pkb=p[pc2];
      pIdx[k].zKey=0; pIdx[k].nKey=0; pIdx[k].keyOff=pc2; pIdx[k].matched=0;
      if(pkb>=0xa0&&pkb<=0xbf)         {pIdx[k].nKey=pkb&0x1f;           pIdx[k].zKey=(const char*)(p+pc2+1);}
      else if(pkb==MP_STR8 &&pc2+2<=np){pIdx[k].nKey=p[pc2+1];           pIdx[k].zKey=(const char*)(p+pc2+2);}
      else if(pkb==MP_STR16&&pc2+3<=np){pIdx[k].nKey=mpRead16(p+pc2+1);  pIdx[k].zKey=(const char*)(p+pc2+3);}
      else if(pkb==MP_STR32&&pc2+5<=np){pIdx[k].nKey=mpRead32(p+pc2+1);  pIdx[k].zKey=(const char*)(p+pc2+5);}
      pIdx[k].valOff=mpSkipOne(p,np,pc2);
      if(!pIdx[k].valOff){ if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_ERROR; }
      pIdx[k].pairEnd=mpSkipOne(p,np,pIdx[k].valOff);
      if(!pIdx[k].pairEnd){ if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_ERROR; }
      pc2=pIdx[k].pairEnd;
    }
  }

  MpBuf tmp; mpBufInit(&tmp,out->pCtx);
  u32 newCount=0;

  /* Hash of patch keys (first occurrence wins) so each target key is matched in
  ** O(1), making the merge O(target + patch) instead of O(target * patch). */
  int  phStackArr[64];
  int *phash = phStackArr;
  u32  phmask, phSize = 16;
  int  phHeap = 0;
  while( phSize < pCount*2 ) phSize <<= 1;
  if( phSize > 64 ){
    phash = (int*)sqlite3_malloc64((sqlite3_uint64)sizeof(int)*phSize);
    if( !phash ){ mpBufReset(&tmp); if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_NOMEM; }
    phHeap = 1;
  }
  phmask = phSize - 1;
  { u32 hi, kk;
    for( hi=0; hi<phSize; hi++ ) phash[hi] = -1;
    for( kk=0; kk<pCount; kk++ ){
      u32 pos;
      if( !pIdx[kk].zKey ) continue;                 /* non-string key: skip */
      pos = mpKeyHash(pIdx[kk].zKey, pIdx[kk].nKey) & phmask;
      for(;;){
        int e = phash[pos];
        if( e<0 ){ phash[pos]=(int)kk; break; }
        if( pIdx[e].nKey==pIdx[kk].nKey &&
            memcmp(pIdx[e].zKey,pIdx[kk].zKey,pIdx[kk].nKey)==0 ) break; /* keep first */
        pos = (pos+1) & phmask;
      }
    }
  }

  /* Phase 1: iterate target pairs. For each:
  **   - If the key is nil-valued in patch → drop it
  **   - If the key is in patch with non-nil value → merge recursively
  **   - Otherwise → copy verbatim */
  u32 ac=aDataOff;
  for(u32 j=0; j<aCount; j++){
    if(ac>=n){ mpBufReset(&tmp); if(phHeap) sqlite3_free(phash); if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_ERROR; }
    u8 kb=a[ac];
    const char *kStr=0; u32 kLen=0;
    if(kb>=0xa0&&kb<=0xbf)        {kLen=kb&0x1f;           kStr=(const char*)(a+ac+1);}
    else if(kb==MP_STR8 &&ac+2<=n){kLen=a[ac+1];           kStr=(const char*)(a+ac+2);}
    else if(kb==MP_STR16&&ac+3<=n){kLen=mpRead16(a+ac+1);  kStr=(const char*)(a+ac+3);}
    else if(kb==MP_STR32&&ac+5<=n){kLen=mpRead32(a+ac+1);  kStr=(const char*)(a+ac+5);}

    u32 aValOff=mpSkipOne(a,n,ac);
    if(!aValOff){mpBufReset(&tmp); if(phHeap) sqlite3_free(phash); if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_ERROR;}
    u32 aPairEnd=mpSkipOne(a,n,aValOff);
    if(!aPairEnd){mpBufReset(&tmp); if(phHeap) sqlite3_free(phash); if(pIdx!=pStack) sqlite3_free(pIdx); return SQLITE_ERROR;}

    /* Find this key in the patch via the pre-built hash */
    int foundInPatch=0, patchIsNil=0;
    u32 pMatchVal=0;
    if( kStr ){
      u32 pos = mpKeyHash(kStr,kLen) & phmask;
      for(;;){
        int e = phash[pos];
        if( e<0 ) break;
        if( pIdx[e].zKey && pIdx[e].nKey==kLen &&
            memcmp(pIdx[e].zKey,kStr,kLen)==0 ){
          foundInPatch=1; pMatchVal=pIdx[e].valOff;
          patchIsNil=(pIdx[e].valOff<np && p[pIdx[e].valOff]==MP_NIL);
          pIdx[e].matched=1;
          break;
        }
        pos=(pos+1)&phmask;
      }
    }

    if(foundInPatch && patchIsNil){
      /* Drop this pair */
    } else if(foundInPatch){
      MpBuf mb; mpBufInit(&mb,out->pCtx);
      int mrc=mpMergePatch(&mb, a,n,aValOff, p,np,pMatchVal, depth+1);
      if(mrc==SQLITE_OK){
        mpBufAppend(&tmp, a+ac, aValOff-ac); /* key */
        mpBufAppend(&tmp, mb.aBuf, mb.nUsed); /* merged val */
        newCount++;
      }
      mpBufReset(&mb);
    } else {
      mpBufAppend(&tmp, a+ac, aPairEnd-ac);
      newCount++;
    }
    ac=aPairEnd;
  }
  if(phHeap) sqlite3_free(phash);

  /* Phase 2: add patch pairs not already matched in target (O(pCount)) */
  for(u32 k=0; k<pCount; k++){
    if(!pIdx[k].matched && pIdx[k].valOff<np && p[pIdx[k].valOff]!=MP_NIL){
      mpBufAppend(&tmp, p+pIdx[k].keyOff, pIdx[k].pairEnd-pIdx[k].keyOff);
      newCount++;
    }
  }
  if(pIdx!=pStack) sqlite3_free(pIdx);

  mpEncodeMapHeader(out, newCount);
  mpBufAppend(out, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  return SQLITE_OK;
}

/*
** mpStripNulls — recursively rebuild a msgpack value, dropping any map key
** whose value is MP_NIL.  Recurses into nested maps and into maps/arrays
** nested inside arrays; array elements themselves are never dropped (only
** map keys), so array length/order is always preserved.  Scalars pass
** through unchanged.
*/
static int mpStripNulls(
  MpBuf *out,
  const u8 *a, u32 n, u32 i,
  int depth
){
  if(i>=n) return SQLITE_ERROR;
  if(depth>MP_MAX_DEPTH) return SQLITE_ERROR;
  u8 b = a[i];
  int isMap   = (b>=0x80&&b<=0x8f)||b==MP_MAP16||b==MP_MAP32;
  int isArray = (b>=0x90&&b<=0x9f)||b==MP_ARRAY16||b==MP_ARRAY32;

  if(isMap){
    u32 count, dataOff;
    if(b>=0x80&&b<=0x8f)  { count=b&0x0f;          dataOff=i+1; }
    else if(b==MP_MAP16)  {
      if(i+3>n) return SQLITE_ERROR;
      count=mpRead16(a+i+1);  dataOff=i+3;
    } else {
      if(i+5>n) return SQLITE_ERROR;
      count=mpRead32(a+i+1);  dataOff=i+5;
    }
    /* Every pair needs >=2 bytes (>=1-byte key + >=1-byte value); reject a
    ** declared count that cannot fit in the remaining buffer before doing
    ** any work (guards against malformed/adversarial input). */
    if(count > (n-dataOff)/2) return SQLITE_ERROR;

    MpBuf tmp; mpBufInit(&tmp, out->pCtx);
    u32 newCount=0, c=dataOff;
    for(u32 k=0; k<count; k++){
      if(c>=n){ mpBufReset(&tmp); return SQLITE_ERROR; }
      u32 valOff = mpSkipOne(a,n,c);
      if(!valOff){ mpBufReset(&tmp); return SQLITE_ERROR; }
      u32 pairEnd = mpSkipOne(a,n,valOff);
      if(!pairEnd){ mpBufReset(&tmp); return SQLITE_ERROR; }

      if(a[valOff]!=MP_NIL){
        MpBuf mb; mpBufInit(&mb,out->pCtx);
        int rc = mpStripNulls(&mb, a,n,valOff, depth+1);
        if(rc!=SQLITE_OK){ mpBufReset(&mb); mpBufReset(&tmp); return rc; }
        mpBufAppend(&tmp, a+c, valOff-c);      /* key, verbatim */
        mpBufAppend(&tmp, mb.aBuf, mb.nUsed);  /* stripped value */
        mpBufReset(&mb);
        newCount++;
      }
      c = pairEnd;
    }
    if( tmp.bErr ){ mpBufReset(&tmp); return SQLITE_NOMEM; }
    mpEncodeMapHeader(out, newCount);
    mpBufAppend(out, tmp.aBuf, tmp.nUsed);
    mpBufReset(&tmp);
    return out->bErr ? SQLITE_NOMEM : SQLITE_OK;

  } else if(isArray){
    u32 count, dataOff;
    if(b>=0x90&&b<=0x9f)   { count=b&0x0f;          dataOff=i+1; }
    else if(b==MP_ARRAY16) {
      if(i+3>n) return SQLITE_ERROR;
      count=mpRead16(a+i+1);  dataOff=i+3;
    } else {
      if(i+5>n) return SQLITE_ERROR;
      count=mpRead32(a+i+1);  dataOff=i+5;
    }
    /* Every element needs >=1 byte. */
    if(count > n-dataOff) return SQLITE_ERROR;

    /* Element count is unchanged (array elements are never dropped), so the
    ** header can be written immediately and every element recursed straight
    ** into out; on error the caller discards the whole buffer. */
    mpEncodeArrayHeader(out, count);
    u32 c=dataOff;
    for(u32 k=0; k<count; k++){
      if(c>=n) return SQLITE_ERROR;
      int rc = mpStripNulls(out, a,n,c, depth+1);
      if(rc!=SQLITE_OK) return rc;
      u32 next = mpSkipOne(a,n,c);
      if(!next) return SQLITE_ERROR;
      c = next;
    }
    return out->bErr ? SQLITE_NOMEM : SQLITE_OK;

  } else {
    u32 end = mpSkipOne(a,n,i);
    if(!end) return SQLITE_ERROR;
    mpBufAppend(out, a+i, end-i);
    return out->bErr ? SQLITE_NOMEM : SQLITE_OK;
  }
}

/* ---- SQL wrapper functions ---- */
static void msgpackSetFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){ msgpackEditFunc(ctx, argc, argv, MP_EDIT_SET); }

static void msgpackInsertFunc2(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){ msgpackEditFunc(ctx, argc, argv, MP_EDIT_INSERT); }

static void msgpackReplaceFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){ msgpackEditFunc(ctx, argc, argv, MP_EDIT_REPLACE); }

static void msgpackArrayInsertFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){ msgpackEditFunc(ctx, argc, argv, MP_EDIT_ARRAY_INS); }

static void msgpackPatchFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a, *p; u32 n, np;
  (void)argc;
  if(sqlite3_value_type(argv[0])!=SQLITE_BLOB ||
     sqlite3_value_type(argv[1])!=SQLITE_BLOB){
    sqlite3_result_null(ctx); return;
  }
  a=(const u8*)sqlite3_value_blob(argv[0]); n=(u32)sqlite3_value_bytes(argv[0]);
  p=(const u8*)sqlite3_value_blob(argv[1]); np=(u32)sqlite3_value_bytes(argv[1]);
  MpBuf out; mpBufInit(&out,ctx);
  int rc=mpMergePatch(&out, a,n,0, p,np,0, 0);
  if(rc==SQLITE_OK){
    mpReturnBuf(ctx, &out);
  } else {
    mpBufReset(&out);
    sqlite3_result_error(ctx,"msgpack_patch error",-1);
  }
}

/*
** msgpack_strip_nulls(blob) → BLOB
** Recursively remove map keys whose value is nil, shrinking the encoded
** size.  Array elements (including nil ones) are always preserved so
** ordering/indices never change.  NULL → NULL; malformed msgpack → error.
*/
static void msgpackStripNullsFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a; u32 n;
  (void)argc;
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_strip_nulls() requires a BLOB argument", -1); return;
  }
  a=(const u8*)sqlite3_value_blob(argv[0]); n=(u32)sqlite3_value_bytes(argv[0]);
  if(n==0){ sqlite3_result_error(ctx, "invalid msgpack data", -1); return; }
  MpBuf out; mpBufInit(&out,ctx);
  int rc=mpStripNulls(&out, a,n,0, 0);
  if(rc==SQLITE_OK){
    mpReturnBuf(ctx, &out);
  } else if(rc==SQLITE_NOMEM){
    mpBufReset(&out);
    sqlite3_result_error_nomem(ctx);
  } else {
    mpBufReset(&out);
    sqlite3_result_error(ctx,"invalid msgpack data",-1);
  }
}



/*
** msgpack(value) → BLOB
** Validate an existing msgpack BLOB and return it.  NULL → NULL.
*/
static void msgpackFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *a;
  u32 n;
  (void)argc;
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack() requires a BLOB argument", -1); return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  if( !mpIsValid(a, n) ){
    sqlite3_result_error(ctx, "invalid msgpack data", -1); return;
  }
  sqlite3_result_blob(ctx, a, (int)n, SQLITE_TRANSIENT);
}

/*
** msgpack_array(v1, v2, ...) → BLOB
** Build a msgpack array from the given SQL values.
*/
static void msgpackArrayFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  MpBuf buf;
  int i;
  mpBufInit(&buf, ctx);
  mpEncodeArrayHeader(&buf, (u32)argc);
  for( i=0; i<argc; i++ ) mpEncodeSqlValue(&buf, argv[i]);
  mpReturnBuf(ctx, &buf);
}

/*
** msgpack_object(k1, v1, k2, v2, ...) → BLOB
** Build a msgpack map from the given key/value pairs.
** Error if odd number of arguments.
*/
static void msgpackObjectFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  MpBuf buf;
  int i;
  if( argc % 2 != 0 ){
    sqlite3_result_error(ctx,
      "msgpack_object() requires an even number of arguments", -1);
    return;
  }
  mpBufInit(&buf, ctx);
  mpEncodeMapHeader(&buf, (u32)(argc/2));
  for( i=0; i<argc; i++ ) mpEncodeSqlValue(&buf, argv[i]);
  mpReturnBuf(ctx, &buf);
}

/*
** -------------------------------------------------------
** Phase 3: Extraction functions
** -------------------------------------------------------
*/

/*
** ---------------------------------------------------------------------------
** msgpack_extract() multi-path acceleration.
**
** A call such as  msgpack_extract(mp, '$.p0', '$.p1', ..., '$.pK')  originally
** resolved every path independently with mpLookup(), each of which re-scans the
** container from the start — O(K*N) for a K-path request over an N-element
** container.  When the root is a container and every path is a single component
** ($.key or $[idx]), the helpers below gather all requested elements in ONE
** linear walk of the container (O(N)), indexing the requests so each element is
** matched in O(1).  The returned bytes are byte-for-byte identical to the
** original per-path resolution.
**
** Paths are parsed locally per call (borrowing the argument text, which is valid
** for the duration of the call).  Per-argument sqlite3_set_auxdata() is
** deliberately NOT used here: SQLite stores auxdata in a per-statement linked
** list, so sqlite3_get_auxdata() is O(#auxdata entries); caching one entry per
** path would make a K-path call O(K^2) to look up — worse than simply parsing
** each short path string, which is O(1) per path.
**
** Anything not covered by the fast path (few paths, non-simple paths,
** non-container root, malformed input, OOM) transparently falls back to the
** original per-path mpLookup() loop, so behaviour is unchanged in every case.
** ---------------------------------------------------------------------------
*/

/* Parsed msgpack_extract path.  All pointers borrow the argument text and are
** valid only for the duration of the function call. */
typedef struct MpPath {
  const char *zPath;   /* the raw path text (borrowed)                        */
  int         simple;  /* 1 => single component off the root ($.key or $[idx])*/
  int         kind;    /* 'k' (map key) or 'i' (array index) when simple      */
  const char *zKey;    /* key bytes (into zPath) when kind=='k'               */
  int         nKey;    /* key length when kind=='k'                           */
  i64         idx;     /* index when kind=='i'                                */
} MpPath;

/* Parse a path string into *p, borrowing zPath (no allocation). */
static void mpPathParse(MpPath *p, const char *zPath){
  p->zPath = zPath; p->simple = 0; p->kind = 0; p->zKey = 0; p->nKey = 0; p->idx = 0;
  if( !zPath || zPath[0]!='$' ) return;
  {
    int pi = 1;
    const char *zKey = 0; int nKey = 0; i64 idx = 0;
    int step = mpPathStep(zPath, &pi, &zKey, &nKey, &idx);
    if( step=='k' || step=='i' ){
      const char *zk2 = 0; int nk2 = 0; i64 id2 = 0;
      if( mpPathStep(zPath, &pi, &zk2, &nk2, &id2)==0 ){ /* nothing after it */
        p->simple = 1; p->kind = step;
        p->zKey = zKey; p->nKey = nKey; p->idx = idx;
      }
    }
  }
}

/* Below this many paths, a linear compare per element is cheaper than building
** an index; at or above it the single pass indexes requests for O(1) match. */
#define MP_MULTI_HASH_MIN 16

/* mpKeyHash() (FNV-1a over key bytes) is defined earlier and reused here. */

/* Single linear pass over a map root at offset 0, resolving every "simple" key
** path.  Fills aStart/aEnd/aFound (indexed by path).  Returns 1 on success, or
** 0 to request the caller fall back (malformed structure or OOM). Byte ranges
** match exactly what mpLookup() would have produced for each path.
**
** The requested keys are indexed in an open-addressing hash (with per-key chains
** for duplicate paths), so matching each of the N map entries is O(1) and the
** whole pass is O(N + nPath) rather than O(N*nPath). Only called for
** nPath >= MP_MULTI_HASH_MIN, where the index build pays off. */
static int mpScanMap(const u8 *a, u32 n,
                     const MpPath *paths, int nPath,
                     u32 *aStart, u32 *aEnd, u8 *aFound){
  u8 b = a[0];
  u32 count, elemOff, j, iCur;
  int r, h, remaining = 0;
  int *htab, *chain, cap;
  if( b>=0x80 && b<=0x8f ){ count = b & 0x0f;         elemOff = 1; }
  else if( b==MP_MAP16 ){ if(3>n) return 0; count = mpRead16(a+1); elemOff = 3; }
  else if( b==MP_MAP32 ){ if(5>n) return 0; count = mpRead32(a+1); elemOff = 5; }
  else return 0;
  for( r=0; r<nPath; r++ ){
    aFound[r] = 0;
    if( paths[r].kind=='k' ) remaining++;  /* 'i' paths can't match a map */
  }
  if( remaining==0 ) return 1;              /* nothing to find → all NIL */

  cap = 1; while( cap < nPath*2 ) cap <<= 1;
  htab  = (int*)sqlite3_malloc((int)(sizeof(int)*cap));
  chain = (int*)sqlite3_malloc((int)(sizeof(int)*nPath));
  if( !htab || !chain ){ sqlite3_free(htab); sqlite3_free(chain); return 0; }
  for( h=0; h<cap; h++ ) htab[h] = -1;
  for( r=0; r<nPath; r++ ){
    chain[r] = -1;
    if( paths[r].kind!='k' ) continue;
    h = (int)(mpKeyHash(paths[r].zKey,(u32)paths[r].nKey) & (u32)(cap-1));
    while( htab[h]!=-1
        && !(paths[htab[h]].nKey==paths[r].nKey
          && memcmp(paths[htab[h]].zKey, paths[r].zKey, (size_t)paths[r].nKey)==0) )
      h = (h+1) & (cap-1);
    chain[r] = htab[h];   /* -1 for empty slot, else head of same-key chain */
    htab[h]  = r;
  }

  iCur = elemOff;
  for( j=0; j<count && remaining>0; j++ ){
    u8 kb;
    const char *kStr = 0;
    u32 kLen = 0, kStart = 0, valOff = 0, valEnd;
    if( iCur >= n ){ sqlite3_free(htab); sqlite3_free(chain); return 0; }
    kb = a[iCur];
    /* Decode the key header (same fast path as mpLookup).  For a string key,
    ** kStart is the offset of the key bytes; the header bounds checks guarantee
    ** kStart<=n, so the value offset is validated below WITHOUT the u32 wrap that
    ** a large (malformed) STR32 length could otherwise use to slip past valOff>n
    ** and drive an out-of-bounds read in mpKeyHash()/memcmp(). Non-string keys
    ** are skipped structurally. */
    if( kb>=0xa0 && kb<=0xbf ){
      kLen = kb & 0x1f;          kStart = iCur+1; kStr = (const char*)(a+kStart);
    } else if( kb==MP_STR8  && iCur+2<=n ){
      kLen = a[iCur+1];          kStart = iCur+2; kStr = (const char*)(a+kStart);
    } else if( kb==MP_STR16 && iCur+3<=n ){
      kLen = mpRead16(a+iCur+1); kStart = iCur+3; kStr = (const char*)(a+kStart);
    } else if( kb==MP_STR32 && iCur+5<=n ){
      kLen = mpRead32(a+iCur+1); kStart = iCur+5; kStr = (const char*)(a+kStart);
    }
    if( kStr ){
      if( kLen > n - kStart ){ sqlite3_free(htab); sqlite3_free(chain); return 0; }
      valOff = kStart + kLen;               /* guaranteed <= n, no wrap */
    } else {
      valOff = mpSkipOne(a, n, iCur);       /* non-string key */
    }
    if( !valOff || valOff>n ){ sqlite3_free(htab); sqlite3_free(chain); return 0; }
    valEnd = mpSkipOne(a, n, valOff);
    if( !valEnd ){ sqlite3_free(htab); sqlite3_free(chain); return 0; }
    if( kStr ){
      h = (int)(mpKeyHash(kStr,kLen) & (u32)(cap-1));
      while( htab[h]!=-1 ){
        int e = htab[h];
        if( paths[e].nKey==(int)kLen
         && memcmp(paths[e].zKey, kStr, (size_t)kLen)==0 ){
          int x;
          for( x=e; x!=-1; x=chain[x] )
            if( !aFound[x] ){ aStart[x]=valOff; aEnd[x]=valEnd; aFound[x]=1; remaining--; }
          break;
        }
        h = (h+1) & (cap-1);
      }
    }
    iCur = valEnd;
  }
  sqlite3_free(htab); sqlite3_free(chain);
  return 1;
}

/* Single linear pass over an array root at offset 0, resolving every "simple"
** index path.  Uses a direct index table (idx -> chain of paths) which is much
** cheaper than hashing for the dense small indices typical of a property bag.
** Falls back (returns 0) if the largest requested index is too large to index
** compactly, or on OOM/malformed input. Semantics mirror mpScanMap(). */
static int mpScanArray(const u8 *a, u32 n,
                       const MpPath *paths, int nPath,
                       u32 *aStart, u32 *aEnd, u8 *aFound){
  u8 b = a[0];
  u32 count, elemOff, cur, iCur;
  int r, remaining = 0;
  i64 maxIdx = -1;
  int *slot, *chain, i;
  if( b>=0x90 && b<=0x9f ){ count = b & 0x0f;         elemOff = 1; }
  else if( b==MP_ARRAY16 ){ if(3>n) return 0; count = mpRead16(a+1); elemOff = 3; }
  else if( b==MP_ARRAY32 ){ if(5>n) return 0; count = mpRead32(a+1); elemOff = 5; }
  else return 0;
  for( r=0; r<nPath; r++ ){
    aFound[r] = 0;
    if( paths[r].kind=='i' && paths[r].idx>=0 && (u64)paths[r].idx<(u64)count ){
      if( paths[r].idx>maxIdx ) maxIdx = paths[r].idx;
      remaining++;
    }
  }
  if( remaining==0 ) return 1;              /* nothing in range → all NIL */
  /* Bound the direct-index table; if indices are too sparse, let the caller use
  ** the original per-path loop instead of allocating a huge table. */
  if( maxIdx+1 > (i64)(8*nPath + 1024) ) return 0;

  slot  = (int*)sqlite3_malloc((int)(sizeof(int)*(maxIdx+1)));
  chain = (int*)sqlite3_malloc((int)(sizeof(int)*nPath));
  if( !slot || !chain ){ sqlite3_free(slot); sqlite3_free(chain); return 0; }
  for( i=0; i<=(int)maxIdx; i++ ) slot[i] = -1;
  for( r=0; r<nPath; r++ ){
    chain[r] = -1;
    if( paths[r].kind=='i' && paths[r].idx>=0 && paths[r].idx<=maxIdx ){
      chain[r] = slot[paths[r].idx];   /* chain duplicate requests for same idx */
      slot[paths[r].idx] = r;
    }
  }

  iCur = elemOff;
  for( cur=0; cur<count && remaining>0; cur++ ){
    u32 elemStart = iCur, elemEnd;
    if( iCur >= n ){ sqlite3_free(slot); sqlite3_free(chain); return 0; }
    elemEnd = mpSkipOne(a, n, iCur);
    if( !elemEnd ){ sqlite3_free(slot); sqlite3_free(chain); return 0; }
    if( (i64)cur<=maxIdx && slot[cur]>=0 ){
      int x;
      for( x=slot[cur]; x!=-1; x=chain[x] ){
        aStart[x]=elemStart; aEnd[x]=elemEnd; aFound[x]=1; remaining--;
      }
    }
    iCur = elemEnd;
  }
  sqlite3_free(slot); sqlite3_free(chain);
  return 1;
}

/* Implements msgpack_extract() for the multi-path (argc>2) case.
**
** For a container root with enough single-component paths the requested elements
** are gathered in one linear pass (mpScanMap/mpScanArray).  Every other case —
** few paths, non-container root, non-simple paths, or OOM — runs the original
** per-path mpLookup() loop, byte-for-byte unchanged and with no extra
** allocation, so it is never a regression. */
static void mpExtractMulti(sqlite3_context *ctx, int argc, sqlite3_value **argv,
                           const u8 *a, u32 n){
  int nPath = argc - 1;
  MpBuf buf;
  u8 *result;
  u32 nOut;
  int r;

  /* Accelerated single pass: only worthwhile with many paths on a container. */
  if( n>0 && nPath>=MP_MULTI_HASH_MIN ){
    u8 b = a[0];
    int isMap   = (b>=0x80 && b<=0x8f) || b==MP_MAP16   || b==MP_MAP32;
    int isArray = (b>=0x90 && b<=0x9f) || b==MP_ARRAY16 || b==MP_ARRAY32;
    if( isMap || isArray ){
      MpPath *paths = (MpPath*)sqlite3_malloc((int)(sizeof(MpPath) * nPath));
      if( paths ){
        int handled = 0, allSimple = 1;
        for( r=0; r<nPath; r++ ){
          mpPathParse(&paths[r], (const char*)sqlite3_value_text(argv[r+1]));
          if( !paths[r].simple ) allSimple = 0;
        }
        if( allSimple ){
          u32 *aStart = (u32*)sqlite3_malloc((int)(sizeof(u32)*nPath));
          u32 *aEnd   = (u32*)sqlite3_malloc((int)(sizeof(u32)*nPath));
          u8  *aFound = (u8*) sqlite3_malloc((int)nPath);
          if( aStart && aEnd && aFound ){
            handled = isMap ? mpScanMap  (a, n, paths, nPath, aStart, aEnd, aFound)
                            : mpScanArray(a, n, paths, nPath, aStart, aEnd, aFound);
            if( handled ){
              mpBufInit(&buf, ctx);
              mpEncodeArrayHeader(&buf, (u32)nPath);
              for( r=0; r<nPath; r++ ){
                if( aFound[r] ) mpBufAppend(&buf, a+aStart[r], aEnd[r]-aStart[r]);
                else            mpBufAppend1(&buf, MP_NIL);
              }
              mpReturnBuf(ctx, &buf);
            }
          }
          sqlite3_free(aStart); sqlite3_free(aEnd); sqlite3_free(aFound);
        }
        if( !handled ){
          /* Non-simple paths or scan bailout: per-path loop over parsed paths. */
          mpBufInit(&buf, ctx);
          mpEncodeArrayHeader(&buf, (u32)nPath);
          for( r=0; r<nPath; r++ ){
            u32 iStart=0, iEnd=0;
            if( paths[r].zPath
             && mpLookup(a, n, 0, paths[r].zPath, &iStart, &iEnd)==SQLITE_OK )
              mpBufAppend(&buf, a+iStart, iEnd-iStart);
            else
              mpBufAppend1(&buf, MP_NIL);
          }
          mpReturnBuf(ctx, &buf);
        }
        sqlite3_free(paths);
        return;
      }
      /* paths[] allocation failed → fall through to the plain loop below. */
    }
  }

  /* Plain per-path loop — identical to the original implementation (no path
  ** compilation or extra allocation). Used for few paths, non-container roots,
  ** or OOM. */
  mpBufInit(&buf, ctx);
  mpEncodeArrayHeader(&buf, (u32)nPath);
  for( r=0; r<nPath; r++ ){
    u32 iStart=0, iEnd=0;
    const char *zPath = (const char*)sqlite3_value_text(argv[r+1]);
    if( zPath && mpLookup(a, n, 0, zPath, &iStart, &iEnd)==SQLITE_OK )
      mpBufAppend(&buf, a+iStart, iEnd-iStart);
    else
      mpBufAppend1(&buf, MP_NIL);
  }
  mpReturnBuf(ctx, &buf);
  (void)result; (void)nOut;
}

/*
** msgpack_extract(mp, path, ...) → value
** Single path: returns SQL-typed value for scalars, BLOB for containers.
** Multiple paths: returns a msgpack array of results (one per path).
*/
static void msgpackExtractFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *a;
  u32 n;
  if( argc < 2 ){
    sqlite3_result_error(ctx,
      "msgpack_extract requires at least 2 arguments", -1);
    return;
  }
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_null(ctx); return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);

  if( argc == 2 ){
    const char *zPath = (const char*)sqlite3_value_text(argv[1]);
    u32 iStart=0, iEnd=0;
    if( mpLookup(a,n,0,zPath,&iStart,&iEnd)==SQLITE_OK ){
      mpReturnElement(ctx, a, n, iStart, iEnd);
    } else {
      sqlite3_result_null(ctx);
    }
  } else {
    /* Multiple paths → return msgpack array (single-pass when possible). */
    mpExtractMulti(ctx, argc, argv, a, n);
  }
}

/*
** msgpack_type(mp [, path]) → TEXT
** Returns the type name of the element at path (or the root element).
** One of: null, true, false, integer, real, text, blob, array, map, ext
*/
static void msgpackTypeFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *a;
  u32 n, iStart=0;
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_null(ctx); return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  if( n==0 ){ sqlite3_result_null(ctx); return; }

  if( argc >= 2 ){
    u32 iEnd=0;
    const char *zPath = (const char*)sqlite3_value_text(argv[1]);
    if( mpLookup(a,n,0,zPath,&iStart,&iEnd)!=SQLITE_OK ){
      sqlite3_result_null(ctx); return;
    }
  }
  sqlite3_result_text(ctx, mpGetTypeStr(a,n,iStart), -1, SQLITE_STATIC);
}

/*
** msgpack_array_length(mp [, path]) → INT
** Element count for an array, pair count for a map.
** Returns NULL if the target is not a container.
*/
static void msgpackArrayLengthFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *a;
  u32 n, iStart=0;
  i64 count;
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_null(ctx); return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  if( n==0 ){ sqlite3_result_null(ctx); return; }

  if( argc >= 2 ){
    u32 iEnd=0;
    const char *zPath = (const char*)sqlite3_value_text(argv[1]);
    if( mpLookup(a,n,0,zPath,&iStart,&iEnd)!=SQLITE_OK ){
      sqlite3_result_null(ctx); return;
    }
  }
  count = mpGetContainerCount(a, n, iStart);
  if( count < 0 ) sqlite3_result_null(ctx);
  else            sqlite3_result_int64(ctx, count);
}

/*
** msgpack_error_position(mp) → INT
** Returns 1-based byte offset of first encoding error, or 0 if valid.
*/
static void msgpackErrorPositionFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *a;
  u32 n, end;
  (void)argc;
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_null(ctx); return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  if( n==0 ){ sqlite3_result_int(ctx, 1); return; }
  end = mpSkipOne(a, n, 0);
  if( end == n ){
    sqlite3_result_int(ctx, 0);   /* valid */
  } else if( end == 0 ){
    sqlite3_result_int(ctx, 1);   /* bad at byte 1 */
  } else {
    sqlite3_result_int64(ctx, (i64)(end+1)); /* trailing garbage at end+1 */
  }
}

/*
** -------------------------------------------------------
** Phase 1: Validation + quote
** -------------------------------------------------------
*/

/*
** msgpack_valid(mp [, flags])
**   Returns 1 if mp is a well-formed msgpack BLOB, 0 otherwise.
**   The optional flags argument is reserved for future strictness levels.
*/
static void msgpackValidFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *a;
  u32 n;
  (void)argc;
  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx);
    return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_int(ctx, 0);
    return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  sqlite3_result_int(ctx, mpIsValid(a, n));
}

/*
** msgpack_quote(value)
**   Encodes a single SQL value as msgpack BLOB.
**   NULL → nil, INTEGER → int, REAL → float64, TEXT → str, BLOB → bin
*/
static void msgpackQuoteFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  MpBuf buf;
  (void)argc;
  mpBufInit(&buf, ctx);
  mpEncodeSqlValue(&buf, argv[0]);
  mpReturnBuf(ctx, &buf);
}

/*
** -------------------------------------------------------
** Phase 5: Conversion — msgpack ↔ JSON
** -------------------------------------------------------
*/

/* Write a JSON-escaped string (with surrounding quotes) to out.
** Batches consecutive safe characters into a single mpBufAppend call. */
static void mpJsonEscapeStr(MpBuf *out, const u8 *s, u32 len){
  static const char hex[] = "0123456789abcdef";
  /* 0 = safe; 1 = \u00xx; otherwise the char after '\' */
  static const u8 escTbl[256] = {
    1,1,1,1,1,1,1,1, 1,'t','n',1,1,'r',1,1,
    1,1,1,1,1,1,1,1, 1,1,1,1,1,1,1,1,
    0,0,'"',0,0,0,0,0, 0,0,0,0,0,0,0,0,
    0,0,0,0,0,0,0,0, 0,0,0,0,0,0,0,0,
    0,0,0,0,0,0,0,0, 0,0,0,0,0,0,0,0,
    0,0,0,0,0,0,0,0, 0,0,0,0,'\\',0,0,0
  };
  u32 j = 0;
  /* Pre-grow at least len + 2 bytes in one shot to avoid repeated reallocs */
  if( !out->bErr && len + 2 <= MP_MAX_OUTPUT - out->nUsed
   && out->nUsed + len + 2 > out->nAlloc ){
    if( !mpBufGrow(out, out->nUsed + len + 2) ) return;
  }
  mpBufAppend1(out, '"');
  while( j < len && !out->bErr ){
    /* SIMD: skip to the next byte that must be escaped. */
    u32 safe = mpScanEsc(s + j, len - j);
    if( safe > 0 ){
      mpBufAppend(out, s + j, safe);
      j += safe;
      if( j >= len ) break;
    }
    /* Batch consecutive escapable bytes into a stack buffer */
    {
      u8 ebuf[256];
      u32 ei = 0;
      while( j < len ){
        u8 c = s[j];
        u8 e = escTbl[c];
        if( !e ) break;
        if( ei + 6 > sizeof(ebuf) ){
          mpBufAppend(out, ebuf, ei);
          ei = 0;
        }
        if( e > 1 ){
          ebuf[ei++] = '\\';
          ebuf[ei++] = e;
        } else {
          ebuf[ei++] = '\\'; ebuf[ei++] = 'u';
          ebuf[ei++] = '0';  ebuf[ei++] = '0';
          ebuf[ei++] = (u8)hex[c >> 4];
          ebuf[ei++] = (u8)hex[c & 0x0f];
        }
        j++;
      }
      if( ei > 0 ) mpBufAppend(out, ebuf, ei);
    }
  }
  mpBufAppend1(out, '"');
}

/* Emit newline + indentation spaces for pretty-printing.
** Uses a single mpBufAppend call with a pre-filled buffer. */
static void mpJsonNewline(MpBuf *out, int depth, int indentW){
  static const char spaces[] = "                                                                ";
  int nSpaces = depth * indentW;
  mpBufAppend1(out, '\n');
  while( nSpaces > 0 ){
    int chunk = nSpaces > (int)sizeof(spaces)-1 ? (int)sizeof(spaces)-1 : nSpaces;
    mpBufAppend(out, (const u8*)spaces, (u32)chunk);
    nSpaces -= chunk;
  }
}

/* Recursively convert msgpack element at offset i to JSON text in out.
** Returns the byte offset immediately after the element (or n on truncation). */
static u32 mpToJsonAt(
  MpBuf *out, const u8 *a, u32 n, u32 i,
  int pretty, int depth, int indentW
){
  u8 b;
  char s[32];

  if( i>=n ){ mpBufAppend(out,(const u8*)"null",4); return n; }
  if( depth>MP_MAX_DEPTH ){
    mpBufAppend(out,(const u8*)"null",4);
    u32 next = mpSkipOne(a, n, i);
    return next ? next : n;
  }
  b = a[i];

  /* nil / bool */
  if(b==MP_NIL)  { mpBufAppend(out,(const u8*)"null",4);  return i+1; }
  if(b==MP_FALSE){ mpBufAppend(out,(const u8*)"false",5); return i+1; }
  if(b==MP_TRUE) { mpBufAppend(out,(const u8*)"true",4);  return i+1; }
  /* positive fixint */
  if(b<=0x7f){ mpBufAppendU64(out, (u64)b); return i+1; }
  /* negative fixint */
  if(b>=0xe0){ mpBufAppendI64(out, (i64)(signed char)b); return i+1; }

  switch(b){
    case MP_UINT8:  if(i+2>n) break; mpBufAppendU64(out, (u64)a[i+1]);                    return i+2;
    case MP_UINT16: if(i+3>n) break; mpBufAppendU64(out, (u64)mpRead16(a+i+1));           return i+3;
    case MP_UINT32: if(i+5>n) break; mpBufAppendU64(out, (u64)mpRead32(a+i+1));           return i+5;
    case MP_UINT64: if(i+9>n) break; mpBufAppendU64(out, mpRead64(a+i+1));                return i+9;
    case MP_INT8:   if(i+2>n) break; mpBufAppendI64(out, (i64)(signed char)a[i+1]);       return i+2;
    case MP_INT16:  if(i+3>n) break; mpBufAppendI64(out, (i64)(short)mpRead16(a+i+1));    return i+3;
    case MP_INT32:  if(i+5>n) break; mpBufAppendI64(out, (i64)(int)mpRead32(a+i+1));      return i+5;
    case MP_INT64:  if(i+9>n) break; mpBufAppendI64(out, (i64)mpRead64(a+i+1));           return i+9;

    case MP_FLOAT32: {
      if(i+5>n) break;
      u32 bits=mpRead32(a+i+1); float f; memcpy(&f,&bits,4);
      if( !isfinite((double)f) ){ mpBufAppend(out,(const u8*)"null",4); return i+5; }
      sqlite3_snprintf(32,s,"%.7g",(double)f);
      mpBufAppend(out,(const u8*)s,(u32)strlen(s));
      return i+5;
    }
    case MP_FLOAT64: {
      if(i+9>n) break;
      u64 bits=mpRead64(a+i+1); double d; memcpy(&d,&bits,8);
      if( !isfinite(d) ){ mpBufAppend(out,(const u8*)"null",4); return i+9; }
      sqlite3_snprintf(32,s,"%.17g",d);
      /* ensure JSON-valid number has decimal point */
      if(!strchr(s,'.') && !strchr(s,'e') && !strchr(s,'E'))
        sqlite3_snprintf(32,s,"%.1f",d);
      mpBufAppend(out,(const u8*)s,(u32)strlen(s));
      return i+9;
    }
    default: break;
  }

  /* str */
  { u32 sLen=0, sOff=0;
    if(b>=0xa0&&b<=0xbf)       { sLen=b&0x1f; sOff=i+1; }
    else if(b==MP_STR8 &&i+2<=n){ sLen=a[i+1]; sOff=i+2; }
    else if(b==MP_STR16&&i+3<=n){ sLen=mpRead16(a+i+1); sOff=i+3; }
    else if(b==MP_STR32&&i+5<=n){ sLen=mpRead32(a+i+1); sOff=i+5; }
    if( sOff ){
      if( sLen > n-sOff ) sLen = n-sOff;
      mpJsonEscapeStr(out, a+sOff, sLen);
      return sOff + sLen;
    }
  }

  /* bin → hex string */
  { u32 bLen=0, bOff=0;
    if(b==MP_BIN8 &&i+2<=n){ bLen=a[i+1]; bOff=i+2; }
    else if(b==MP_BIN16&&i+3<=n){ bLen=mpRead16(a+i+1); bOff=i+3; }
    else if(b==MP_BIN32&&i+5<=n){ bLen=mpRead32(a+i+1); bOff=i+5; }
    if( bOff ){
      static const char hex[]="0123456789abcdef";
      u32 j;
      if( bLen > n-bOff ) bLen = n-bOff;
      mpBufAppend1(out,'"');
      /* Batch hex encoding through a stack buffer */
      { u8 hbuf[128];
        u32 hi=0;
        for(j=0; j<bLen; j++){
          u8 by=a[bOff+j];
          hbuf[hi++]=(u8)hex[by>>4];
          hbuf[hi++]=(u8)hex[by&0xf];
          if( hi >= sizeof(hbuf) ){
            mpBufAppend(out, hbuf, hi);
            hi = 0;
          }
        }
        if( hi > 0 ) mpBufAppend(out, hbuf, hi);
      }
      mpBufAppend1(out,'"');
      return bOff + bLen;
    }
  }

  /* array */
  { int isArr=0; u32 count=0, dataOff=0;
    if(b>=0x90&&b<=0x9f)         { isArr=1; count=b&0x0f; dataOff=i+1; }
    else if(b==MP_ARRAY16&&i+3<=n){ isArr=1; count=mpRead16(a+i+1); dataOff=i+3; }
    else if(b==MP_ARRAY32&&i+5<=n){ isArr=1; count=mpRead32(a+i+1); dataOff=i+5; }
    if( isArr ){
      u32 cur=dataOff, j;
      mpBufAppend1(out,'[');
      for(j=0; j<count; j++){
        if( cur >= n ) break;
        if(j>0) mpBufAppend1(out,',');
        if(pretty) mpJsonNewline(out,depth+1,indentW);
        cur = mpToJsonAt(out,a,n,cur,pretty,depth+1,indentW);
      }
      if(pretty&&count>0) mpJsonNewline(out,depth,indentW);
      mpBufAppend1(out,']');
      return cur;
    }
  }

  /* map */
  { int isMap=0; u32 count=0, dataOff=0;
    if(b>=0x80&&b<=0x8f)        { isMap=1; count=b&0x0f; dataOff=i+1; }
    else if(b==MP_MAP16&&i+3<=n){ isMap=1; count=mpRead16(a+i+1); dataOff=i+3; }
    else if(b==MP_MAP32&&i+5<=n){ isMap=1; count=mpRead32(a+i+1); dataOff=i+5; }
    if( isMap ){
      u32 cur=dataOff, j;
      mpBufAppend1(out,'{');
      for(j=0; j<count; j++){
        if( cur >= n ) break;
        if(j>0) mpBufAppend1(out,',');
        if(pretty) mpJsonNewline(out,depth+1,indentW);
        cur = mpToJsonAt(out,a,n,cur,pretty,depth+1,indentW);
        mpBufAppend1(out,':');
        if(pretty) mpBufAppend1(out,' ');
        cur = mpToJsonAt(out,a,n,cur,pretty,depth+1,indentW);
      }
      if(pretty&&count>0) mpJsonNewline(out,depth,indentW);
      mpBufAppend1(out,'}');
      return cur;
    }
  }

  /* ext: timestamp (type -1) → ISO 8601 string; other ext → null */
  { i64 tsec; u32 tnsec;
    if( mpDecodeTimestamp(a, n, i, &tsec, &tnsec) ){
      char buf[40];
      mpFormatTimestamp(buf, tsec, tnsec);
      mpBufAppend1(out, '"');
      mpBufAppend(out, (const u8*)buf, (u32)strlen(buf));
      mpBufAppend1(out, '"');
      u32 next = mpSkipOne(a, n, i);
      return next ? next : n;
    }
  }
  mpBufAppend(out,(const u8*)"null",4);
  { u32 next = mpSkipOne(a, n, i); return next ? next : n; }
}

/* ---- JSON parser → msgpack encoder ---- */

typedef struct MpJsonParser {
  const char *z;
  int n, i;
} MpJsonParser;

static void mpJpSkipWS(MpJsonParser *p){
  while(p->i<p->n &&
        (p->z[p->i]==' '||p->z[p->i]=='\t'||
         p->z[p->i]=='\n'||p->z[p->i]=='\r')) p->i++;
}

static int mpJpHex4(const char *z){
  int v=0, j;
  for(j=0;j<4;j++){
    char c=z[j]; int h;
    if(c>='0'&&c<='9') h=c-'0';
    else if(c>='a'&&c<='f') h=c-'a'+10;
    else if(c>='A'&&c<='F') h=c-'A'+10;
    else return -1;
    v=(v<<4)|h;
  }
  return v;
}

static int mpJpCodepointToUtf8(u32 cp, u8 *buf){
  if(cp<0x80)    { buf[0]=(u8)cp; return 1; }
  if(cp<0x800)   { buf[0]=(u8)(0xc0|(cp>>6)); buf[1]=(u8)(0x80|(cp&0x3f)); return 2; }
  if(cp<0x10000) { buf[0]=(u8)(0xe0|(cp>>12)); buf[1]=(u8)(0x80|((cp>>6)&0x3f)); buf[2]=(u8)(0x80|(cp&0x3f)); return 3; }
  buf[0]=(u8)(0xf0|(cp>>18)); buf[1]=(u8)(0x80|((cp>>12)&0x3f));
  buf[2]=(u8)(0x80|((cp>>6)&0x3f)); buf[3]=(u8)(0x80|(cp&0x3f)); return 4;
}

static int mpJpParseValue(MpJsonParser *p, MpBuf *out); /* forward */

static int mpJpParseString(MpJsonParser *p, MpBuf *out){
  MpBuf sb;
  mpBufInit(&sb, out->pCtx);
  p->i++; /* skip '"' */
  while(p->i<p->n){
    /* SIMD fast path: copy the run of ordinary bytes up to the next
    ** '"' (end) or '\\' (escape) in a single bulk append. */
    u32 run = mpScanStr((const u8*)p->z + p->i, (u32)(p->n - p->i));
    if( run ){
      mpBufAppend(&sb, (const u8*)p->z + p->i, run);
      p->i += (int)run;
      if( p->i>=p->n ) break;
    }
    unsigned char c=(unsigned char)p->z[p->i];
    if(c=='"'){ p->i++; break; }
    if(c=='\\'){
      p->i++;
      if(p->i>=p->n){ mpBufReset(&sb); return SQLITE_ERROR; }
      char esc=p->z[p->i++];
      switch(esc){
        case '"': mpBufAppend1(&sb,'"'); break;
        case '\\':mpBufAppend1(&sb,'\\'); break;
        case '/': mpBufAppend1(&sb,'/'); break;
        case 'n': mpBufAppend1(&sb,'\n'); break;
        case 'r': mpBufAppend1(&sb,'\r'); break;
        case 't': mpBufAppend1(&sb,'\t'); break;
        case 'b': mpBufAppend1(&sb,'\b'); break;
        case 'f': mpBufAppend1(&sb,'\f'); break;
        case 'u': {
          if(p->i+4>p->n){ mpBufReset(&sb); return SQLITE_ERROR; }
          int cp=mpJpHex4(p->z+p->i); p->i+=4;
          if(cp<0){ mpBufReset(&sb); return SQLITE_ERROR; }
          /* Handle UTF-16 surrogate pairs */
          if(cp>=0xD800&&cp<=0xDBFF&&p->i+6<=p->n&&
             p->z[p->i]=='\\'&&p->z[p->i+1]=='u'){
            int lo=mpJpHex4(p->z+p->i+2);
            if(lo>=0xDC00&&lo<=0xDFFF){
              p->i+=6;
              cp=0x10000+((cp-0xD800)<<10)+(lo-0xDC00);
            }
          }
          u8 utf[4]; int ulen=mpJpCodepointToUtf8((u32)cp,utf);
          mpBufAppend(&sb,utf,(u32)ulen);
          break;
        }
        default: mpBufAppend1(&sb,(u8)esc); break;
      }
    } else {
      mpBufAppend1(&sb,c); p->i++;
    }
  }
  /* Emit as msgpack str */
  u32 sLen=sb.nUsed;
  if(sLen<=31)      { mpBufAppend1(out,(u8)(MP_FIXSTR_MASK|sLen)); }
  else if(sLen<=0xff){ u8 h[2]={MP_STR8,(u8)sLen}; mpBufAppend(out,h,2); }
  else if(sLen<=0xffff){ u8 h[3]; h[0]=MP_STR16; mpWrite16(h+1,(u16)sLen); mpBufAppend(out,h,3); }
  else              { u8 h[5]; h[0]=MP_STR32; mpWrite32(h+1,sLen); mpBufAppend(out,h,5); }
  mpBufAppend(out, sb.aBuf, sb.nUsed);
  mpBufReset(&sb);
  return SQLITE_OK;
}

static int mpJpParseNumber(MpJsonParser *p, MpBuf *out){
  int start=p->i, isFloat=0;
  char buf[64];
  int len;
  if(p->i<p->n&&p->z[p->i]=='-') p->i++;
  while(p->i<p->n&&p->z[p->i]>='0'&&p->z[p->i]<='9') p->i++;
  if(p->i<p->n&&p->z[p->i]=='.'){
    isFloat=1; p->i++;
    while(p->i<p->n&&p->z[p->i]>='0'&&p->z[p->i]<='9') p->i++;
  }
  if(p->i<p->n&&(p->z[p->i]=='e'||p->z[p->i]=='E')){
    isFloat=1; p->i++;
    if(p->i<p->n&&(p->z[p->i]=='+'||p->z[p->i]=='-')) p->i++;
    while(p->i<p->n&&p->z[p->i]>='0'&&p->z[p->i]<='9') p->i++;
  }
  len=p->i-start;
  if(len<=0||len>=64) return SQLITE_ERROR;
  memcpy(buf,p->z+start,len); buf[len]='\0';

  if(isFloat){
    double d=strtod(buf,NULL);
    u8 b[9]; u64 bits; b[0]=MP_FLOAT64;
    memcpy(&bits,&d,8); mpWrite64(b+1,bits);
    mpBufAppend(out,b,9);
  } else {
    i64 v=(i64)strtoll(buf,NULL,10);
    if(v>=0){
      if(v<=0x7f)              mpBufAppend1(out,(u8)v);
      else if(v<=0xff)         { u8 b[2]={MP_UINT8,(u8)v}; mpBufAppend(out,b,2); }
      else if(v<=0xffff)       { u8 b[3]; b[0]=MP_UINT16; mpWrite16(b+1,(u16)v); mpBufAppend(out,b,3); }
      else if(v<=(i64)0xffffffff){ u8 b[5]; b[0]=MP_UINT32; mpWrite32(b+1,(u32)v); mpBufAppend(out,b,5); }
      else                     { u8 b[9]; b[0]=MP_UINT64; mpWrite64(b+1,(u64)v); mpBufAppend(out,b,9); }
    } else {
      if(v>=-32)               mpBufAppend1(out,(u8)(i64)v);
      else if(v>=-128)         { u8 b[2]={MP_INT8,(u8)(i64)v}; mpBufAppend(out,b,2); }
      else if(v>=-32768)       { u8 b[3]; b[0]=MP_INT16; mpWrite16(b+1,(u16)(i64)v); mpBufAppend(out,b,3); }
      else if(v>=(i64)-2147483648LL){ u8 b[5]; b[0]=MP_INT32; mpWrite32(b+1,(u32)(i64)v); mpBufAppend(out,b,5); }
      else                     { u8 b[9]; b[0]=MP_INT64; mpWrite64(b+1,(u64)(i64)v); mpBufAppend(out,b,9); }
    }
  }
  return SQLITE_OK;
}

static int mpJpParseArray(MpJsonParser *p, MpBuf *out){
  MpBuf tmp; u32 count=0;
  mpBufInit(&tmp,out->pCtx);
  p->i++; /* skip '[' */
  mpJpSkipWS(p);
  while(p->i<p->n && p->z[p->i]!=']'){
    if(count>0){
      mpJpSkipWS(p);
      if(p->i>=p->n||p->z[p->i]!=','){ mpBufReset(&tmp); return SQLITE_ERROR; }
      p->i++;
    }
    mpJpSkipWS(p);
    if(mpJpParseValue(p,&tmp)!=SQLITE_OK){ mpBufReset(&tmp); return SQLITE_ERROR; }
    count++;
    mpJpSkipWS(p);
  }
  if(p->i>=p->n){ mpBufReset(&tmp); return SQLITE_ERROR; }
  p->i++; /* skip ']' */
  mpEncodeArrayHeader(out,count);
  mpBufAppend(out,tmp.aBuf,tmp.nUsed);
  mpBufReset(&tmp);
  return SQLITE_OK;
}

static int mpJpParseObject(MpJsonParser *p, MpBuf *out){
  MpBuf tmp; u32 count=0;
  mpBufInit(&tmp,out->pCtx);
  p->i++; /* skip '{' */
  mpJpSkipWS(p);
  while(p->i<p->n && p->z[p->i]!='}'){
    if(count>0){
      mpJpSkipWS(p);
      if(p->i>=p->n||p->z[p->i]!=','){ mpBufReset(&tmp); return SQLITE_ERROR; }
      p->i++;
    }
    mpJpSkipWS(p);
    if(p->i>=p->n||p->z[p->i]!='"'){ mpBufReset(&tmp); return SQLITE_ERROR; }
    if(mpJpParseString(p,&tmp)!=SQLITE_OK){ mpBufReset(&tmp); return SQLITE_ERROR; }
    mpJpSkipWS(p);
    if(p->i>=p->n||p->z[p->i]!=':'){ mpBufReset(&tmp); return SQLITE_ERROR; }
    p->i++;
    mpJpSkipWS(p);
    if(mpJpParseValue(p,&tmp)!=SQLITE_OK){ mpBufReset(&tmp); return SQLITE_ERROR; }
    count++;
    mpJpSkipWS(p);
  }
  if(p->i>=p->n){ mpBufReset(&tmp); return SQLITE_ERROR; }
  p->i++; /* skip '}' */
  mpEncodeMapHeader(out,count);
  mpBufAppend(out,tmp.aBuf,tmp.nUsed);
  mpBufReset(&tmp);
  return SQLITE_OK;
}

static int mpJpParseValue(MpJsonParser *p, MpBuf *out){
  mpJpSkipWS(p);
  if(p->i>=p->n) return SQLITE_ERROR;
  char c=p->z[p->i];
  if(c=='n'&&p->i+4<=p->n&&memcmp(p->z+p->i,"null",4)==0){ p->i+=4; mpBufAppend1(out,MP_NIL);   return SQLITE_OK; }
  if(c=='t'&&p->i+4<=p->n&&memcmp(p->z+p->i,"true",4)==0){ p->i+=4; mpBufAppend1(out,MP_TRUE);  return SQLITE_OK; }
  if(c=='f'&&p->i+5<=p->n&&memcmp(p->z+p->i,"false",5)==0){ p->i+=5; mpBufAppend1(out,MP_FALSE); return SQLITE_OK; }
  if(c=='"') return mpJpParseString(p,out);
  if(c=='[') return mpJpParseArray(p,out);
  if(c=='{') return mpJpParseObject(p,out);
  if(c=='-'||(c>='0'&&c<='9')) return mpJpParseNumber(p,out);
  return SQLITE_ERROR;
}

/* ---- Phase 5 SQL functions ---- */

static void msgpackToJsonFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a; u32 n;
  (void)argc;
  if(sqlite3_value_type(argv[0])!=SQLITE_BLOB){ sqlite3_result_null(ctx); return; }
  a=(const u8*)sqlite3_value_blob(argv[0]); n=(u32)sqlite3_value_bytes(argv[0]);
  MpBuf out; mpBufInit(&out,ctx);
  if( n > MPBUF_INITSIZE && n < MP_MAX_OUTPUT - 16 ) mpBufGrow(&out, n + 16);
  mpToJsonAt(&out,a,n,0, 0,0,0);
  mpReturnTextBuf(ctx, &out);
}

static void msgpackPrettyFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a; u32 n;
  int indentW=2;
  if(sqlite3_value_type(argv[0])!=SQLITE_BLOB){ sqlite3_result_null(ctx); return; }
  if(argc>=2) indentW=sqlite3_value_int(argv[1]);
  if(indentW<0) indentW=0;
  if(indentW>8) indentW=8;
  a=(const u8*)sqlite3_value_blob(argv[0]); n=(u32)sqlite3_value_bytes(argv[0]);
  MpBuf out; mpBufInit(&out,ctx);
  mpToJsonAt(&out,a,n,0, 1,0,indentW);
  mpReturnTextBuf(ctx, &out);
}

static void msgpackFromJsonFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const char *z; int n;
  (void)argc;
  if(sqlite3_value_type(argv[0])==SQLITE_NULL){ sqlite3_result_null(ctx); return; }
  z=(const char*)sqlite3_value_text(argv[0]);
  n=sqlite3_value_bytes(argv[0]);
  if(!z){ sqlite3_result_null(ctx); return; }
  MpJsonParser p; p.z=z; p.n=n; p.i=0;
  MpBuf out; mpBufInit(&out,ctx);
  if( n > MPBUF_INITSIZE && (u32)n < MP_MAX_OUTPUT ) mpBufGrow(&out, (u32)n);
  if(mpJpParseValue(&p,&out)==SQLITE_OK){
    mpReturnBuf(ctx, &out);
  } else {
    mpBufReset(&out);
    sqlite3_result_error(ctx,"msgpack_from_json: invalid JSON input",-1);
  }
}

/*
** -------------------------------------------------------
** Phase 6: Aggregate functions
** -------------------------------------------------------
*/

typedef struct MpAggState {
  u8  *aBuf;    /* accumulated encoded elements / pairs */
  u32  nBuf;    /* bytes used (total written) */
  u32  nAlloc;  /* bytes allocated */
  u32  nStart;  /* logical start offset (skipped by inverse) */
  u32  nCount;  /* element / pair count */
  u8   bErr;
} MpAggState;

static void mpAggAppend(MpAggState *st, const u8 *data, u32 n, sqlite3_context *ctx){
  if(st->bErr) return;
  if(st->nBuf+n > st->nAlloc){
    u32 nNew=st->nAlloc ? st->nAlloc*2 : 512;
    while(nNew < st->nBuf+n) nNew*=2;
    u8 *aNew=st->nAlloc ? sqlite3_realloc(st->aBuf,nNew)
                        : sqlite3_malloc(nNew);
    if(!aNew){ st->bErr=1; sqlite3_result_error_nomem(ctx); return; }
    st->aBuf=aNew; st->nAlloc=nNew;
  }
  memcpy(st->aBuf+st->nBuf, data, n);
  st->nBuf+=n;
}

/* Compact the buffer when wasted leading space exceeds half the allocation */
static void mpAggMaybeCompact(MpAggState *st){
  if( st->nStart > 0 && st->nStart >= st->nAlloc/2 ){
    u32 live = st->nBuf - st->nStart;
    memmove(st->aBuf, st->aBuf + st->nStart, live);
    st->nBuf = live;
    st->nStart = 0;
  }
}

static void mpAggFreeState(MpAggState *st){
  if(st && st->aBuf){ sqlite3_free(st->aBuf); st->aBuf=0; }
}

/* msgpack_group_array */
static void msgpackGroupArrayStep(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpAggState *st=(MpAggState*)sqlite3_aggregate_context(ctx,sizeof(MpAggState));
  if(!st){ sqlite3_result_error_nomem(ctx); return; }
  (void)argc;
  MpBuf tmp; mpBufInit(&tmp,ctx);
  mpEncodeSqlValue(&tmp,argv[0]);
  if(!tmp.bErr){
    mpAggAppend(st, tmp.aBuf, tmp.nUsed, ctx);
    if(!st->bErr) st->nCount++;
  }
  mpBufReset(&tmp);
}

static void msgpackGroupArrayFinalize(sqlite3_context *ctx, int isFinal){
  MpAggState *st=(MpAggState*)sqlite3_aggregate_context(ctx,0);
  if(!st||st->bErr){ sqlite3_result_null(ctx); return; }
  MpBuf out; mpBufInit(&out,ctx);
  mpEncodeArrayHeader(&out, st->nCount);
  mpBufAppend(&out, st->aBuf + st->nStart, st->nBuf - st->nStart);
  mpReturnBuf(ctx, &out);
  if(isFinal) mpAggFreeState(st);
}

static void msgpackGroupArrayFinal(sqlite3_context *ctx){
  msgpackGroupArrayFinalize(ctx,1);
}
static void msgpackGroupArrayValue(sqlite3_context *ctx){
  msgpackGroupArrayFinalize(ctx,0);
}
static void msgpackGroupArrayInverse(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpAggState *st=(MpAggState*)sqlite3_aggregate_context(ctx,0);
  (void)argc; (void)argv;
  if(st && st->nCount>0){
    /* Advance start offset past the first element instead of memmove */
    u32 live = st->nBuf - st->nStart;
    u32 skip=mpSkipOne(st->aBuf + st->nStart, live, 0);
    if(skip && skip<=live){
      st->nStart += skip;
      st->nCount--;
      mpAggMaybeCompact(st);
    }
  }
}

/* msgpack_group_object */
static void msgpackGroupObjectStep(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpAggState *st=(MpAggState*)sqlite3_aggregate_context(ctx,sizeof(MpAggState));
  if(!st){ sqlite3_result_error_nomem(ctx); return; }
  (void)argc;
  MpBuf tmp; mpBufInit(&tmp,ctx);
  mpEncodeSqlValue(&tmp,argv[0]); /* key */
  mpEncodeSqlValue(&tmp,argv[1]); /* value */
  if(!tmp.bErr){
    mpAggAppend(st, tmp.aBuf, tmp.nUsed, ctx);
    if(!st->bErr) st->nCount++;
  }
  mpBufReset(&tmp);
}

static void msgpackGroupObjectFinalize(sqlite3_context *ctx, int isFinal){
  MpAggState *st=(MpAggState*)sqlite3_aggregate_context(ctx,0);
  if(!st||st->bErr){ sqlite3_result_null(ctx); return; }
  MpBuf out; mpBufInit(&out,ctx);
  mpEncodeMapHeader(&out, st->nCount);
  mpBufAppend(&out, st->aBuf + st->nStart, st->nBuf - st->nStart);
  mpReturnBuf(ctx, &out);
  if(isFinal) mpAggFreeState(st);
}

static void msgpackGroupObjectFinal(sqlite3_context *ctx){
  msgpackGroupObjectFinalize(ctx,1);
}
static void msgpackGroupObjectValue(sqlite3_context *ctx){
  msgpackGroupObjectFinalize(ctx,0);
}
static void msgpackGroupObjectInverse(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpAggState *st=(MpAggState*)sqlite3_aggregate_context(ctx,0);
  (void)argc; (void)argv;
  if(st && st->nCount>0){
    /* Advance past key + value */
    u32 live = st->nBuf - st->nStart;
    u32 skip=mpSkipOne(st->aBuf + st->nStart, live, 0);
    if(skip) skip=mpSkipOne(st->aBuf + st->nStart, live, skip);
    if(skip && skip<=live){
      st->nStart += skip;
      st->nCount--;
      mpAggMaybeCompact(st);
    }
  }
}


/*
** -------------------------------------------------------
** Phase 7: Table-Valued Functions — msgpack_each / msgpack_tree
** -------------------------------------------------------
*/

/* Column indices */
#define MPVTAB_KEY      0
#define MPVTAB_VALUE    1
#define MPVTAB_TYPE     2
#define MPVTAB_ATOM     3
#define MPVTAB_ID       4
#define MPVTAB_PARENT   5
#define MPVTAB_FULLKEY  6
#define MPVTAB_PATH     7
#define MPVTAB_DATA     8   /* hidden */
#define MPVTAB_ROOT     9   /* hidden */

static const char *mpVtabSchema =
  "CREATE TABLE x("
  "  key,"
  "  value,"
  "  type     TEXT,"
  "  atom,"
  "  id       INTEGER,"
  "  parent   INTEGER,"
  "  fullkey  TEXT,"
  "  path     TEXT,"
  "  data     BLOB HIDDEN,"
  "  root     TEXT HIDDEN"
  ")";

typedef struct MpEachRow {
  u32 iOff, iEnd, iParent;   /* 0xffffffff = no parent */
  int keyType;               /* 0=root, 1=array-idx, 2=map-key */
  i64 iKey;
  const u8 *zKey; u32 nKey;  /* pointer into aBlob — valid while cursor open */
  char *zFullKey, *zParentPath;
} MpEachRow;

typedef struct MpEachVtab {
  sqlite3_vtab base;
  int bRecursive;
} MpEachVtab;

typedef struct MpEachCursor {
  sqlite3_vtab_cursor base;
  int bRecursive;
  u8  *aBlob; u32 nBlob, nBlobAlloc;
  u8   aBlobInline[256];
  /* Materialized rows (used for recursive msgpack_tree) */
  MpEachRow *aRows; int nRows, nAlloc, iCur;
  /* Zero-alloc streaming state (used for flat msgpack_each) */
  u8   bStreaming, sIsArr, sIsMap, sEof;
  u32  sCont, sCount, sIdx, sCurOff, sValOff, sValEnd;
  const u8 *sKey; u32 sKeyLen;
  char *zBase; u32 nBase, nBaseAlloc;
  char  zBaseInline[64];
} MpEachCursor;

static void mpVtabFreeRows(MpEachCursor *p){
  int i;
  for(i=0;i<p->nRows;i++){
    sqlite3_free(p->aRows[i].zFullKey);
    sqlite3_free(p->aRows[i].zParentPath);
  }
  sqlite3_free(p->aRows); p->aRows=0; p->nRows=0; p->nAlloc=0;
}

static void mpEachAdvance(MpEachCursor *p){
  const u8 *a = p->aBlob;
  u32 n = p->nBlob;
  if( p->sIdx >= p->sCount || p->sCurOff >= n ){
    p->sEof = 1;
    return;
  }
  if( p->sIsArr ){
    u32 cEnd = mpSkipOne(a, n, p->sCurOff);
    if( !cEnd ){ p->sEof = 1; return; }
    p->sValOff = p->sCurOff;
    p->sValEnd = cEnd;
    p->sCurOff = cEnd;
    p->sKey    = 0;
    p->sKeyLen = 0;
  } else {
    u32 cur = p->sCurOff;
    u8 kb = a[cur];
    const u8 *zKey = 0;
    u32 nKey = 0, vOff, pEnd;
    if( kb>=0xa0 && kb<=0xbf ){
      nKey = kb & 0x1f;
      if( cur + 1 + nKey <= n ) zKey = a + cur + 1;
      vOff = (cur + 1 + nKey <= n) ? cur + 1 + nKey : 0;
    } else if( kb==MP_STR8 && cur+2<=n ){
      nKey = a[cur+1];
      if( cur + 2 + nKey <= n ) zKey = a + cur + 2;
      vOff = (cur + 2 + nKey <= n) ? cur + 2 + nKey : 0;
    } else if( kb==MP_STR16 && cur+3<=n ){
      nKey = mpRead16(a+cur+1);
      if( nKey <= n - (cur + 3) ) zKey = a + cur + 3;
      vOff = (nKey <= n - (cur + 3)) ? cur + 3 + nKey : 0;
    } else if( kb==MP_STR32 && cur+5<=n ){
      nKey = mpRead32(a+cur+1);
      if( nKey <= n - (cur + 5) ) zKey = a + cur + 5;
      vOff = (nKey <= n - (cur + 5)) ? cur + 5 + nKey : 0;
    } else {
      vOff = mpSkipOne(a, n, cur);
    }
    if( !vOff ){ p->sEof = 1; return; }
    pEnd = mpSkipOne(a, n, vOff);
    if( !pEnd ){ p->sEof = 1; return; }
    p->sValOff = vOff;
    p->sValEnd = pEnd;
    p->sCurOff = pEnd;
    p->sKey    = zKey;
    p->sKeyLen = nKey;
  }
}

static int mpVtabEachInitStream(MpEachCursor *p, u32 iCont, const char *zBase){
  const u8 *a = p->aBlob;
  u32 n = p->nBlob;
  u32 baseLen = (u32)strlen(zBase);
  p->bStreaming = 1;
  p->sIsArr = 0; p->sIsMap = 0; p->sEof = 1;
  p->sCont = iCont; p->sCount = 0; p->sIdx = 0;
  p->sCurOff = 0; p->sValOff = 0; p->sValEnd = 0;
  p->sKey = 0; p->sKeyLen = 0;

  if( baseLen + 1 <= sizeof(p->zBaseInline) ){
    memcpy(p->zBaseInline, zBase, baseLen + 1);
    p->zBase = p->zBaseInline;
    p->nBase = baseLen;
  } else {
    if( baseLen + 1 > p->nBaseAlloc ){
      char *nb = sqlite3_realloc(p->zBase == p->zBaseInline ? 0 : p->zBase, baseLen + 1);
      if( !nb ) return SQLITE_NOMEM;
      p->zBase = nb;
      p->nBaseAlloc = baseLen + 1;
    }
    memcpy(p->zBase, zBase, baseLen + 1);
    p->nBase = baseLen;
  }

  if( iCont >= n ) return SQLITE_OK;
  {
    u8 b = a[iCont];
    u32 count = 0, dataOff = 0;
    if( b>=0x90 && b<=0x9f )           { p->sIsArr=1; count=b&0x0f;            dataOff=iCont+1; }
    else if( b==MP_ARRAY16&&iCont+3<=n){ p->sIsArr=1; count=mpRead16(a+iCont+1); dataOff=iCont+3; }
    else if( b==MP_ARRAY32&&iCont+5<=n){ p->sIsArr=1; count=mpRead32(a+iCont+1); dataOff=iCont+5; }
    else if( b>=0x80 && b<=0x8f )      { p->sIsMap=1; count=b&0x0f;            dataOff=iCont+1; }
    else if( b==MP_MAP16&&iCont+3<=n ) { p->sIsMap=1; count=mpRead16(a+iCont+1); dataOff=iCont+3; }
    else if( b==MP_MAP32&&iCont+5<=n ) { p->sIsMap=1; count=mpRead32(a+iCont+1); dataOff=iCont+5; }
    if( !p->sIsArr && !p->sIsMap ) return SQLITE_OK;
    p->sCount  = count;
    p->sCurOff = dataOff;
    p->sEof    = 0;
    mpEachAdvance(p);
  }
  return SQLITE_OK;
}

static int mpVtabAddRow(
  MpEachCursor *p,
  u32 iOff, u32 iEnd, u32 iParent,
  int keyType, i64 iKey,
  const u8 *zKey, u32 nKey,
  const char *zFull, const char *zPar
){
  MpEachRow *r;
  if(p->nRows>=p->nAlloc){
    int nN=p->nAlloc?p->nAlloc*2:16;
    MpEachRow *a=sqlite3_realloc(p->aRows,nN*sizeof(MpEachRow));
    if(!a) return SQLITE_NOMEM;
    p->aRows=a; p->nAlloc=nN;
  }
  r=&p->aRows[p->nRows++];
  r->iOff=iOff; r->iEnd=iEnd; r->iParent=iParent;
  r->keyType=keyType; r->iKey=iKey; r->zKey=zKey; r->nKey=nKey;
  r->zFullKey    =sqlite3_mprintf("%s",zFull?zFull:"$");
  r->zParentPath =sqlite3_mprintf("%s",zPar ?zPar :"$");
  if(!r->zFullKey||!r->zParentPath){
    sqlite3_free(r->zFullKey); sqlite3_free(r->zParentPath); p->nRows--;
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

/* Forward declaration */
static int mpVtabTreeWalk(MpEachCursor*,u32,u32,const char*,const char*,int,int,i64,const u8*,u32);

/* DFS pre-order walk for msgpack_tree */
static int mpVtabTreeWalk(
  MpEachCursor *p, u32 iOff, u32 iParent,
  const char *zFull, const char *zParPath,
  int depth, int keyType, i64 iKey, const u8 *zKey, u32 nKey
){
  const u8 *a=p->aBlob; u32 n=p->nBlob, j;
  int isArr=0,isMap=0; u32 count=0,dataOff=0;
  u8 b;
  if(depth>64||iOff>=n) return SQLITE_OK;
  u32 iEnd=mpSkipOne(a,n,iOff); if(!iEnd) return SQLITE_OK;

  /* Yield this element */
  int rc=mpVtabAddRow(p,iOff,iEnd,iParent,keyType,iKey,zKey,nKey,zFull,zParPath);
  if(rc) return rc;

  b=a[iOff];
  if(b>=0x90&&b<=0x9f)          {isArr=1;count=b&0x0f;        dataOff=iOff+1;}
  else if(b==MP_ARRAY16&&iOff+3<=n){isArr=1;count=mpRead16(a+iOff+1);dataOff=iOff+3;}
  else if(b==MP_ARRAY32&&iOff+5<=n){isArr=1;count=mpRead32(a+iOff+1);dataOff=iOff+5;}
  else if(b>=0x80&&b<=0x8f)     {isMap=1;count=b&0x0f;        dataOff=iOff+1;}
  else if(b==MP_MAP16&&iOff+3<=n)  {isMap=1;count=mpRead16(a+iOff+1);dataOff=iOff+3;}
  else if(b==MP_MAP32&&iOff+5<=n)  {isMap=1;count=mpRead32(a+iOff+1);dataOff=iOff+5;}
  if(!isArr&&!isMap) return SQLITE_OK;

  u32 cur=dataOff;
  for(j=0;j<count;j++){
    if(cur>=n) break;
    if(isArr){
      u32 cEnd=mpSkipOne(a,n,cur); if(!cEnd) break;
      char *zC=sqlite3_mprintf("%s[%u]",zFull,j); if(!zC) return SQLITE_NOMEM;
      rc=mpVtabTreeWalk(p,cur,iOff,zC,zFull,depth+1,1,(i64)j,0,0);
      sqlite3_free(zC); if(rc) return rc; cur=cEnd;
    } else {
      u8 kb=a[cur]; const u8 *zCKey=0; u32 nCKey=0;
      if(kb>=0xa0&&kb<=0xbf)         {nCKey=kb&0x1f;           zCKey=a+cur+1;}
      else if(kb==MP_STR8 &&cur+2<=n){nCKey=a[cur+1];           zCKey=a+cur+2;}
      else if(kb==MP_STR16&&cur+3<=n){nCKey=mpRead16(a+cur+1);  zCKey=a+cur+3;}
      else if(kb==MP_STR32&&cur+5<=n){nCKey=mpRead32(a+cur+1);  zCKey=a+cur+5;}
      u32 vOff=mpSkipOne(a,n,cur); if(!vOff) break;
      u32 pEnd=mpSkipOne(a,n,vOff); if(!pEnd) break;
      char *zC=zCKey?sqlite3_mprintf("%s.%.*s",zFull,(int)nCKey,(const char*)zCKey)
                    :sqlite3_mprintf("%s.?",zFull);
      if(!zC) return SQLITE_NOMEM;
      rc=mpVtabTreeWalk(p,vOff,iOff,zC,zFull,depth+1,2,0,zCKey,nCKey);
      sqlite3_free(zC); if(rc) return rc; cur=pEnd;
    }
  }
  return SQLITE_OK;
}

/* ---- sqlite3_module callbacks ---- */

static int mpVtabConnect(
  sqlite3 *db, void *pAux, int argc, const char *const *argv,
  sqlite3_vtab **ppVtab, char **pzErr
){
  (void)argc;(void)argv;(void)pzErr;
  MpEachVtab *pNew=sqlite3_malloc(sizeof(MpEachVtab));
  if(!pNew) return SQLITE_NOMEM;
  memset(pNew,0,sizeof(*pNew));
  pNew->bRecursive=(int)(intptr_t)pAux;
  int rc=sqlite3_declare_vtab(db,mpVtabSchema);
  if(rc){sqlite3_free(pNew);return rc;}
  *ppVtab=(sqlite3_vtab*)pNew; return SQLITE_OK;
}
static int mpVtabDisconnect(sqlite3_vtab *p){sqlite3_free(p);return SQLITE_OK;}

static int mpVtabBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pIdx){
  int i; (void)pVtab;
  for(i=0;i<pIdx->nConstraint;i++){
    struct sqlite3_index_constraint *c=&pIdx->aConstraint[i];
    if(!c->usable) continue;
    if(c->iColumn==MPVTAB_DATA&&c->op==SQLITE_INDEX_CONSTRAINT_EQ)
      {pIdx->aConstraintUsage[i].argvIndex=1;pIdx->aConstraintUsage[i].omit=1;}
    if(c->iColumn==MPVTAB_ROOT&&c->op==SQLITE_INDEX_CONSTRAINT_EQ)
      {pIdx->aConstraintUsage[i].argvIndex=2;pIdx->aConstraintUsage[i].omit=1;}
  }
  pIdx->estimatedCost=10.0; pIdx->estimatedRows=10; return SQLITE_OK;
}

static int mpVtabOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  MpEachCursor *pCur=sqlite3_malloc(sizeof(MpEachCursor));
  if(!pCur) return SQLITE_NOMEM;
  memset(pCur,0,sizeof(*pCur));
  pCur->bRecursive=((MpEachVtab*)pVtab)->bRecursive;
  pCur->aBlob = pCur->aBlobInline;
  pCur->zBase = pCur->zBaseInline;
  pCur->zBaseInline[0] = '$';
  pCur->zBaseInline[1] = '\0';
  pCur->nBase = 1;
  *ppCursor=(sqlite3_vtab_cursor*)pCur; return SQLITE_OK;
}

static int mpVtabClose(sqlite3_vtab_cursor *pCursor){
  MpEachCursor *p=(MpEachCursor*)pCursor;
  mpVtabFreeRows(p);
  if( p->aBlob && p->aBlob != p->aBlobInline ) sqlite3_free(p->aBlob);
  if( p->zBase && p->zBase != p->zBaseInline ) sqlite3_free(p->zBase);
  sqlite3_free(p);
  return SQLITE_OK;
}

static int mpVtabFilter(
  sqlite3_vtab_cursor *pCursor, int idxNum, const char *idxStr,
  int argc, sqlite3_value **argv
){
  MpEachCursor *pCur=(MpEachCursor*)pCursor;
  (void)idxNum;(void)idxStr;
  if( pCur->nRows > 0 ) mpVtabFreeRows(pCur);
  pCur->nBlob=0; pCur->iCur=0;
  pCur->bStreaming=0; pCur->sEof=1;
  if(argc<1||sqlite3_value_type(argv[0])!=SQLITE_BLOB) return SQLITE_OK;
  const u8 *aD=(const u8*)sqlite3_value_blob(argv[0]);
  u32 nD=(u32)sqlite3_value_bytes(argv[0]);
  if( nD <= sizeof(pCur->aBlobInline) ){
    if( pCur->aBlob != pCur->aBlobInline ){
      sqlite3_free(pCur->aBlob);
      pCur->aBlob = pCur->aBlobInline;
      pCur->nBlobAlloc = 0;
    }
    if( nD ) memcpy(pCur->aBlobInline, aD, nD);
  } else {
    if( nD > pCur->nBlobAlloc ){
      u8 *nb = sqlite3_realloc(pCur->aBlob == pCur->aBlobInline ? 0 : pCur->aBlob, nD);
      if( !nb ) return SQLITE_NOMEM;
      pCur->aBlob = nb;
      pCur->nBlobAlloc = nD;
    }
    memcpy(pCur->aBlob, aD, nD);
  }
  pCur->nBlob=nD;

  u32 iRoot=0; const char *zBase="$";
  if(argc>=2&&sqlite3_value_type(argv[1])!=SQLITE_NULL){
    const char *zPath=(const char*)sqlite3_value_text(argv[1]);
    if(zPath&&zPath[0]=='$'){
      u32 iEnd=0;
      if(mpLookup(pCur->aBlob,nD,0,zPath,&iRoot,&iEnd)==SQLITE_OK) zBase=zPath;
    }
  }
  return pCur->bRecursive
    ? mpVtabTreeWalk(pCur,iRoot,0xffffffff,zBase,zBase,0,0,0,0,0)
    : mpVtabEachInitStream(pCur,iRoot,zBase);
}

static int mpVtabNext(sqlite3_vtab_cursor *pCursor){
  MpEachCursor *p=(MpEachCursor*)pCursor;
  if( p->bStreaming ){
    p->sIdx++;
    mpEachAdvance(p);
  } else {
    p->iCur++;
  }
  return SQLITE_OK;
}
static int mpVtabEof(sqlite3_vtab_cursor *pCursor){
  MpEachCursor *p=(MpEachCursor*)pCursor;
  return p->bStreaming ? (int)p->sEof : (p->iCur>=p->nRows);
}
static int mpVtabRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  MpEachCursor *p=(MpEachCursor*)pCursor;
  *pRowid = p->bStreaming ? (sqlite3_int64)p->sIdx : (sqlite3_int64)p->iCur;
  return SQLITE_OK;
}

static int mpVtabColumn(sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int iCol){
  MpEachCursor *p=(MpEachCursor*)pCursor;
  const u8 *a=p->aBlob; u32 n=p->nBlob;
  if( p->bStreaming ){
    if( p->sEof ){ sqlite3_result_null(ctx); return SQLITE_OK; }
    switch(iCol){
      case MPVTAB_KEY:
        if( p->sIsArr )     sqlite3_result_int64(ctx, (i64)p->sIdx);
        else if( p->sKey )  sqlite3_result_text(ctx, (const char*)p->sKey, (int)p->sKeyLen, SQLITE_TRANSIENT);
        else                sqlite3_result_null(ctx);
        break;
      case MPVTAB_VALUE:  mpReturnElement(ctx, a, n, p->sValOff, p->sValEnd); break;
      case MPVTAB_TYPE:   sqlite3_result_text(ctx, mpGetTypeStr(a, n, p->sValOff), -1, SQLITE_STATIC); break;
      case MPVTAB_ATOM: {
        u8 b = (p->sValOff < n) ? a[p->sValOff] : 0;
        int isCont = (b>=0x90&&b<=0x9f) || b==MP_ARRAY16 || b==MP_ARRAY32
                  || (b>=0x80&&b<=0x8f) || b==MP_MAP16   || b==MP_MAP32;
        if( isCont ) sqlite3_result_null(ctx);
        else mpReturnElement(ctx, a, n, p->sValOff, p->sValEnd);
        break;
      }
      case MPVTAB_ID:     sqlite3_result_int64(ctx, (i64)p->sValOff); break;
      case MPVTAB_PARENT: sqlite3_result_int64(ctx, (i64)p->sCont);   break;
      case MPVTAB_FULLKEY: {
        char tmp[128];
        if( p->sIsArr ){
          sqlite3_snprintf(sizeof(tmp), tmp, "%.*s[%u]", (int)p->nBase, p->zBase, p->sIdx);
          if( p->nBase + 16 < sizeof(tmp) ){
            sqlite3_result_text(ctx, tmp, -1, SQLITE_TRANSIENT);
          } else {
            char *zF = sqlite3_mprintf("%s[%u]", p->zBase, p->sIdx);
            if( zF ) sqlite3_result_text(ctx, zF, -1, sqlite3_free);
            else sqlite3_result_error_nomem(ctx);
          }
        } else if( p->sKey ){
          u32 need = p->nBase + 1 + p->sKeyLen;
          if( need < sizeof(tmp) ){
            memcpy(tmp, p->zBase, p->nBase);
            tmp[p->nBase] = '.';
            memcpy(tmp + p->nBase + 1, p->sKey, p->sKeyLen);
            sqlite3_result_text(ctx, tmp, (int)need, SQLITE_TRANSIENT);
          } else {
            char *zF = sqlite3_mprintf("%s.%.*s", p->zBase, (int)p->sKeyLen, (const char*)p->sKey);
            if( zF ) sqlite3_result_text(ctx, zF, -1, sqlite3_free);
            else sqlite3_result_error_nomem(ctx);
          }
        } else {
          u32 need = p->nBase + 2;
          if( need < sizeof(tmp) ){
            memcpy(tmp, p->zBase, p->nBase);
            tmp[p->nBase] = '.'; tmp[p->nBase+1] = '?';
            sqlite3_result_text(ctx, tmp, (int)need, SQLITE_TRANSIENT);
          } else {
            char *zF = sqlite3_mprintf("%s.?", p->zBase);
            if( zF ) sqlite3_result_text(ctx, zF, -1, sqlite3_free);
            else sqlite3_result_error_nomem(ctx);
          }
        }
        break;
      }
      case MPVTAB_PATH:   sqlite3_result_text(ctx, p->zBase, (int)p->nBase, SQLITE_TRANSIENT); break;
      default: sqlite3_result_null(ctx);
    }
    return SQLITE_OK;
  }

  if(p->iCur>=p->nRows){sqlite3_result_null(ctx);return SQLITE_OK;}
  MpEachRow *r=&p->aRows[p->iCur];
  const char *t;
  switch(iCol){
    case MPVTAB_KEY:
      if(r->keyType==0)      sqlite3_result_null(ctx);
      else if(r->keyType==1) sqlite3_result_int64(ctx,r->iKey);
      else if(r->zKey)       sqlite3_result_text(ctx,(const char*)r->zKey,(int)r->nKey,SQLITE_TRANSIENT);
      else                   sqlite3_result_null(ctx);
      break;
    case MPVTAB_VALUE:  mpReturnElement(ctx,a,n,r->iOff,r->iEnd); break;
    case MPVTAB_TYPE:   sqlite3_result_text(ctx,mpGetTypeStr(a,n,r->iOff),-1,SQLITE_STATIC); break;
    case MPVTAB_ATOM:
      t=mpGetTypeStr(a,n,r->iOff);
      if(strcmp(t,"array")==0||strcmp(t,"map")==0) sqlite3_result_null(ctx);
      else mpReturnElement(ctx,a,n,r->iOff,r->iEnd);
      break;
    case MPVTAB_ID:     sqlite3_result_int64(ctx,(i64)r->iOff); break;
    case MPVTAB_PARENT:
      if(r->iParent==0xffffffff) sqlite3_result_null(ctx);
      else sqlite3_result_int64(ctx,(i64)r->iParent);
      break;
    case MPVTAB_FULLKEY: sqlite3_result_text(ctx,r->zFullKey,-1,SQLITE_TRANSIENT);    break;
    case MPVTAB_PATH:    sqlite3_result_text(ctx,r->zParentPath,-1,SQLITE_TRANSIENT); break;
    default: sqlite3_result_null(ctx);
  }
  return SQLITE_OK;
}

static sqlite3_module mpVtabModule = {
  0,0, mpVtabConnect, mpVtabBestIndex, mpVtabDisconnect, 0,
  mpVtabOpen, mpVtabClose, mpVtabFilter, mpVtabNext,
  mpVtabEof, mpVtabColumn, mpVtabRowid,
  0,0,0,0,0,0,0,0,0,0,0
};

/* ── msgpack_version() ───────────────────────────────────────────────────── */

static void msgpackVersionFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  (void)argc; (void)argv;
  sqlite3_result_text(ctx, SQLITE_MSGPACK_VERSION, -1, SQLITE_STATIC);
}

/*
** ============================================================
** Phase 8: Schema Validation — msgpack_schema_validate(mp, schema)
** ============================================================
*/

/* Read an integer value from msgpack at offset i. Returns 1 on success. */
static int mpReadInt64At(const u8 *a, u32 n, u32 i, i64 *pOut){
  u8 b;
  if( i>=n ) return 0;
  b = a[i];
  if( b<=0x7f ){ *pOut=(i64)b; return 1; }
  if( b>=0xe0 ){ *pOut=(i64)(signed char)b; return 1; }
  switch( b ){
    case MP_UINT8:  if(i+2<=n){ *pOut=(i64)a[i+1]; return 1; } break;
    case MP_UINT16: if(i+3<=n){ *pOut=(i64)mpRead16(a+i+1); return 1; } break;
    case MP_UINT32: if(i+5<=n){ *pOut=(i64)mpRead32(a+i+1); return 1; } break;
    case MP_UINT64: if(i+9<=n){ *pOut=(i64)mpRead64(a+i+1); return 1; } break;
    case MP_INT8:   if(i+2<=n){ *pOut=(i64)(signed char)a[i+1]; return 1; } break;
    case MP_INT16:  if(i+3<=n){ *pOut=(i64)(short)(int)mpRead16(a+i+1); return 1; } break;
    case MP_INT32:  if(i+5<=n){ *pOut=(i64)(int)mpRead32(a+i+1); return 1; } break;
    case MP_INT64:  if(i+9<=n){ *pOut=(i64)mpRead64(a+i+1); return 1; } break;
    default: break;
  }
  return 0;
}

/* Read a numeric value as double from msgpack at offset i. Returns 1 on success. */
static int mpReadDoubleAt(const u8 *a, u32 n, u32 i, double *pOut){
  i64 iv;
  u8 b;
  if( i>=n ) return 0;
  b = a[i];
  if( b==MP_FLOAT32 && i+5<=n ){
    u32 bits=mpRead32(a+i+1); float f; memcpy(&f,&bits,4);
    *pOut=(double)f; return 1;
  }
  if( b==MP_FLOAT64 && i+9<=n ){
    u64 bits=mpRead64(a+i+1); double d; memcpy(&d,&bits,8);
    *pOut=d; return 1;
  }
  if( mpReadInt64At(a,n,i,&iv) ){
    *pOut=(double)iv; return 1;
  }
  return 0;
}

/* Read a string pointer and length from msgpack at offset i. Returns 1 on success. */
static int mpReadStringAt(const u8 *a, u32 n, u32 i, const char **pStr, u32 *pLen){
  u8 b;
  u32 sLen, sOff;
  if( i>=n ) return 0;
  b = a[i];
  if( b>=0xa0 && b<=0xbf ){ sLen=b&0x1f; sOff=i+1; }
  else if( b==MP_STR8  && i+2<=n ){ sLen=a[i+1]; sOff=i+2; }
  else if( b==MP_STR16 && i+3<=n ){ sLen=mpRead16(a+i+1); sOff=i+3; }
  else if( b==MP_STR32 && i+5<=n ){ sLen=mpRead32(a+i+1); sOff=i+5; }
  else return 0;
  if( sOff>n || sLen>n-sOff ) return 0;
  *pLen = sLen;
  *pStr = (const char*)(a+sOff);
  return 1;
}

/* Get array element count and data offset. Returns 1 on success. */
static int mpArrayInfo(const u8 *a, u32 n, u32 i, u32 *pCount, u32 *pDataOff){
  u8 b;
  if( i>=n ) return 0;
  b = a[i];
  if( b>=0x90 && b<=0x9f ){ *pCount=b&0x0f; *pDataOff=i+1; return 1; }
  if( b==MP_ARRAY16 && i+3<=n ){ *pCount=mpRead16(a+i+1); *pDataOff=i+3; return 1; }
  if( b==MP_ARRAY32 && i+5<=n ){ *pCount=mpRead32(a+i+1); *pDataOff=i+5; return 1; }
  return 0;
}

/* Get map pair count and data offset. Returns 1 on success. */
static int mpMapInfo(const u8 *a, u32 n, u32 i, u32 *pCount, u32 *pDataOff){
  u8 b;
  if( i>=n ) return 0;
  b = a[i];
  if( b>=0x80 && b<=0x8f ){ *pCount=b&0x0f; *pDataOff=i+1; return 1; }
  if( b==MP_MAP16 && i+3<=n ){ *pCount=mpRead16(a+i+1); *pDataOff=i+3; return 1; }
  if( b==MP_MAP32 && i+5<=n ){ *pCount=mpRead32(a+i+1); *pDataOff=i+5; return 1; }
  return 0;
}

/* Find a string key in a msgpack map. Returns offset to value, or 0 if not found. */
static u32 mpMapFindKey(const u8 *a, u32 n, u32 iMap, const char *key, u32 keyLen){
  u32 count, off, j;
  if( !mpMapInfo(a,n,iMap,&count,&off) ) return 0;
  for( j=0; j<count; j++ ){
    const char *kStr; u32 kLen;
    u32 valOff = mpSkipOne(a,n,off);
    if( !valOff || valOff>=n ) return 0;
    if( mpReadStringAt(a,n,off,&kStr,&kLen)
        && kLen==keyLen && memcmp(kStr,key,keyLen)==0 ){
      return valOff;
    }
    off = mpSkipOne(a,n,valOff);
    if( !off && j<count-1 ) return 0;
  }
  return 0;
}

/* Count UTF-8 codepoints in a byte string */
static u32 mpUtf8CpCount(const char *s, u32 nBytes){
  u32 count=0, i;
  for( i=0; i<nBytes; ){
    u8 b=(u8)s[i];
    if( b<0x80 ) i+=1;
    else if( (b&0xe0)==0xc0 ) i+=2;
    else if( (b&0xf0)==0xe0 ) i+=3;
    else if( (b&0xf8)==0xf0 ) i+=4;
    else i+=1;
    count++;
  }
  return count;
}

/* Check if a msgpack data type matches a schema type name */
static int mpSchemaTypeMatch(const char *dataType, const char *schemaType, u32 stLen){
  u32 dtLen;
  if( stLen==3 && memcmp(schemaType,"any",3)==0 ) return 1;
  if( stLen==4 && memcmp(schemaType,"bool",4)==0 ){
    return (strcmp(dataType,"true")==0 || strcmp(dataType,"false")==0);
  }
  /* "number" is an alias for integer or real (mirrors JSON Schema) */
  if( stLen==6 && memcmp(schemaType,"number",6)==0 ){
    return (strcmp(dataType,"integer")==0 || strcmp(dataType,"real")==0);
  }
  dtLen=(u32)strlen(dataType);
  return (dtLen==stLen && memcmp(dataType,schemaType,dtLen)==0);
}

/* Compare two msgpack values for equality (byte-level on encoded form) */
static int mpValuesEqual(
  const u8 *a1, u32 n1, u32 i1,
  const u8 *a2, u32 n2, u32 i2
){
  u32 end1=mpSkipOne(a1,n1,i1);
  u32 end2=mpSkipOne(a2,n2,i2);
  u32 len1, len2;
  if( !end1 || !end2 ) return 0;
  len1=end1-i1;
  len2=end2-i2;
  if( len1!=len2 ) return 0;
  return memcmp(a1+i1,a2+i2,len1)==0;
}

/*
** Core recursive schema validator.
** Returns 1 if data at iData conforms to schema at iSchema, 0 otherwise.
*/
static int mpSchemaValidateAt(
  const u8 *data, u32 nData, u32 iData,
  const u8 *schema, u32 nSchema, u32 iSchema,
  int depth
){
  const char *dataType;
  u32 off;

  if( depth>MP_MAX_DEPTH ) return 0;
  if( iSchema>=nSchema ) return 1;

  /* Boolean schema: true → always valid, false → never valid */
  if( schema[iSchema]==MP_TRUE ) return 1;
  if( schema[iSchema]==MP_FALSE ) return 0;

  /* Schema must be a map; empty or non-map schema validates anything */
  { u32 sCount, sOff;
    if( !mpMapInfo(schema,nSchema,iSchema,&sCount,&sOff) ) return 1;
    if( sCount==0 ) return 1;
  }

  dataType = mpGetTypeStr(data,nData,iData);

  /* ── "type" keyword ───────────────────────────────────────────── */
  off = mpMapFindKey(schema,nSchema,iSchema,"type",4);
  if( off ){
    const char *tStr; u32 tLen;
    if( mpReadStringAt(schema,nSchema,off,&tStr,&tLen) ){
      if( !mpSchemaTypeMatch(dataType,tStr,tLen) ) return 0;
    } else {
      u32 tCount, tDataOff;
      if( mpArrayInfo(schema,nSchema,off,&tCount,&tDataOff) ){
        int matched=0; u32 j, cur=tDataOff;
        for( j=0; j<tCount && !matched; j++ ){
          const char *ts; u32 tsLen;
          if( mpReadStringAt(schema,nSchema,cur,&ts,&tsLen) ){
            if( mpSchemaTypeMatch(dataType,ts,tsLen) ) matched=1;
          }
          cur=mpSkipOne(schema,nSchema,cur);
          if( !cur ) break;
        }
        if( !matched ) return 0;
      }
    }
  }

  /* ── "const" keyword ──────────────────────────────────────────── */
  off = mpMapFindKey(schema,nSchema,iSchema,"const",5);
  if( off ){
    if( !mpValuesEqual(data,nData,iData,schema,nSchema,off) ) return 0;
  }

  /* ── "enum" keyword ───────────────────────────────────────────── */
  off = mpMapFindKey(schema,nSchema,iSchema,"enum",4);
  if( off ){
    u32 eCount, eDataOff;
    if( mpArrayInfo(schema,nSchema,off,&eCount,&eDataOff) ){
      int matched=0; u32 j, cur=eDataOff;
      for( j=0; j<eCount && !matched; j++ ){
        if( mpValuesEqual(data,nData,iData,schema,nSchema,cur) ) matched=1;
        cur=mpSkipOne(schema,nSchema,cur);
        if( !cur ) break;
      }
      if( !matched ) return 0;
    }
  }

  /* ── Numeric constraints (integer and real) ───────────────────── */
  if( strcmp(dataType,"integer")==0 || strcmp(dataType,"real")==0 ){
    double dv;
    if( mpReadDoubleAt(data,nData,iData,&dv) ){
      double sv;
      off = mpMapFindKey(schema,nSchema,iSchema,"minimum",7);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv<sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"maximum",7);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv>sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"exclusiveMinimum",16);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv<=sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"exclusiveMaximum",16);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv>=sv ) return 0;
      }
    }
  }

  /* ── Timestamp constraints ────────────────────────────────────── */
  if( strcmp(dataType,"timestamp")==0 ){
    i64 tsec; u32 tnsec;
    if( mpDecodeTimestamp(data,nData,iData,&tsec,&tnsec) ){
      double dv = (double)tsec + (double)tnsec * 1e-9;
      double sv;
      off = mpMapFindKey(schema,nSchema,iSchema,"minimum",7);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv<sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"maximum",7);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv>sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"exclusiveMinimum",16);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv<=sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"exclusiveMaximum",16);
      if( off && mpReadDoubleAt(schema,nSchema,off,&sv) ){
        if( dv>=sv ) return 0;
      }
    }
  }

  /* ── Text constraints ─────────────────────────────────────────── */
  if( strcmp(dataType,"text")==0 ){
    const char *str; u32 strLen;
    if( mpReadStringAt(data,nData,iData,&str,&strLen) ){
      i64 sv;
      off = mpMapFindKey(schema,nSchema,iSchema,"minLength",9);
      if( off && mpReadInt64At(schema,nSchema,off,&sv) ){
        if( (i64)mpUtf8CpCount(str,strLen)<sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"maxLength",9);
      if( off && mpReadInt64At(schema,nSchema,off,&sv) ){
        if( (i64)mpUtf8CpCount(str,strLen)>sv ) return 0;
      }
    }
  }

  /* ── Blob (bin) size constraints ─────────────────────────────── */
  if( strcmp(dataType,"blob")==0 ){
    u8 b2 = data[iData];
    u32 bLen = 0;
    int bOk = 0;
    if( b2==MP_BIN8  && iData+2<=nData ){ bLen=data[iData+1];           bOk=1; }
    else if( b2==MP_BIN16 && iData+3<=nData ){ bLen=mpRead16(data+iData+1); bOk=1; }
    else if( b2==MP_BIN32 && iData+5<=nData ){ bLen=mpRead32(data+iData+1); bOk=1; }
    if( bOk ){
      i64 sv;
      off = mpMapFindKey(schema,nSchema,iSchema,"minBytes",8);
      if( off && mpReadInt64At(schema,nSchema,off,&sv) ){
        if( (i64)bLen<sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"maxBytes",8);
      if( off && mpReadInt64At(schema,nSchema,off,&sv) ){
        if( (i64)bLen>sv ) return 0;
      }
    }
  }

  /* ── Array constraints ────────────────────────────────────────── */
  if( strcmp(dataType,"array")==0 ){
    u32 aCount, aDataOff;
    if( mpArrayInfo(data,nData,iData,&aCount,&aDataOff) ){
      i64 sv;
      off = mpMapFindKey(schema,nSchema,iSchema,"minItems",8);
      if( off && mpReadInt64At(schema,nSchema,off,&sv) ){
        if( (i64)aCount<sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"maxItems",8);
      if( off && mpReadInt64At(schema,nSchema,off,&sv) ){
        if( (i64)aCount>sv ) return 0;
      }
      off = mpMapFindKey(schema,nSchema,iSchema,"items",5);
      if( off ){
        if( schema[off]==MP_FALSE ){
          if( aCount>0 ) return 0;
        } else if( schema[off]!=MP_TRUE ){
          u32 j, cur=aDataOff;
          for( j=0; j<aCount; j++ ){
            if( !mpSchemaValidateAt(data,nData,cur,schema,nSchema,off,depth+1) )
              return 0;
            cur=mpSkipOne(data,nData,cur);
            if( !cur && j<aCount-1 ) return 0;
          }
        }
      }
    }
  }

  /* ── Map constraints ──────────────────────────────────────────── */
  if( strcmp(dataType,"map")==0 ){
    u32 mCount, mDataOff;
    if( mpMapInfo(data,nData,iData,&mCount,&mDataOff) ){
      u32 propsOff, reqOff, addPropsOff;

      /* required: check that all required keys exist in data */
      reqOff = mpMapFindKey(schema,nSchema,iSchema,"required",8);
      if( reqOff ){
        u32 rCount, rDataOff;
        if( mpArrayInfo(schema,nSchema,reqOff,&rCount,&rDataOff) ){
          u32 j, cur=rDataOff;
          for( j=0; j<rCount; j++ ){
            const char *rKey; u32 rKeyLen;
            if( mpReadStringAt(schema,nSchema,cur,&rKey,&rKeyLen) ){
              if( !mpMapFindKey(data,nData,iData,rKey,rKeyLen) ) return 0;
            }
            cur=mpSkipOne(schema,nSchema,cur);
            if( !cur && j<rCount-1 ) return 0;
          }
        }
      }

      /* properties + additionalProperties: validate each data key/value */
      propsOff = mpMapFindKey(schema,nSchema,iSchema,"properties",10);
      addPropsOff = mpMapFindKey(schema,nSchema,iSchema,"additionalProperties",20);
      {
        u32 j, cur=mDataOff;
        for( j=0; j<mCount; j++ ){
          const char *kStr; u32 kLen;
          u32 valOff = mpSkipOne(data,nData,cur);
          if( !valOff ) return 0;

          if( mpReadStringAt(data,nData,cur,&kStr,&kLen) ){
            int isKnown = 0;
            if( propsOff ){
              u32 propSchema = mpMapFindKey(schema,nSchema,propsOff,kStr,kLen);
              if( propSchema ){
                isKnown = 1;
                if( !mpSchemaValidateAt(data,nData,valOff,
                      schema,nSchema,propSchema,depth+1) )
                  return 0;
              }
            }
            if( !isKnown && addPropsOff ){
              if( schema[addPropsOff]==MP_FALSE ) return 0;
              if( schema[addPropsOff]!=MP_TRUE ){
                if( !mpSchemaValidateAt(data,nData,valOff,
                      schema,nSchema,addPropsOff,depth+1) )
                  return 0;
              }
            }
          }

          cur = mpSkipOne(data,nData,valOff);
          if( !cur && j<mCount-1 ) return 0;
        }
      }
    }
  }

  return 1;
}

/* Schema cache for sqlite3_set_auxdata — avoids re-parsing constant schemas */
typedef struct MpSchemaCache {
  u8 *aSchema;
  u32 nSchema;
} MpSchemaCache;

static void mpSchemaCacheFree(void *p){
  MpSchemaCache *sc = (MpSchemaCache*)p;
  if( sc ){
    sqlite3_free(sc->aSchema);
    sqlite3_free(sc);
  }
}

/*
** msgpack_schema_validate(mp, schema)
**   Returns 1 if mp conforms to schema, 0 otherwise.
**   schema can be JSON text or a msgpack BLOB.
*/
static void msgpackSchemaValidateFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  const u8 *data;
  u32 nData;
  const u8 *schema = NULL;
  u32 nSchema = 0;
  int result;
  MpSchemaCache *cached;
  u8 *localSchema = NULL;

  (void)argc;

  /* First arg: msgpack data BLOB */
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0])!=SQLITE_BLOB ){
    sqlite3_result_int(ctx, 0); return;
  }
  data = (const u8*)sqlite3_value_blob(argv[0]);
  nData = (u32)sqlite3_value_bytes(argv[0]);
  if( !data || !nData ){ sqlite3_result_int(ctx, 0); return; }

  /* Second arg: schema (TEXT or BLOB) */
  if( sqlite3_value_type(argv[1])==SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }

  cached = (MpSchemaCache*)sqlite3_get_auxdata(ctx, 1);
  if( cached ){
    schema = cached->aSchema;
    nSchema = cached->nSchema;
  } else if( sqlite3_value_type(argv[1])==SQLITE_TEXT ){
    const char *zJson = (const char*)sqlite3_value_text(argv[1]);
    int nJson = sqlite3_value_bytes(argv[1]);
    MpBuf buf;
    MpJsonParser jp;
    u32 nParsed;

    if( !zJson ){ sqlite3_result_error_nomem(ctx); return; }
    mpBufInit(&buf, NULL);
    jp.z = zJson; jp.n = nJson; jp.i = 0;
    if( mpJpParseValue(&jp, &buf)!=SQLITE_OK ){
      mpBufReset(&buf);
      sqlite3_result_error(ctx,
        "msgpack_schema_validate: invalid JSON schema", -1);
      return;
    }
    localSchema = mpBufFinish(&buf, &nParsed);
    if( !localSchema ){ sqlite3_result_error_nomem(ctx); return; }
    schema = localSchema;
    nSchema = nParsed;
  } else if( sqlite3_value_type(argv[1])==SQLITE_BLOB ){
    schema = (const u8*)sqlite3_value_blob(argv[1]);
    nSchema = (u32)sqlite3_value_bytes(argv[1]);
  } else {
    sqlite3_result_error(ctx,
      "msgpack_schema_validate: schema must be TEXT or BLOB", -1);
    return;
  }

  if( !schema || !nSchema ){
    sqlite3_result_int(ctx, 0);
    sqlite3_free(localSchema);
    return;
  }

  result = mpSchemaValidateAt(data, nData, 0, schema, nSchema, 0, 0);
  sqlite3_result_int(ctx, result);

  /* Cache parsed schema for subsequent calls (copy to avoid ownership issues) */
  if( localSchema && !cached ){
    u8 *copy = (u8*)sqlite3_malloc(nSchema);
    if( copy ){
      MpSchemaCache *sc = (MpSchemaCache*)sqlite3_malloc(sizeof(MpSchemaCache));
      if( sc ){
        memcpy(copy, localSchema, nSchema);
        sc->aSchema = copy;
        sc->nSchema = nSchema;
        sqlite3_set_auxdata(ctx, 1, sc, mpSchemaCacheFree);
      } else {
        sqlite3_free(copy);
      }
    }
  }
  sqlite3_free(localSchema);
}

/*
** ============================================================
** Timestamp helpers (msgpack ext type -1, stored as byte 0xFF)
**
** Three wire formats per the msgpack timestamp spec:
**   ts32  fixext4 0xFF  — 4-byte uint32 seconds (no sub-second)
**   ts64  fixext8 0xFF  — 8-byte: top 30 bits nsec, bottom 34 bits sec
**   ts96  ext8(12) 0xFF — 4-byte int32 nsec + 8-byte int64 sec
** ============================================================
*/

/* Read the ext type byte of the element at offset i.
** Returns the byte value (0–255), or 256 on error / not an ext. */
static int mpExtGetTypeByte(const u8 *a, u32 n, u32 i){
  u8 b;
  if( i >= n ) return 256;
  b = a[i];
  if( b==MP_FIXEXT1  && i+2  <= n ) return a[i+1];
  if( b==MP_FIXEXT2  && i+3  <= n ) return a[i+1];
  if( b==MP_FIXEXT4  && i+5  <= n ) return a[i+1];
  if( b==MP_FIXEXT8  && i+9  <= n ) return a[i+1];
  if( b==MP_FIXEXT16 && i+17 <= n ) return a[i+1];
  if( b==MP_EXT8  && i+3 <= n ) return a[i+2];
  if( b==MP_EXT16 && i+4 <= n ) return a[i+3];
  if( b==MP_EXT32 && i+6 <= n ) return a[i+5];
  return 256;
}

/* Decode a timestamp ext at offset i into seconds + nanoseconds.
** Returns 1 on success, 0 if not a timestamp or malformed. */
static int mpDecodeTimestamp(const u8 *a, u32 n, u32 i, i64 *pSec, u32 *pNsec){
  u8 b;
  if( i >= n ) return 0;
  b = a[i];
  /* ts32: fixext4, type=0xFF, 4-byte uint32 seconds */
  if( b==MP_FIXEXT4 && i+6<=n && a[i+1]==MP_TIMESTAMP_TYPE ){
    *pSec  = (i64)mpRead32(a+i+2);
    *pNsec = 0;
    return 1;
  }
  /* ts64: fixext8, type=0xFF, top-30-bits nsec | bottom-34-bits sec */
  if( b==MP_FIXEXT8 && i+10<=n && a[i+1]==MP_TIMESTAMP_TYPE ){
    u64 v  = mpRead64(a+i+2);
    *pNsec = (u32)(v >> 34);
    *pSec  = (i64)(v & (u64)0x3FFFFFFFFULL);
    return 1;
  }
  /* ts96: ext8, len=12, type=0xFF, 4-byte nsec + 8-byte sec */
  if( b==MP_EXT8 && i+15<=n && a[i+1]==12 && a[i+2]==MP_TIMESTAMP_TYPE ){
    *pNsec = (u32)mpRead32(a+i+3);
    *pSec  = (i64)mpRead64(a+i+7);
    return 1;
  }
  return 0;
}

/* Format a timestamp as ISO 8601: "YYYY-MM-DDTHH:MM:SS[.nnnnnnnnn]Z"
** into buf (at least 32 bytes). Returns length written. */
static int mpFormatTimestamp(char *buf, i64 sec, u32 nsec){
  time_t t = (time_t)sec;
  struct tm tm_val;
  int n;
#if defined(_WIN32)
  gmtime_s(&tm_val, &t);
#else
  gmtime_r(&t, &tm_val);
#endif
  n = (int)strftime(buf, 24, "%Y-%m-%dT%H:%M:%S", &tm_val);
  if( nsec > 0 ){
    /* trim trailing zeros from nanoseconds */
    char frac[12];
    int flen;
    sqlite3_snprintf(12, frac, ".%09d", (int)nsec);
    flen = (int)strlen(frac);
    while( flen > 1 && frac[flen-1]=='0' ) flen--;
    memcpy(buf+n, frac, (size_t)flen);
    n += flen;
  }
  buf[n++] = 'Z';
  buf[n]   = '\0';
  return n;
}

/*
** ============================================================
** Phase 9: Typed primitive constructors
**
** These functions let SQL callers produce specific msgpack wire
** types that SQLite's own type system cannot represent directly:
**   float32, fixed-width ints, bool, nil, bin, ext, and timestamp.
** ============================================================
*/

/* ── msgpack_timestamp(value) ─────────────────────────────────────────
**
** Encode a Unix timestamp as a msgpack timestamp ext (type -1).
** Input: INTEGER (whole seconds) or REAL (seconds.nanoseconds).
** Automatically selects the most compact format:
**   ts32  (fixext4)  — 0 ≤ sec ≤ UINT32_MAX, nsec = 0
**   ts64  (fixext8)  — 0 ≤ sec ≤ 2^34-1
**   ts96  (ext8/12)  — full signed 64-bit range
*/
static void msgpackTimestampFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 sec;
  u32 nsec;
  int t;
  (void)argc;
  mpBufInit(&buf, ctx);
  t = sqlite3_value_type(argv[0]);
  if( t == SQLITE_INTEGER ){
    sec  = sqlite3_value_int64(argv[0]);
    nsec = 0;
  } else if( t == SQLITE_FLOAT ){
    double d = sqlite3_value_double(argv[0]);
    sec = (i64)d;
    double frac = d - (double)sec;
    if( frac < 0.0 ){ sec--; frac += 1.0; }
    nsec = (u32)(frac * 1e9 + 0.5);
    if( nsec >= 1000000000U ){ nsec = 0; sec++; }
  } else {
    sqlite3_result_error(ctx,
      "msgpack_timestamp: expected INTEGER (seconds) or REAL (seconds.nanoseconds)", -1);
    return;
  }
  if( nsec==0 && sec>=0 && sec<=(i64)0xFFFFFFFFLL ){
    /* ts32: fixext4, type=0xFF, 4-byte uint32 */
    u8 b[6]; b[0]=MP_FIXEXT4; b[1]=(u8)MP_TIMESTAMP_TYPE;
    mpWrite32(b+2, (u32)sec);
    mpBufAppend(&buf, b, 6);
  } else if( sec>=0 && sec<=(i64)0x3FFFFFFFFLL ){
    /* ts64: fixext8, type=0xFF, nsec(30)|sec(34) packed into u64 */
    u8 b[10]; b[0]=MP_FIXEXT8; b[1]=(u8)MP_TIMESTAMP_TYPE;
    u64 v = ((u64)nsec << 34) | (u64)sec;
    mpWrite64(b+2, v);
    mpBufAppend(&buf, b, 10);
  } else {
    /* ts96: ext8 len=12, type=0xFF, 4-byte nsec + 8-byte sec */
    u8 b[15]; b[0]=MP_EXT8; b[1]=12; b[2]=(u8)MP_TIMESTAMP_TYPE;
    mpWrite32(b+3, nsec);
    mpWrite64(b+7, (u64)sec);
    mpBufAppend(&buf, b, 15);
  }
  mpReturnBuf(ctx, &buf);
}

/* ── msgpack_timestamp_s(mp) — extract whole seconds ──────────────── */
static void msgpackTimestampSFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n;
  i64 sec; u32 nsec;
  (void)argc;
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = a ? (u32)sqlite3_value_bytes(argv[0]) : 0;
  if( !a || !mpDecodeTimestamp(a, n, 0, &sec, &nsec) ){
    sqlite3_result_error(ctx, "msgpack_timestamp_s: not a timestamp", -1);
    return;
  }
  sqlite3_result_int64(ctx, sec);
}

/* ── msgpack_timestamp_ns(mp) — extract nanoseconds component ──────── */
static void msgpackTimestampNsFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n;
  i64 sec; u32 nsec;
  (void)argc;
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = a ? (u32)sqlite3_value_bytes(argv[0]) : 0;
  if( !a || !mpDecodeTimestamp(a, n, 0, &sec, &nsec) ){
    sqlite3_result_error(ctx, "msgpack_timestamp_ns: not a timestamp", -1);
    return;
  }
  sqlite3_result_int64(ctx, (i64)nsec);
}

/* ── msgpack_nil() → nil BLOB (0xc0) ──────────────────────────────────── */
static void msgpackNilFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  static const u8 nilByte = MP_NIL;
  (void)argc; (void)argv;
  sqlite3_result_blob(ctx, &nilByte, 1, SQLITE_STATIC);
}

/* ── msgpack_true() / msgpack_false() ────────────────────────────────── */
static void msgpackTrueFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  static const u8 trueByte = MP_TRUE;
  (void)argc; (void)argv;
  sqlite3_result_blob(ctx, &trueByte, 1, SQLITE_STATIC);
}

static void msgpackFalseFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  static const u8 falseByte = MP_FALSE;
  (void)argc; (void)argv;
  sqlite3_result_blob(ctx, &falseByte, 1, SQLITE_STATIC);
}

/* ── msgpack_bool(value) — integer 0 → false, non-zero → true ────────── */
static void msgpackBoolFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  (void)argc;
  mpBufInit(&buf, ctx);
  mpBufAppend1(&buf, sqlite3_value_int(argv[0]) ? MP_TRUE : MP_FALSE);
  mpReturnBuf(ctx, &buf);
}

/* ── msgpack_float32(value) ──────────────────────────────────────────── */
static void msgpackFloat32Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  float f;
  u32 bits;
  u8 b[5];
  (void)argc;
  mpBufInit(&buf, ctx);
  f = (float)sqlite3_value_double(argv[0]);
  memcpy(&bits, &f, 4);
  b[0] = MP_FLOAT32;
  b[1] = (u8)(bits >> 24);
  b[2] = (u8)(bits >> 16);
  b[3] = (u8)(bits >>  8);
  b[4] = (u8)(bits);
  mpBufAppend(&buf, b, 5);
  mpReturnBuf(ctx, &buf);
}

/* ── Fixed-width signed integers ─────────────────────────────────────── */
static void msgpackInt8Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 x;
  u8 b[2];
  (void)argc;
  mpBufInit(&buf, ctx);
  x = sqlite3_value_int64(argv[0]);
  if( x < -128 || x > 127 ){
    sqlite3_result_error(ctx, "msgpack_int8: value out of range [-128, 127]", -1);
    return;
  }
  b[0] = MP_INT8; b[1] = (u8)(i64)x;
  mpBufAppend(&buf, b, 2);
  mpReturnBuf(ctx, &buf);
}

static void msgpackInt16Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 x;
  u8 b[3];
  (void)argc;
  mpBufInit(&buf, ctx);
  x = sqlite3_value_int64(argv[0]);
  if( x < -32768 || x > 32767 ){
    sqlite3_result_error(ctx, "msgpack_int16: value out of range [-32768, 32767]", -1);
    return;
  }
  b[0] = MP_INT16; mpWrite16(b+1, (u16)(i64)x);
  mpBufAppend(&buf, b, 3);
  mpReturnBuf(ctx, &buf);
}

static void msgpackInt32Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 x;
  u8 b[5];
  (void)argc;
  mpBufInit(&buf, ctx);
  x = sqlite3_value_int64(argv[0]);
  if( x < (i64)-2147483648LL || x > 2147483647LL ){
    sqlite3_result_error(ctx, "msgpack_int32: value out of range [-2147483648, 2147483647]", -1);
    return;
  }
  b[0] = MP_INT32; mpWrite32(b+1, (u32)(i64)x);
  mpBufAppend(&buf, b, 5);
  mpReturnBuf(ctx, &buf);
}

/* ── Fixed-width unsigned integers ───────────────────────────────────── */
static void msgpackUint8Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 x;
  u8 b[2];
  (void)argc;
  mpBufInit(&buf, ctx);
  x = sqlite3_value_int64(argv[0]);
  if( x < 0 || x > 255 ){
    sqlite3_result_error(ctx, "msgpack_uint8: value out of range [0, 255]", -1);
    return;
  }
  b[0] = MP_UINT8; b[1] = (u8)x;
  mpBufAppend(&buf, b, 2);
  mpReturnBuf(ctx, &buf);
}

static void msgpackUint16Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 x;
  u8 b[3];
  (void)argc;
  mpBufInit(&buf, ctx);
  x = sqlite3_value_int64(argv[0]);
  if( x < 0 || x > 65535 ){
    sqlite3_result_error(ctx, "msgpack_uint16: value out of range [0, 65535]", -1);
    return;
  }
  b[0] = MP_UINT16; mpWrite16(b+1, (u16)x);
  mpBufAppend(&buf, b, 3);
  mpReturnBuf(ctx, &buf);
}

static void msgpackUint32Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 x;
  u8 b[5];
  (void)argc;
  mpBufInit(&buf, ctx);
  x = sqlite3_value_int64(argv[0]);
  if( x < 0 || x > (i64)0xffffffffLL ){
    sqlite3_result_error(ctx, "msgpack_uint32: value out of range [0, 4294967295]", -1);
    return;
  }
  b[0] = MP_UINT32; mpWrite32(b+1, (u32)x);
  mpBufAppend(&buf, b, 5);
  mpReturnBuf(ctx, &buf);
}

static void msgpackUint64Func(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  u8 b[9];
  u64 x;
  (void)argc;
  mpBufInit(&buf, ctx);
  /* sqlite3_value_int64 returns a signed i64; reinterpret as u64.
     Values > INT64_MAX arrive here as negative numbers from SQL but their
     bit pattern is the correct u64. */
  x = (u64)sqlite3_value_int64(argv[0]);
  b[0] = MP_UINT64; mpWrite64(b+1, x);
  mpBufAppend(&buf, b, 9);
  mpReturnBuf(ctx, &buf);
}

/* ── msgpack_bin(blob) — always encode as msgpack bin, even if the input
**   is itself valid msgpack (bypasses the auto-embed logic in msgpack_quote).
** ─────────────────────────────────────────────────────────────────────── */
static void msgpackBinFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  const u8 *z;
  u32 n;
  (void)argc;
  mpBufInit(&buf, ctx);
  z = (const u8*)sqlite3_value_blob(argv[0]);
  n = z ? (u32)sqlite3_value_bytes(argv[0]) : 0;
  if( n <= 0xff ){
    u8 b[2] = { MP_BIN8, (u8)n };
    mpBufAppend(&buf, b, 2);
  } else if( n <= 0xffff ){
    u8 b[3]; b[0] = MP_BIN16; mpWrite16(b+1, (u16)n);
    mpBufAppend(&buf, b, 3);
  } else {
    u8 b[5]; b[0] = MP_BIN32; mpWrite32(b+1, n);
    mpBufAppend(&buf, b, 5);
  }
  if( z ) mpBufAppend(&buf, z, n);
  mpReturnBuf(ctx, &buf);
}

/* ── msgpack_ext(type_code, blob) ────────────────────────────────────── */
static void msgpackExtFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  i64 tc;
  const u8 *z;
  u32 n;
  (void)argc;
  mpBufInit(&buf, ctx);
  tc = sqlite3_value_int64(argv[0]);
  if( tc < -128 || tc > 127 ){
    sqlite3_result_error(ctx, "msgpack_ext: type_code must be in [-128, 127]", -1);
    return;
  }
  z = (const u8*)sqlite3_value_blob(argv[1]);
  n = z ? (u32)sqlite3_value_bytes(argv[1]) : 0;

  /* Use fixext variants when data length is a power of two ≤ 16 */
  if( n == 1 ){
    u8 b[2] = { MP_FIXEXT1, (u8)tc }; mpBufAppend(&buf, b, 2);
  } else if( n == 2 ){
    u8 b[2] = { MP_FIXEXT2, (u8)tc }; mpBufAppend(&buf, b, 2);
  } else if( n == 4 ){
    u8 b[2] = { MP_FIXEXT4, (u8)tc }; mpBufAppend(&buf, b, 2);
  } else if( n == 8 ){
    u8 b[2] = { MP_FIXEXT8, (u8)tc }; mpBufAppend(&buf, b, 2);
  } else if( n == 16 ){
    u8 b[2] = { MP_FIXEXT16, (u8)tc }; mpBufAppend(&buf, b, 2);
  } else if( n <= 0xff ){
    u8 b[3] = { MP_EXT8, (u8)n, (u8)tc }; mpBufAppend(&buf, b, 3);
  } else if( n <= 0xffff ){
    u8 b[4]; b[0]=MP_EXT16; mpWrite16(b+1,(u16)n); b[3]=(u8)tc;
    mpBufAppend(&buf, b, 4);
  } else {
    u8 b[6]; b[0]=MP_EXT32; mpWrite32(b+1,n); b[5]=(u8)tc;
    mpBufAppend(&buf, b, 6);
  }
  if( z ) mpBufAppend(&buf, z, n);
  mpReturnBuf(ctx, &buf);
}

/*
** ============================================================
** Phase 11: Integer-Keyed Property Bags & msgpack_props Vtab
** ============================================================
*/

/* Splitmix64 hash for nonnegative 64-bit property IDs */
static u64 mpPropIdHash(i64 id){
  u64 x = (u64)id + 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

/* Parse a top-level map header at offset 0. Returns 1 on success, 0 on error. */
static int mpPropMapHeader(const u8 *a, u32 n, u32 *pCount, u32 *pDataOff){
  u8 b;
  if( n == 0 ) return 0;
  b = a[0];
  if( b >= 0x80 && b <= 0x8f ){
    *pCount = b & 0x0f; *pDataOff = 1; return 1;
  }
  if( b == MP_MAP16 && n >= 3 ){
    *pCount = mpRead16(a+1); *pDataOff = 3; return 1;
  }
  if( b == MP_MAP32 && n >= 5 ){
    *pCount = mpRead32(a+1); *pDataOff = 5; return 1;
  }
  return 0;
}

/*
** Decode a map key at offset i in (a, n).
**   Returns  1: valid nonnegative integer key in [0, INT64_MAX] (*pId, *pNext set)
**   Returns  0: non-integer key (*pNext set via mpSkipOne)
**   Returns -1: out-of-range integer key (< 0 or > INT64_MAX) or malformed/truncated
*/
static int mpDecodePropId(const u8 *a, u32 n, u32 i, i64 *pId, u32 *pNext){
  u8 b;
  if( i >= n ) return -1;
  b = a[i];
  if( b <= 0x7f ){
    *pId = (i64)b; *pNext = i + 1; return 1;
  }
  if( b >= 0xe0 ){
    return -1; /* negative fixint: out of [0, INT64_MAX] */
  }
  switch( b ){
    case MP_UINT8:
      if( i + 2 > n ) return -1;
      *pId = (i64)a[i+1]; *pNext = i + 2; return 1;
    case MP_UINT16:
      if( i + 3 > n ) return -1;
      *pId = (i64)mpRead16(a+i+1); *pNext = i + 3; return 1;
    case MP_UINT32:
      if( i + 5 > n ) return -1;
      *pId = (i64)mpRead32(a+i+1); *pNext = i + 5; return 1;
    case MP_UINT64: {
      u64 v;
      if( i + 9 > n ) return -1;
      v = mpRead64(a+i+1);
      if( v > (u64)9223372036854775807ULL ) return -1;
      *pId = (i64)v; *pNext = i + 9; return 1;
    }
    case MP_INT8: {
      i64 v;
      if( i + 2 > n ) return -1;
      v = (i64)(signed char)a[i+1];
      if( v < 0 ) return -1;
      *pId = v; *pNext = i + 2; return 1;
    }
    case MP_INT16: {
      i64 v;
      if( i + 3 > n ) return -1;
      v = (i64)(short)(int)mpRead16(a+i+1);
      if( v < 0 ) return -1;
      *pId = v; *pNext = i + 3; return 1;
    }
    case MP_INT32: {
      i64 v;
      if( i + 5 > n ) return -1;
      v = (i64)(int)mpRead32(a+i+1);
      if( v < 0 ) return -1;
      *pId = v; *pNext = i + 5; return 1;
    }
    case MP_INT64: {
      i64 v;
      if( i + 9 > n ) return -1;
      v = (i64)mpRead64(a+i+1);
      if( v < 0 ) return -1;
      *pId = v; *pNext = i + 9; return 1;
    }
    default: {
      u32 next = mpSkipOne(a, n, i);
      if( !next ) return -1;
      *pNext = next;
      return 0;
    }
  }
}

/* Encode a nonnegative 64-bit property ID in minimal MessagePack integer form. */
static void mpEncodePropId(MpBuf *p, i64 x){
  if( x <= 0x7f ){
    mpBufAppend1(p, (u8)x);
  } else if( x <= 0xff ){
    u8 b[2] = { MP_UINT8, (u8)x };
    mpBufAppend(p, b, 2);
  } else if( x <= 0xffff ){
    u8 b[3]; b[0] = MP_UINT16; mpWrite16(b+1, (u16)x);
    mpBufAppend(p, b, 3);
  } else if( x <= (i64)0xffffffff ){
    u8 b[5]; b[0] = MP_UINT32; mpWrite32(b+1, (u32)x);
    mpBufAppend(p, b, 5);
  } else {
    u8 b[9]; b[0] = MP_UINT64; mpWrite64(b+1, (u64)x);
    mpBufAppend(p, b, 9);
  }
}

/* Extract a nonnegative integer property ID from a SQL argument. */
static int mpPropArgId(sqlite3_value *v, i64 *pId){
  i64 x;
  if( sqlite3_value_type(v) != SQLITE_INTEGER ) return 0;
  x = sqlite3_value_int64(v);
  if( x < 0 ) return 0;
  *pId = x;
  return 1;
}

/* Lightweight open-addressing hash set for nonnegative i64 property IDs.
** Uses an inline stack table for small sets to avoid heap allocation. */
typedef struct MpIntSet {
  i64 *aKey;
  u32  nCap;    /* power of two */
  u32  nUsed;
  int  bHeap;
  i64  aStack[64];
} MpIntSet;

static void mpIntSetInit(MpIntSet *s){
  u32 i;
  s->aKey  = s->aStack;
  s->nCap  = 64;
  s->nUsed = 0;
  s->bHeap = 0;
  for( i = 0; i < 64; i++ ) s->aStack[i] = -1;
}

static void mpIntSetFree(MpIntSet *s){
  if( s->bHeap ) sqlite3_free(s->aKey);
  s->aKey = 0; s->nCap = 0; s->nUsed = 0; s->bHeap = 0;
}

static int mpIntSetGrow(MpIntSet *s){
  u32 newCap = s->nCap * 2;
  i64 *aNew;
  u32 i, mask;
  if( newCap < s->nCap || newCap > (1u << 26) ) return SQLITE_NOMEM;
  aNew = (i64*)sqlite3_malloc((int)(sizeof(i64) * newCap));
  if( !aNew ) return SQLITE_NOMEM;
  for( i = 0; i < newCap; i++ ) aNew[i] = -1;
  mask = newCap - 1;
  for( i = 0; i < s->nCap; i++ ){
    i64 k = s->aKey[i];
    if( k >= 0 ){
      u32 h = (u32)(mpPropIdHash(k) & mask);
      while( aNew[h] >= 0 ) h = (h + 1) & mask;
      aNew[h] = k;
    }
  }
  if( s->bHeap ) sqlite3_free(s->aKey);
  s->aKey  = aNew;
  s->nCap  = newCap;
  s->bHeap = 1;
  return SQLITE_OK;
}

/* Insert id into set. Returns 1 if inserted, 0 if duplicate, -1 on OOM. */
static int mpIntSetInsert(MpIntSet *s, i64 id){
  u32 mask, h;
  if( (s->nUsed + 1) * 2 > s->nCap ){
    if( mpIntSetGrow(s) != SQLITE_OK ) return -1;
  }
  mask = s->nCap - 1;
  h = (u32)(mpPropIdHash(id) & mask);
  while( s->aKey[h] >= 0 ){
    if( s->aKey[h] == id ) return 0;
    h = (h + 1) & mask;
  }
  s->aKey[h] = id;
  s->nUsed++;
  return 1;
}

static int mpIntSetContains(const MpIntSet *s, i64 id){
  u32 mask = s->nCap - 1;
  u32 h = (u32)(mpPropIdHash(id) & mask);
  while( s->aKey[h] >= 0 ){
    if( s->aKey[h] == id ) return 1;
    h = (h + 1) & mask;
  }
  return 0;
}

/*
** msgpack_prop_object(id1, val1, id2, val2, ...) -> BLOB
** Build an integer-keyed property-bag map. Keys must be unique nonnegative
** 64-bit integers.
*/
static void msgpackPropObjectFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  MpBuf buf;
  MpIntSet seen;
  int i;

  if( (argc % 2) != 0 ){
    sqlite3_result_error(ctx,
      "msgpack_prop_object() requires an even number of arguments", -1);
    return;
  }
  mpIntSetInit(&seen);
  mpBufInit(&buf, ctx);
  mpEncodeMapHeader(&buf, (u32)(argc / 2));
  for( i = 0; i < argc; i += 2 ){
    i64 id = 0;
    int ins;
    if( !mpPropArgId(argv[i], &id) ){
      mpIntSetFree(&seen); mpBufReset(&buf);
      sqlite3_result_error(ctx,
        "msgpack_prop_object() keys must be nonnegative integers", -1);
      return;
    }
    ins = mpIntSetInsert(&seen, id);
    if( ins < 0 ){
      mpIntSetFree(&seen); mpBufReset(&buf);
      sqlite3_result_error_nomem(ctx);
      return;
    }
    if( ins == 0 ){
      mpIntSetFree(&seen); mpBufReset(&buf);
      sqlite3_result_error(ctx,
        "msgpack_prop_object() duplicate property ID", -1);
      return;
    }
    mpEncodePropId(&buf, id);
    mpEncodeSqlValue(&buf, argv[i+1]);
    if( buf.bErr ){
      mpIntSetFree(&seen); mpBufReset(&buf);
      return;
    }
  }
  mpIntSetFree(&seen);
  mpReturnBuf(ctx, &buf);
}

/*
** msgpack_prop_valid(mp) -> INTEGER (0 or 1, or NULL if mp is NULL)
** Returns 1 iff mp is a well-formed MessagePack map with no out-of-range
** integer keys and no duplicate integer keys.
*/
static void msgpackPropValidFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n, count = 0, cur = 0, j;
  MpIntSet seen;
  (void)argc;

  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_int(ctx, 0); return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  if( !mpPropMapHeader(a, n, &count, &cur) ){
    sqlite3_result_int(ctx, 0); return;
  }
  if( count > (n - cur) / 2 ){
    sqlite3_result_int(ctx, 0); return;
  }

  mpIntSetInit(&seen);
  for( j = 0; j < count; j++ ){
    i64 id = 0;
    u32 valOff = 0, valEnd;
    int kr = mpDecodePropId(a, n, cur, &id, &valOff);
    if( kr < 0 ){ mpIntSetFree(&seen); sqlite3_result_int(ctx, 0); return; }
    if( kr == 1 ){
      int ins = mpIntSetInsert(&seen, id);
      if( ins < 0 ){
        mpIntSetFree(&seen);
        sqlite3_result_error_nomem(ctx);
        return;
      }
      if( ins == 0 ){ mpIntSetFree(&seen); sqlite3_result_int(ctx, 0); return; }
    }
    valEnd = mpSkipOne(a, n, valOff);
    if( !valEnd ){ mpIntSetFree(&seen); sqlite3_result_int(ctx, 0); return; }
    cur = valEnd;
  }
  mpIntSetFree(&seen);
  sqlite3_result_int(ctx, cur == n ? 1 : 0);
}

/*
** Shared lookup for msgpack_prop_get(mp, id) and msgpack_prop_has(mp, id).
** Scans the map in one pass, checking for out-of-range integer keys, trailing
** bytes, and duplicates of the requested property ID.
** Returns:
**   1  => found (*piStart, *piEnd set)
**   0  => not found (valid map)
**  -1  => error (already reported on ctx)
*/
static int mpPropFindOne(
  sqlite3_context *ctx,
  const u8 *a, u32 n, i64 targetId,
  u32 *piStart, u32 *piEnd
){
  u32 count = 0, cur = 0, j;
  int found = 0;
  u32 fStart = 0, fEnd = 0;

  if( !mpPropMapHeader(a, n, &count, &cur) || count > (n - cur) / 2 ){
    sqlite3_result_error(ctx, "property bag must be a valid MessagePack map", -1);
    return -1;
  }
  for( j = 0; j < count; j++ ){
    i64 id = 0;
    u32 valOff = 0, valEnd;
    int kr = mpDecodePropId(a, n, cur, &id, &valOff);
    if( kr < 0 ){
      sqlite3_result_error(ctx, "invalid or out-of-range property ID in map", -1);
      return -1;
    }
    valEnd = mpSkipOne(a, n, valOff);
    if( !valEnd ){
      sqlite3_result_error(ctx, "malformed MessagePack value in property bag", -1);
      return -1;
    }
    if( kr == 1 && id == targetId ){
      if( found ){
        sqlite3_result_error(ctx, "duplicate property ID in property bag", -1);
        return -1;
      }
      found = 1;
      fStart = valOff;
      fEnd = valEnd;
    }
    cur = valEnd;
  }
  if( cur != n ){
    sqlite3_result_error(ctx, "trailing bytes in property bag", -1);
    return -1;
  }
  if( found ){
    *piStart = fStart;
    *piEnd   = fEnd;
  }
  return found;
}

/* msgpack_prop_get(mp, id) -> SQL value / nested BLOB / NULL */
static void msgpackPropGetFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n, iStart = 0, iEnd = 0;
  i64 id = 0;
  int rc;
  (void)argc;

  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_prop_get() first argument must be a BLOB", -1);
    return;
  }
  if( !mpPropArgId(argv[1], &id) ){
    sqlite3_result_error(ctx, "msgpack_prop_get() property ID must be a nonnegative integer", -1);
    return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  rc = mpPropFindOne(ctx, a, n, id, &iStart, &iEnd);
  if( rc == 1 ){
    mpReturnElement(ctx, a, n, iStart, iEnd);
  } else if( rc == 0 ){
    sqlite3_result_null(ctx);
  }
}

/* msgpack_prop_has(mp, id) -> 0 or 1 (or NULL if mp is NULL) */
static void msgpackPropHasFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n, iStart = 0, iEnd = 0;
  i64 id = 0;
  int rc;
  (void)argc;

  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_prop_has() first argument must be a BLOB", -1);
    return;
  }
  if( !mpPropArgId(argv[1], &id) ){
    sqlite3_result_error(ctx, "msgpack_prop_has() property ID must be a nonnegative integer", -1);
    return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  rc = mpPropFindOne(ctx, a, n, id, &iStart, &iEnd);
  if( rc >= 0 ) sqlite3_result_int(ctx, rc);
}

typedef struct MpPropEdit {
  i64        id;
  const u8  *val;
  u32        valOff;
  u32        nVal;
  u8         isDelete;  /* 1 => omit key (used by msgpack_prop_patch on nil) */
  u8         used;
} MpPropEdit;

static int mpPropEditFind(
  const int *aH, u32 mask, const MpPropEdit *edits, i64 id
){
  u32 h = (u32)(mpPropIdHash(id) & mask);
  while( aH[h] != -1 ){
    int idx = aH[h];
    if( edits[idx].id == id ) return idx;
    h = (h + 1) & mask;
  }
  return -1;
}

static void mpPropEditInsert(
  int *aH, u32 mask, const MpPropEdit *edits, int idx
){
  u32 h = (u32)(mpPropIdHash(edits[idx].id) & mask);
  while( aH[h] != -1 ) h = (h + 1) & mask;
  aH[h] = idx;
}

/*
** Shared single-pass rebuild for msgpack_prop_set and msgpack_prop_patch.
** Validates that (a, n) is a valid property-bag map with no duplicate or
** out-of-range integer keys, applies all edits in one pass, preserves
** untouched entries verbatim, and appends new non-delete edits in order.
*/
static void mpPropApplyEdits(
  sqlite3_context *ctx,
  const u8 *a, u32 n,
  MpPropEdit *edits, int nEdit,
  const int *aH, u32 mask
){
  u32 count = 0, cur = 0, j, kept = 0;
  int i;
  MpIntSet seen;
  MpBuf tmp, outBuf;

  if( !mpPropMapHeader(a, n, &count, &cur) || count > (n - cur) / 2 ){
    sqlite3_result_error(ctx, "property bag must be a valid MessagePack map", -1);
    return;
  }
  mpIntSetInit(&seen);
  mpBufInit(&tmp, ctx);
  for( j = 0; j < count; j++ ){
    i64 id = 0;
    u32 valOff = 0, pairEnd;
    int kr = mpDecodePropId(a, n, cur, &id, &valOff);
    if( kr < 0 ){
      mpIntSetFree(&seen); mpBufReset(&tmp);
      sqlite3_result_error(ctx, "invalid or out-of-range property ID in map", -1);
      return;
    }
    pairEnd = mpSkipOne(a, n, valOff);
    if( !pairEnd ){
      mpIntSetFree(&seen); mpBufReset(&tmp);
      sqlite3_result_error(ctx, "malformed MessagePack value in property bag", -1);
      return;
    }
    if( kr == 1 ){
      int ins = mpIntSetInsert(&seen, id);
      int ei;
      if( ins < 0 ){
        mpIntSetFree(&seen); mpBufReset(&tmp);
        sqlite3_result_error_nomem(ctx);
        return;
      }
      if( ins == 0 ){
        mpIntSetFree(&seen); mpBufReset(&tmp);
        sqlite3_result_error(ctx, "duplicate property ID in property bag", -1);
        return;
      }
      ei = nEdit > 0 ? mpPropEditFind(aH, mask, edits, id) : -1;
      if( ei >= 0 ){
        edits[ei].used = 1;
        if( !edits[ei].isDelete ){
          mpEncodePropId(&tmp, id);
          mpBufAppend(&tmp, edits[ei].val, edits[ei].nVal);
          kept++;
        }
      } else {
        mpBufAppend(&tmp, a + cur, pairEnd - cur);
        kept++;
      }
    } else {
      /* Preserve non-integer keys verbatim */
      mpBufAppend(&tmp, a + cur, pairEnd - cur);
      kept++;
    }
    if( tmp.bErr ){
      mpIntSetFree(&seen); mpBufReset(&tmp);
      return;
    }
    cur = pairEnd;
  }
  mpIntSetFree(&seen);
  if( cur != n ){
    mpBufReset(&tmp);
    sqlite3_result_error(ctx, "trailing bytes in property bag", -1);
    return;
  }

  for( i = 0; i < nEdit; i++ ){
    if( edits[i].used || edits[i].isDelete ) continue;
    mpEncodePropId(&tmp, edits[i].id);
    mpBufAppend(&tmp, edits[i].val, edits[i].nVal);
    if( tmp.bErr ){ mpBufReset(&tmp); return; }
    kept++;
  }

  mpBufInit(&outBuf, ctx);
  mpEncodeMapHeader(&outBuf, kept);
  mpBufAppend(&outBuf, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  mpReturnBuf(ctx, &outBuf);
}

/*
** msgpack_prop_set(mp, id1, val1 [, id2, val2 ...]) -> BLOB
** Single-pass batched top-level insert/replace for integer-keyed property bags.
*/
static void msgpackPropSetFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n, hsize = 16, hi;
  int nPairs, k, nEdit = 0;
  MpPropEdit editsStack[32];
  int hashStack[64];
  MpPropEdit *edits;
  int *aH;
  int heapEdits = 0, heapHash = 0;
  MpBuf valStore;

  if( argc < 3 || (argc % 2) == 0 ){
    sqlite3_result_error(ctx,
      "msgpack_prop_set() requires mp, id, val [, id, val ...]", -1);
    return;
  }
  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_prop_set() first argument must be a BLOB", -1);
    return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);

  nPairs = (argc - 1) / 2;
  while( hsize < (u32)nPairs * 2 ) hsize <<= 1;
  if( nPairs <= 32 ){
    edits = editsStack;
  } else {
    edits = (MpPropEdit*)sqlite3_malloc((int)(sizeof(MpPropEdit) * nPairs));
    heapEdits = 1;
  }
  if( hsize <= 64 ){
    aH = hashStack;
  } else {
    aH = (int*)sqlite3_malloc((int)(sizeof(int) * hsize));
    heapHash = 1;
  }
  if( !edits || !aH ){
    if( heapEdits ) sqlite3_free(edits);
    if( heapHash ) sqlite3_free(aH);
    sqlite3_result_error_nomem(ctx);
    return;
  }
  for( hi = 0; hi < hsize; hi++ ) aH[hi] = -1;

  mpBufInit(&valStore, ctx);
  for( k = 1; k < argc; k += 2 ){
    i64 id = 0;
    u32 vstart;
    if( !mpPropArgId(argv[k], &id) ){
      mpBufReset(&valStore);
      if( heapEdits ) sqlite3_free(edits);
      if( heapHash ) sqlite3_free(aH);
      sqlite3_result_error(ctx,
        "msgpack_prop_set() property IDs must be nonnegative integers", -1);
      return;
    }
    if( mpPropEditFind(aH, hsize - 1, edits, id) >= 0 ){
      mpBufReset(&valStore);
      if( heapEdits ) sqlite3_free(edits);
      if( heapHash ) sqlite3_free(aH);
      sqlite3_result_error(ctx,
        "msgpack_prop_set() duplicate property ID in arguments", -1);
      return;
    }
    vstart = valStore.nUsed;
    mpEncodeSqlValue(&valStore, argv[k+1]);
    if( valStore.bErr ){
      mpBufReset(&valStore);
      if( heapEdits ) sqlite3_free(edits);
      if( heapHash ) sqlite3_free(aH);
      return;
    }
    edits[nEdit].id       = id;
    edits[nEdit].val      = 0;
    edits[nEdit].valOff   = vstart;
    edits[nEdit].nVal     = valStore.nUsed - vstart;
    edits[nEdit].isDelete = 0;
    edits[nEdit].used     = 0;
    mpPropEditInsert(aH, hsize - 1, edits, nEdit);
    nEdit++;
  }
  for( k = 0; k < nEdit; k++ ){
    edits[k].val = valStore.aBuf + edits[k].valOff;
  }

  mpPropApplyEdits(ctx, a, n, edits, nEdit, aH, hsize - 1);

  mpBufReset(&valStore);
  if( heapEdits ) sqlite3_free(edits);
  if( heapHash ) sqlite3_free(aH);
}

/*
** msgpack_prop_remove(mp, id1 [, id2 ...]) -> BLOB
** Single-pass batched top-level key removal for integer-keyed property bags.
*/
static void msgpackPropRemoveFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a;
  u32 n, count = 0, cur = 0, j, kept = 0;
  int k;
  MpIntSet targets, seen;
  MpBuf tmp, outBuf;

  if( argc < 2 ){
    sqlite3_result_error(ctx,
      "msgpack_prop_remove() requires mp, id1 [, id2 ...]", -1);
    return;
  }
  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_prop_remove() first argument must be a BLOB", -1);
    return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);
  if( !mpPropMapHeader(a, n, &count, &cur) || count > (n - cur) / 2 ){
    sqlite3_result_error(ctx, "property bag must be a valid MessagePack map", -1);
    return;
  }

  mpIntSetInit(&targets);
  for( k = 1; k < argc; k++ ){
    i64 id = 0;
    if( !mpPropArgId(argv[k], &id) ){
      mpIntSetFree(&targets);
      sqlite3_result_error(ctx,
        "msgpack_prop_remove() property IDs must be nonnegative integers", -1);
      return;
    }
    if( mpIntSetInsert(&targets, id) < 0 ){
      mpIntSetFree(&targets);
      sqlite3_result_error_nomem(ctx);
      return;
    }
  }

  mpIntSetInit(&seen);
  mpBufInit(&tmp, ctx);
  for( j = 0; j < count; j++ ){
    i64 id = 0;
    u32 valOff = 0, pairEnd;
    int kr = mpDecodePropId(a, n, cur, &id, &valOff);
    if( kr < 0 ){
      mpIntSetFree(&targets); mpIntSetFree(&seen); mpBufReset(&tmp);
      sqlite3_result_error(ctx, "invalid or out-of-range property ID in map", -1);
      return;
    }
    pairEnd = mpSkipOne(a, n, valOff);
    if( !pairEnd ){
      mpIntSetFree(&targets); mpIntSetFree(&seen); mpBufReset(&tmp);
      sqlite3_result_error(ctx, "malformed MessagePack value in property bag", -1);
      return;
    }
    if( kr == 1 ){
      int ins = mpIntSetInsert(&seen, id);
      if( ins < 0 ){
        mpIntSetFree(&targets); mpIntSetFree(&seen); mpBufReset(&tmp);
        sqlite3_result_error_nomem(ctx);
        return;
      }
      if( ins == 0 ){
        mpIntSetFree(&targets); mpIntSetFree(&seen); mpBufReset(&tmp);
        sqlite3_result_error(ctx, "duplicate property ID in property bag", -1);
        return;
      }
      if( !mpIntSetContains(&targets, id) ){
        mpBufAppend(&tmp, a + cur, pairEnd - cur);
        kept++;
      }
    } else {
      mpBufAppend(&tmp, a + cur, pairEnd - cur);
      kept++;
    }
    if( tmp.bErr ){
      mpIntSetFree(&targets); mpIntSetFree(&seen); mpBufReset(&tmp);
      return;
    }
    cur = pairEnd;
  }
  mpIntSetFree(&targets);
  mpIntSetFree(&seen);
  if( cur != n ){
    mpBufReset(&tmp);
    sqlite3_result_error(ctx, "trailing bytes in property bag", -1);
    return;
  }

  mpBufInit(&outBuf, ctx);
  mpEncodeMapHeader(&outBuf, kept);
  mpBufAppend(&outBuf, tmp.aBuf, tmp.nUsed);
  mpBufReset(&tmp);
  mpReturnBuf(ctx, &outBuf);
}

/*
** msgpack_prop_patch(mp, patch_mp) -> BLOB
** Single-pass top-level merge-patch for integer-keyed property bags.
** Avoids SQLITE_MAX_FUNCTION_ARG limits for wide updates.
** Per RFC 7386 semantics, a patch entry whose value is MessagePack nil deletes
** that property ID from mp; any other value inserts or replaces it.
*/
static void msgpackPropPatchFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  const u8 *a, *p;
  u32 n, np, pCount = 0, pCur = 0, j, hsize = 16, hi;
  MpPropEdit *edits = 0;
  int *aH = 0;
  int nEdit = 0;
  (void)argc;

  if( sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    sqlite3_result_null(ctx); return;
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_prop_patch() first argument must be a BLOB", -1);
    return;
  }
  a = (const u8*)sqlite3_value_blob(argv[0]);
  n = (u32)sqlite3_value_bytes(argv[0]);

  if( sqlite3_value_type(argv[1]) == SQLITE_NULL ){
    mpPropApplyEdits(ctx, a, n, 0, 0, 0, 0);
    return;
  }
  if( sqlite3_value_type(argv[1]) != SQLITE_BLOB ){
    sqlite3_result_error(ctx, "msgpack_prop_patch() patch argument must be a BLOB", -1);
    return;
  }
  p  = (const u8*)sqlite3_value_blob(argv[1]);
  np = (u32)sqlite3_value_bytes(argv[1]);
  if( np > MP_MAX_OUTPUT ){
    sqlite3_result_error(ctx, "msgpack_prop_patch() patch exceeds maximum size", -1);
    return;
  }
  if( !mpPropMapHeader(p, np, &pCount, &pCur) || pCount > (np - pCur) / 2 ){
    sqlite3_result_error(ctx, "msgpack_prop_patch() patch must be a valid MessagePack map", -1);
    return;
  }

  if( pCount == 0 ){
    if( pCur != np ){
      sqlite3_result_error(ctx, "msgpack_prop_patch() trailing bytes in patch", -1);
      return;
    }
    mpPropApplyEdits(ctx, a, n, 0, 0, 0, 0);
    return;
  }

  while( hsize < pCount * 2 ) hsize <<= 1;
  edits = (MpPropEdit*)sqlite3_malloc64((sqlite3_uint64)sizeof(MpPropEdit) * pCount);
  aH    = (int*)sqlite3_malloc64((sqlite3_uint64)sizeof(int) * hsize);
  if( !edits || !aH ){
    sqlite3_free(edits); sqlite3_free(aH);
    sqlite3_result_error_nomem(ctx);
    return;
  }
  for( hi = 0; hi < hsize; hi++ ) aH[hi] = -1;

  for( j = 0; j < pCount; j++ ){
    i64 id = 0;
    u32 valOff = 0, valEnd;
    int kr = mpDecodePropId(p, np, pCur, &id, &valOff);
    if( kr != 1 ){
      sqlite3_free(edits); sqlite3_free(aH);
      sqlite3_result_error(ctx,
        "msgpack_prop_patch() patch keys must be nonnegative integers", -1);
      return;
    }
    valEnd = mpSkipOne(p, np, valOff);
    if( !valEnd ){
      sqlite3_free(edits); sqlite3_free(aH);
      sqlite3_result_error(ctx, "msgpack_prop_patch() malformed value in patch", -1);
      return;
    }
    if( mpPropEditFind(aH, hsize - 1, edits, id) >= 0 ){
      sqlite3_free(edits); sqlite3_free(aH);
      sqlite3_result_error(ctx, "msgpack_prop_patch() duplicate property ID in patch", -1);
      return;
    }
    edits[nEdit].id       = id;
    edits[nEdit].val      = p + valOff;
    edits[nEdit].valOff   = valOff;
    edits[nEdit].nVal     = valEnd - valOff;
    edits[nEdit].isDelete = (valEnd - valOff == 1 && p[valOff] == MP_NIL) ? 1 : 0;
    edits[nEdit].used     = 0;
    mpPropEditInsert(aH, hsize - 1, edits, nEdit);
    nEdit++;
    pCur = valEnd;
  }
  if( pCur != np ){
    sqlite3_free(edits); sqlite3_free(aH);
    sqlite3_result_error(ctx, "msgpack_prop_patch() trailing bytes in patch", -1);
    return;
  }

  mpPropApplyEdits(ctx, a, n, edits, nEdit, aH, hsize - 1);
  sqlite3_free(edits);
  sqlite3_free(aH);
}

/*
** ------------------------------------------------------------
** msgpack_props: Schema-defined virtual table for flat reads
** ------------------------------------------------------------
** Declaration:
**   CREATE VIRTUAL TABLE [temp.]t USING msgpack_props(
**     col_a 1 INTEGER,
**     col_b 2 TEXT,
**     col_c 3 REAL,
**     col_d 4 BLOB
**   );
** Hidden columns appended automatically:
**   _present BLOB HIDDEN   (bitset: bit i = 1 iff col i was present in map)
**   _data    BLOB HIDDEN   (required input property-bag BLOB)
*/

#define MP_PROPS_DIRECT_MAX 4096

typedef struct MpPropsVtab {
  sqlite3_vtab base;
  int          nCols;
  int          nPresentBytes;
  i64         *aPropId;       /* [nCols] */
  int         *aDirect;       /* non-NULL when maxPropId < MP_PROPS_DIRECT_MAX */
  int          nDirect;
  i64         *aHashId;       /* open-addressing fallback when aDirect == NULL */
  int         *aHashCol;
  u32          hashMask;
} MpPropsVtab;

typedef struct MpPropsCursor {
  sqlite3_vtab_cursor base;
  MpPropsVtab        *pVtab;
  u8                 *aBlob;
  u32                 nBlob;
  u32                 nBlobAlloc;
  u32                *aStart;       /* [nCols] */
  u32                *aEnd;         /* [nCols] */
  u8                 *aPresent;     /* [nCols] */
  u8                 *aPresentBits; /* [nPresentBytes] */
  int                 eof;
} MpPropsCursor;

static int mpPropsIsIdentStart(char c){
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
}
static int mpPropsIsIdentCont(char c){
  return mpPropsIsIdentStart(c) || (c >= '0' && c <= '9');
}
static int mpPropsCaseEq(const char *a, int nA, const char *b){
  int i;
  for( i = 0; i < nA; i++ ){
    char ca = a[i], cb = b[i];
    if( !cb ) return 0;
    if( ca >= 'a' && ca <= 'z' ) ca = (char)(ca - 'a' + 'A');
    if( cb >= 'a' && cb <= 'z' ) cb = (char)(cb - 'a' + 'A');
    if( ca != cb ) return 0;
  }
  return b[nA] == '\0';
}

static int mpPropsCaseEqN(const char *a, const char *b, int n){
  int i;
  for( i = 0; i < n; i++ ){
    char ca = a[i], cb = b[i];
    if( ca >= 'a' && ca <= 'z' ) ca = (char)(ca - 'a' + 'A');
    if( cb >= 'a' && cb <= 'z' ) cb = (char)(cb - 'a' + 'A');
    if( ca != cb ) return 0;
  }
  return 1;
}

/* Parse "<ident> <nonneg_int64> [<sql_type>]" */
static int mpPropsParseColSpec(
  const char *zSpec,
  const char **pzName, int *pnName,
  i64 *pId,
  const char **pzType
){
  const char *p = zSpec;
  const char *zName, *zTypeStart;
  int nName, nType;
  u64 acc = 0;
  int hasDigit = 0;

  while( *p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' ) p++;
  if( !mpPropsIsIdentStart(*p) ) return 0;
  zName = p;
  while( mpPropsIsIdentCont(*p) ) p++;
  nName = (int)(p - zName);
  if( mpPropsCaseEq(zName, nName, "_data")
   || mpPropsCaseEq(zName, nName, "_present") ){
    return 0; /* reserved hidden column names */
  }

  if( *p != ' ' && *p != '\t' && *p != '\n' && *p != '\r' ) return 0;
  while( *p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' ) p++;

  while( *p >= '0' && *p <= '9' ){
    u64 d = (u64)(*p - '0');
    if( acc > ((u64)9223372036854775807ULL - d) / 10ULL ) return 0;
    acc = acc * 10ULL + d;
    hasDigit = 1;
    p++;
  }
  if( !hasDigit ) return 0;

  while( *p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' ) p++;
  *pzType = 0;
  if( *p != '\0' ){
    zTypeStart = p;
    while( mpPropsIsIdentCont(*p) ) p++;
    nType = (int)(p - zTypeStart);
    while( *p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' ) p++;
    if( *p != '\0' ) return 0;
    if( mpPropsCaseEq(zTypeStart, nType, "INTEGER")
     || mpPropsCaseEq(zTypeStart, nType, "INT") )          *pzType = "INTEGER";
    else if( mpPropsCaseEq(zTypeStart, nType, "REAL") )    *pzType = "REAL";
    else if( mpPropsCaseEq(zTypeStart, nType, "TEXT") )    *pzType = "TEXT";
    else if( mpPropsCaseEq(zTypeStart, nType, "BLOB") )    *pzType = "BLOB";
    else if( mpPropsCaseEq(zTypeStart, nType, "NUMERIC") ) *pzType = "NUMERIC";
    else if( mpPropsCaseEq(zTypeStart, nType, "ANY") )     *pzType = "";
    else return 0;
  }

  *pzName = zName;
  *pnName = nName;
  *pId    = (i64)acc;
  return 1;
}

static int mpPropsLookupCol(const MpPropsVtab *pVtab, i64 id){
  if( pVtab->aDirect ){
    return (id >= 0 && id < (i64)pVtab->nDirect) ? pVtab->aDirect[id] : -1;
  } else {
    u32 h = (u32)(mpPropIdHash(id) & pVtab->hashMask);
    while( pVtab->aHashId[h] >= 0 ){
      if( pVtab->aHashId[h] == id ) return pVtab->aHashCol[h];
      h = (h + 1) & pVtab->hashMask;
    }
    return -1;
  }
}

static int mpPropsDisconnect(sqlite3_vtab *pV){
  MpPropsVtab *p = (MpPropsVtab*)pV;
  sqlite3_free(p->aPropId);
  sqlite3_free(p->aDirect);
  sqlite3_free(p->aHashId);
  sqlite3_free(p->aHashCol);
  sqlite3_free(p);
  return SQLITE_OK;
}

static int mpPropsConnect(
  sqlite3 *db, void *pAux, int argc, const char *const *argv,
  sqlite3_vtab **ppVtab, char **pzErr
){
  int nCols = argc - 3;
  int i, j, rc;
  MpPropsVtab *pNew;
  const char **azNames = 0;
  int *anNames = 0;
  i64 maxId = 0;
  MpBuf ddl;
  (void)pAux;

  if( nCols <= 0 ){
    *pzErr = sqlite3_mprintf("msgpack_props requires at least one column definition");
    return SQLITE_ERROR;
  }
  pNew = (MpPropsVtab*)sqlite3_malloc(sizeof(MpPropsVtab));
  if( !pNew ) return SQLITE_NOMEM;
  memset(pNew, 0, sizeof(*pNew));
  pNew->nCols = nCols;
  pNew->nPresentBytes = (nCols + 7) / 8;
  pNew->aPropId = (i64*)sqlite3_malloc((int)(sizeof(i64) * nCols));
  azNames = (const char**)sqlite3_malloc((int)(sizeof(const char*) * nCols));
  anNames = (int*)sqlite3_malloc((int)(sizeof(int) * nCols));
  if( !pNew->aPropId || !azNames || !anNames ){
    sqlite3_free(azNames); sqlite3_free(anNames);
    mpPropsDisconnect((sqlite3_vtab*)pNew);
    return SQLITE_NOMEM;
  }

  mpBufInit(&ddl, 0);
  mpBufAppend(&ddl, (const u8*)"CREATE TABLE x(", 15);
  for( i = 0; i < nCols; i++ ){
    const char *zName = 0, *zType = 0;
    int nName = 0;
    i64 propId = 0;
    if( !mpPropsParseColSpec(argv[3 + i], &zName, &nName, &propId, &zType) ){
      *pzErr = sqlite3_mprintf("invalid msgpack_props column spec: %s", argv[3 + i]);
      mpBufReset(&ddl); sqlite3_free(azNames); sqlite3_free(anNames);
      mpPropsDisconnect((sqlite3_vtab*)pNew);
      return SQLITE_ERROR;
    }
    for( j = 0; j < i; j++ ){
      if( pNew->aPropId[j] == propId ){
        *pzErr = sqlite3_mprintf("duplicate property ID %lld in msgpack_props", (long long)propId);
        mpBufReset(&ddl); sqlite3_free(azNames); sqlite3_free(anNames);
        mpPropsDisconnect((sqlite3_vtab*)pNew);
        return SQLITE_ERROR;
      }
      if( anNames[j] == nName && mpPropsCaseEqN(azNames[j], zName, nName) ){
        *pzErr = sqlite3_mprintf("duplicate column name in msgpack_props");
        mpBufReset(&ddl); sqlite3_free(azNames); sqlite3_free(anNames);
        mpPropsDisconnect((sqlite3_vtab*)pNew);
        return SQLITE_ERROR;
      }
    }
    azNames[i] = zName;
    anNames[i] = nName;
    pNew->aPropId[i] = propId;
    if( propId > maxId ) maxId = propId;

    if( i > 0 ) mpBufAppend(&ddl, (const u8*)", ", 2);
    mpBufAppend1(&ddl, '"');
    mpBufAppend(&ddl, (const u8*)zName, (u32)nName);
    mpBufAppend1(&ddl, '"');
    if( zType && zType[0] ){
      mpBufAppend1(&ddl, ' ');
      mpBufAppend(&ddl, (const u8*)zType, (u32)strlen(zType));
    }
  }
  sqlite3_free(azNames);
  sqlite3_free(anNames);

  mpBufAppend(&ddl, (const u8*)", _present BLOB HIDDEN, _data BLOB HIDDEN)", 42);
  mpBufAppend1(&ddl, '\0');
  if( ddl.bErr ){
    mpBufReset(&ddl);
    mpPropsDisconnect((sqlite3_vtab*)pNew);
    return SQLITE_NOMEM;
  }

  /* Build O(1) propId -> colIdx lookup table */
  if( maxId < MP_PROPS_DIRECT_MAX ){
    int nDir = (int)maxId + 1;
    pNew->aDirect = (int*)sqlite3_malloc((int)(sizeof(int) * nDir));
    if( !pNew->aDirect ){
      mpBufReset(&ddl);
      mpPropsDisconnect((sqlite3_vtab*)pNew);
      return SQLITE_NOMEM;
    }
    for( i = 0; i < nDir; i++ ) pNew->aDirect[i] = -1;
    for( i = 0; i < nCols; i++ ) pNew->aDirect[pNew->aPropId[i]] = i;
    pNew->nDirect = nDir;
  } else {
    u32 cap = 16, hi;
    while( cap < (u32)nCols * 2 ) cap <<= 1;
    pNew->aHashId  = (i64*)sqlite3_malloc((int)(sizeof(i64) * cap));
    pNew->aHashCol = (int*)sqlite3_malloc((int)(sizeof(int) * cap));
    if( !pNew->aHashId || !pNew->aHashCol ){
      mpBufReset(&ddl);
      mpPropsDisconnect((sqlite3_vtab*)pNew);
      return SQLITE_NOMEM;
    }
    for( hi = 0; hi < cap; hi++ ){ pNew->aHashId[hi] = -1; pNew->aHashCol[hi] = -1; }
    pNew->hashMask = cap - 1;
    for( i = 0; i < nCols; i++ ){
      u32 h = (u32)(mpPropIdHash(pNew->aPropId[i]) & pNew->hashMask);
      while( pNew->aHashId[h] >= 0 ) h = (h + 1) & pNew->hashMask;
      pNew->aHashId[h]  = pNew->aPropId[i];
      pNew->aHashCol[h] = i;
    }
  }

  rc = sqlite3_declare_vtab(db, (const char*)ddl.aBuf);
  mpBufReset(&ddl);
  if( rc != SQLITE_OK ){
    mpPropsDisconnect((sqlite3_vtab*)pNew);
    return rc;
  }
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);
  *ppVtab = (sqlite3_vtab*)pNew;
  return SQLITE_OK;
}

static int mpPropsBestIndex(sqlite3_vtab *pV, sqlite3_index_info *pIdx){
  MpPropsVtab *pVtab = (MpPropsVtab*)pV;
  int dataCol = pVtab->nCols + 1;
  int i, dataIdx = -1;

  for( i = 0; i < pIdx->nConstraint; i++ ){
    struct sqlite3_index_constraint *c = &pIdx->aConstraint[i];
    if( !c->usable ) continue;
    if( c->iColumn == dataCol && c->op == SQLITE_INDEX_CONSTRAINT_EQ ){
      dataIdx = i;
      break;
    }
  }
  if( dataIdx < 0 ){
    /* Require a correlated _data = ... constraint so SQLite never picks this
    ** virtual table as the outer loop of a join. */
    return SQLITE_CONSTRAINT;
  }
  pIdx->aConstraintUsage[dataIdx].argvIndex = 1;
  pIdx->aConstraintUsage[dataIdx].omit = 1;
  pIdx->estimatedCost = 1.0;
  pIdx->estimatedRows = 1;
  pIdx->idxFlags = SQLITE_INDEX_SCAN_UNIQUE;
  return SQLITE_OK;
}

static int mpPropsOpen(sqlite3_vtab *pV, sqlite3_vtab_cursor **ppCursor){
  MpPropsVtab *pVtab = (MpPropsVtab*)pV;
  MpPropsCursor *pCur = (MpPropsCursor*)sqlite3_malloc(sizeof(MpPropsCursor));
  if( !pCur ) return SQLITE_NOMEM;
  memset(pCur, 0, sizeof(*pCur));
  pCur->pVtab = pVtab;
  pCur->eof   = 1;
  pCur->aStart       = (u32*)sqlite3_malloc((int)(sizeof(u32) * pVtab->nCols));
  pCur->aEnd         = (u32*)sqlite3_malloc((int)(sizeof(u32) * pVtab->nCols));
  pCur->aPresent     = (u8*) sqlite3_malloc(pVtab->nCols);
  pCur->aPresentBits = (u8*) sqlite3_malloc(pVtab->nPresentBytes);
  if( !pCur->aStart || !pCur->aEnd || !pCur->aPresent || !pCur->aPresentBits ){
    sqlite3_free(pCur->aStart);
    sqlite3_free(pCur->aEnd);
    sqlite3_free(pCur->aPresent);
    sqlite3_free(pCur->aPresentBits);
    sqlite3_free(pCur);
    return SQLITE_NOMEM;
  }
  *ppCursor = (sqlite3_vtab_cursor*)pCur;
  return SQLITE_OK;
}

static int mpPropsClose(sqlite3_vtab_cursor *pC){
  MpPropsCursor *p = (MpPropsCursor*)pC;
  sqlite3_free(p->aBlob);
  sqlite3_free(p->aStart);
  sqlite3_free(p->aEnd);
  sqlite3_free(p->aPresent);
  sqlite3_free(p->aPresentBits);
  sqlite3_free(p);
  return SQLITE_OK;
}

static int mpPropsFilter(
  sqlite3_vtab_cursor *pC, int idxNum, const char *idxStr,
  int argc, sqlite3_value **argv
){
  MpPropsCursor *pCur = (MpPropsCursor*)pC;
  MpPropsVtab   *pVtab = pCur->pVtab;
  const u8 *aD;
  u32 nD, count = 0, cur = 0, j;
  (void)idxNum; (void)idxStr;

  pCur->eof   = 1;
  pCur->nBlob = 0;
  if( argc < 1 || sqlite3_value_type(argv[0]) == SQLITE_NULL ){
    return SQLITE_OK; /* 0 rows for NULL input */
  }
  if( sqlite3_value_type(argv[0]) != SQLITE_BLOB ){
    sqlite3_free(pVtab->base.zErrMsg);
    pVtab->base.zErrMsg = sqlite3_mprintf("msgpack_props _data must be a BLOB");
    return SQLITE_ERROR;
  }

  aD = (const u8*)sqlite3_value_blob(argv[0]);
  nD = (u32)sqlite3_value_bytes(argv[0]);
  if( nD > pCur->nBlobAlloc ){
    u32 newAlloc = pCur->nBlobAlloc ? pCur->nBlobAlloc : 256;
    u8 *pNew;
    while( newAlloc < nD ){
      if( newAlloc > MP_MAX_OUTPUT / 2 ){ newAlloc = nD; break; }
      newAlloc *= 2;
    }
    if( newAlloc > MP_MAX_OUTPUT ){
      sqlite3_free(pVtab->base.zErrMsg);
      pVtab->base.zErrMsg = sqlite3_mprintf("msgpack_props input exceeds maximum size");
      return SQLITE_ERROR;
    }
    pNew = (u8*)sqlite3_realloc(pCur->aBlob, (int)newAlloc);
    if( !pNew ) return SQLITE_NOMEM;
    pCur->aBlob      = pNew;
    pCur->nBlobAlloc = newAlloc;
  }
  if( nD ) memcpy(pCur->aBlob, aD, nD);
  pCur->nBlob = nD;

  if( !mpPropMapHeader(pCur->aBlob, nD, &count, &cur) || count > (nD - cur) / 2 ){
    sqlite3_free(pVtab->base.zErrMsg);
    pVtab->base.zErrMsg = sqlite3_mprintf("msgpack_props _data must be a valid MessagePack map");
    return SQLITE_ERROR;
  }

  memset(pCur->aPresent, 0, (size_t)pVtab->nCols);
  memset(pCur->aPresentBits, 0, (size_t)pVtab->nPresentBytes);

  for( j = 0; j < count; j++ ){
    i64 id = 0;
    u32 valOff = 0, valEnd;
    int kr = mpDecodePropId(pCur->aBlob, nD, cur, &id, &valOff);
    if( kr < 0 ){
      sqlite3_free(pVtab->base.zErrMsg);
      pVtab->base.zErrMsg = sqlite3_mprintf("invalid or out-of-range property ID in msgpack_props");
      return SQLITE_ERROR;
    }
    valEnd = mpSkipOne(pCur->aBlob, nD, valOff);
    if( !valEnd ){
      sqlite3_free(pVtab->base.zErrMsg);
      pVtab->base.zErrMsg = sqlite3_mprintf("malformed MessagePack value in msgpack_props");
      return SQLITE_ERROR;
    }
    if( kr == 1 ){
      int colIdx = mpPropsLookupCol(pVtab, id);
      if( colIdx >= 0 ){
        if( pCur->aPresent[colIdx] ){
          sqlite3_free(pVtab->base.zErrMsg);
          pVtab->base.zErrMsg = sqlite3_mprintf(
            "duplicate property ID %lld in msgpack_props", (long long)id);
          return SQLITE_ERROR;
        }
        pCur->aPresent[colIdx] = 1;
        pCur->aPresentBits[colIdx >> 3] |= (u8)(1u << (colIdx & 7));
        pCur->aStart[colIdx] = valOff;
        pCur->aEnd[colIdx]   = valEnd;
      }
    }
    cur = valEnd;
  }
  if( cur != nD ){
    sqlite3_free(pVtab->base.zErrMsg);
    pVtab->base.zErrMsg = sqlite3_mprintf("trailing bytes in msgpack_props input");
    return SQLITE_ERROR;
  }

  pCur->eof = 0; /* emit exactly 1 row (including for empty map {}) */
  return SQLITE_OK;
}

static int mpPropsNext(sqlite3_vtab_cursor *pC){
  ((MpPropsCursor*)pC)->eof = 1;
  return SQLITE_OK;
}

static int mpPropsEof(sqlite3_vtab_cursor *pC){
  return ((MpPropsCursor*)pC)->eof;
}

static int mpPropsRowid(sqlite3_vtab_cursor *pC, sqlite3_int64 *pRowid){
  (void)pC;
  *pRowid = 1;
  return SQLITE_OK;
}

static int mpPropsColumn(
  sqlite3_vtab_cursor *pC, sqlite3_context *ctx, int iCol
){
  MpPropsCursor *pCur = (MpPropsCursor*)pC;
  MpPropsVtab   *pVtab = pCur->pVtab;
  if( pCur->eof ){ sqlite3_result_null(ctx); return SQLITE_OK; }
  if( iCol < pVtab->nCols ){
    if( !pCur->aPresent[iCol] ){
      sqlite3_result_null(ctx);
    } else {
      mpReturnElement(ctx, pCur->aBlob, pCur->nBlob,
                      pCur->aStart[iCol], pCur->aEnd[iCol]);
    }
  } else if( iCol == pVtab->nCols ){
    /* _present bitset */
    sqlite3_result_blob(ctx, pCur->aPresentBits, pVtab->nPresentBytes,
                        SQLITE_TRANSIENT);
  } else if( iCol == pVtab->nCols + 1 ){
    /* _data */
    sqlite3_result_blob(ctx, pCur->aBlob, (int)pCur->nBlob, SQLITE_TRANSIENT);
  } else {
    sqlite3_result_null(ctx);
  }
  return SQLITE_OK;
}

static sqlite3_module mpPropsModule = {
  0,                  /* iVersion */
  mpPropsConnect,     /* xCreate */
  mpPropsConnect,     /* xConnect */
  mpPropsBestIndex,   /* xBestIndex */
  mpPropsDisconnect,  /* xDisconnect */
  mpPropsDisconnect,  /* xDestroy */
  mpPropsOpen,        /* xOpen */
  mpPropsClose,       /* xClose */
  mpPropsFilter,      /* xFilter */
  mpPropsNext,        /* xNext */
  mpPropsEof,         /* xEof */
  mpPropsColumn,      /* xColumn */
  mpPropsRowid,       /* xRowid */
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

#ifdef _WIN32
__declspec(dllexport)
#elif defined(__GNUC__)
__attribute__((visibility("default")))
#endif
int sqlite3_msgpack_init(
  sqlite3 *db,
  char **pzErrMsg,
  const sqlite3_api_routines *pApi
){
  int rc = SQLITE_OK;
  SQLITE_EXTENSION_INIT2(pApi);
  (void)pzErrMsg;

  /* Phase 1 */
  rc = sqlite3_create_function_v2(db, "msgpack_valid", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackValidFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_valid", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackValidFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_quote", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackQuoteFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 2: Construction */
  rc = sqlite3_create_function_v2(db, "msgpack", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_array", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackArrayFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_object", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackObjectFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 3: Extraction */
  rc = sqlite3_create_function_v2(db, "msgpack_extract", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackExtractFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_type", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackTypeFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_type", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackTypeFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_array_length", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackArrayLengthFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_array_length", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackArrayLengthFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_error_position", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackErrorPositionFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 4: Mutation */
  rc = sqlite3_create_function_v2(db, "msgpack_set", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackSetFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_insert", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackInsertFunc2, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_replace", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackReplaceFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_remove", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackRemoveFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_array_insert", 3,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackArrayInsertFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_patch", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPatchFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_strip_nulls", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackStripNullsFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 5: Conversion */
  rc = sqlite3_create_function_v2(db, "msgpack_to_json", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackToJsonFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_to_jsonb", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackToJsonFunc, 0, 0, 0); /* alias — returns TEXT */
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_pretty", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPrettyFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_pretty", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPrettyFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_from_json", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackFromJsonFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 6: Aggregates */
  rc = sqlite3_create_window_function(db, "msgpack_group_array", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS,
         0,
         msgpackGroupArrayStep,
         msgpackGroupArrayFinal,
         msgpackGroupArrayValue,
         msgpackGroupArrayInverse,
         0);
  if( rc ) return rc;
  rc = sqlite3_create_window_function(db, "msgpack_group_object", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS,
         0,
         msgpackGroupObjectStep,
         msgpackGroupObjectFinal,
         msgpackGroupObjectValue,
         msgpackGroupObjectInverse,
         0);
  if( rc ) return rc;

  /* Phase 7: Table-valued functions */
  rc = sqlite3_create_module_v2(db, "msgpack_each", &mpVtabModule,
         (void*)0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_module_v2(db, "msgpack_tree", &mpVtabModule,
         (void*)1, 0);
  if( rc ) return rc;

  /* Version scalar */
  rc = sqlite3_create_function_v2(db, "msgpack_version", 0,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackVersionFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 8: Schema validation */
  rc = sqlite3_create_function_v2(db, "msgpack_schema_validate", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackSchemaValidateFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 9: Typed primitive constructors */
  rc = sqlite3_create_function_v2(db, "msgpack_nil", 0,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackNilFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_true", 0,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackTrueFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_false", 0,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackFalseFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_bool", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackBoolFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_float32", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackFloat32Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_int8", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackInt8Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_int16", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackInt16Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_int32", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackInt32Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_uint8", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackUint8Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_uint16", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackUint16Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_uint32", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackUint32Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_uint64", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackUint64Func, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_bin", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackBinFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_ext", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackExtFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_timestamp", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackTimestampFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_timestamp_s", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackTimestampSFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_timestamp_ns", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackTimestampNsFunc, 0, 0, 0);
  if( rc ) return rc;

  /* Phase 11: Integer-keyed property bags & schema-defined flat-read vtab */
  rc = sqlite3_create_function_v2(db, "msgpack_prop_object", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropObjectFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_prop_valid", 1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropValidFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_prop_get", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropGetFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_prop_has", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropHasFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_prop_set", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropSetFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_prop_remove", -1,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropRemoveFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_function_v2(db, "msgpack_prop_patch", 2,
         SQLITE_UTF8|SQLITE_INNOCUOUS|SQLITE_DETERMINISTIC,
         0, msgpackPropPatchFunc, 0, 0, 0);
  if( rc ) return rc;
  rc = sqlite3_create_module_v2(db, "msgpack_props", &mpPropsModule, 0, 0);
  if( rc ) return rc;

  return SQLITE_OK;
}
