/*
** test_spec_p11_propbag.c — Phase 11: Integer-Keyed Property Bags & msgpack_props
**
** Covers:
**   msgpack_prop_object — construction, ID boundaries, nested structs/arrays, errors
**   msgpack_prop_valid  — validation, non-canonical ints, duplicates, out-of-range
**   msgpack_prop_get    — scalar lookup, missing vs nil, expression indexes, errors
**   msgpack_prop_has    — presence distinction (absent vs explicit nil)
**   msgpack_prop_set    — single-pass batch insert/replace, >32 edits, preservation
**   msgpack_prop_remove — single-pass batch removal, preservation
**   msgpack_prop_patch  — RFC 7386 blob merge-patch, wide 200-key patch, nil delete
**   msgpack_props vtab  — INNER/LEFT JOIN, NULL vs {}, _present bitset, WHERE/ORDER BY,
**                         CREATE VIEW under trusted_schema=OFF, >63 cols, large IDs,
**                         interleaved cursors, statement reset, error handling
*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "sqlite3.h"

extern int sqlite3_msgpack_init(sqlite3*, char**, const sqlite3_api_routines*);

static int g_pass = 0, g_fail = 0;
#define CHECK(label, expr) \
  do { if (expr) { printf("PASS  %s\n",(label)); g_pass++; } \
       else      { printf("FAIL  %s (line %d)\n",(label), __LINE__); g_fail++; } } while(0)

static int exec_ok(sqlite3 *db, const char *sql){
  char *err = NULL;
  int rc = sqlite3_exec(db, sql, NULL, NULL, &err);
  if( rc != SQLITE_OK && err ) sqlite3_free(err);
  return rc == SQLITE_OK;
}

static int exec_err(sqlite3 *db, const char *sql){
  char *err = NULL;
  int rc = sqlite3_exec(db, sql, NULL, NULL, &err);
  if( err ) sqlite3_free(err);
  return rc != SQLITE_OK;
}

static sqlite3_int64 exec1i(sqlite3 *db, const char *sql, int *pIsNull){
  sqlite3_stmt *s = NULL;
  sqlite3_int64 v = -999999;
  if( pIsNull ) *pIsNull = 0;
  if( sqlite3_prepare_v2(db, sql, -1, &s, NULL) != SQLITE_OK ) return -999999;
  if( sqlite3_step(s) == SQLITE_ROW ){
    if( sqlite3_column_type(s, 0) == SQLITE_NULL ){
      if( pIsNull ) *pIsNull = 1;
    } else {
      v = sqlite3_column_int64(s, 0);
    }
  }
  sqlite3_finalize(s);
  return v;
}

static char *exec1t(sqlite3 *db, const char *sql){
  sqlite3_stmt *s = NULL;
  char *r = NULL;
  if( sqlite3_prepare_v2(db, sql, -1, &s, NULL) != SQLITE_OK ) return NULL;
  if( sqlite3_step(s) == SQLITE_ROW ){
    const char *z = (const char*)sqlite3_column_text(s, 0);
    if( z ) r = sqlite3_mprintf("%s", z);
  }
  sqlite3_finalize(s);
  return r;
}

static char *exec_eqp(sqlite3 *db, const char *sql){
  sqlite3_stmt *s = NULL;
  char *r = NULL;
  if( sqlite3_prepare_v2(db, sql, -1, &s, NULL) != SQLITE_OK ) return NULL;
  while( sqlite3_step(s) == SQLITE_ROW ){
    const char *z = (const char*)sqlite3_column_text(s, 3);
    if( z ){
      char *next = r ? sqlite3_mprintf("%s\n%s", r, z) : sqlite3_mprintf("%s", z);
      sqlite3_free(r);
      r = next;
    }
  }
  sqlite3_finalize(s);
  return r;
}

static int exec_blob_i(sqlite3 *db, const char *sql, const void *b, int n,
                       sqlite3_int64 *pOut, int *pIsNull){
  sqlite3_stmt *s = NULL;
  int rc = sqlite3_prepare_v2(db, sql, -1, &s, NULL);
  if( pIsNull ) *pIsNull = 0;
  if( rc != SQLITE_OK ) return rc;
  sqlite3_bind_blob(s, 1, b, n, SQLITE_STATIC);
  rc = sqlite3_step(s);
  if( rc == SQLITE_ROW ){
    if( sqlite3_column_type(s, 0) == SQLITE_NULL ){
      if( pIsNull ) *pIsNull = 1;
    } else if( pOut ){
      *pOut = sqlite3_column_int64(s, 0);
    }
    rc = SQLITE_OK;
  }
  sqlite3_finalize(s);
  return rc;
}

static void test_prop_object_and_boundaries(sqlite3 *db){
  int isNull = 0;
  char *t;

  /* Empty property bag */
  CHECK("prop_object empty valid",
    exec1i(db, "SELECT msgpack_prop_valid(msgpack_prop_object())", NULL) == 1);
  CHECK("prop_object empty len=1 (0x80)",
    exec1i(db, "SELECT length(msgpack_prop_object())", NULL) == 1);

  /* ID boundaries: 0, 127, 128, 255, 256, 65535, 65536, 2^32-1, 2^32, INT64_MAX */
  CHECK("prop_object ID boundaries round-trip",
    exec1i(db,
      "WITH b AS (SELECT msgpack_prop_object("
      "  0, 'z', 127, 127, 128, 128, 255, 255, 256, 256,"
      "  65535, 65535, 65536, 65536, 4294967295, 32, 4294967296, 33,"
      "  9223372036854775807, 'max') AS m)"
      "SELECT msgpack_prop_valid(m)"
      "  AND msgpack_prop_get(m, 0) = 'z'"
      "  AND msgpack_prop_get(m, 127) = 127"
      "  AND msgpack_prop_get(m, 128) = 128"
      "  AND msgpack_prop_get(m, 255) = 255"
      "  AND msgpack_prop_get(m, 256) = 256"
      "  AND msgpack_prop_get(m, 65535) = 65535"
      "  AND msgpack_prop_get(m, 65536) = 65536"
      "  AND msgpack_prop_get(m, 4294967295) = 32"
      "  AND msgpack_prop_get(m, 4294967296) = 33"
      "  AND msgpack_prop_get(m, 9223372036854775807) = 'max'"
      " FROM b", NULL) == 1);

  /* Missing vs explicit nil */
  CHECK("prop_get missing is NULL",
    (exec1i(db, "SELECT msgpack_prop_get(msgpack_prop_object(1, NULL), 2)", &isNull), isNull == 1));
  CHECK("prop_get explicit nil is NULL",
    (exec1i(db, "SELECT msgpack_prop_get(msgpack_prop_object(1, NULL), 1)", &isNull), isNull == 1));
  CHECK("prop_has missing is 0",
    exec1i(db, "SELECT msgpack_prop_has(msgpack_prop_object(1, NULL), 2)", NULL) == 0);
  CHECK("prop_has explicit nil is 1",
    exec1i(db, "SELECT msgpack_prop_has(msgpack_prop_object(1, NULL), 1)", NULL) == 1);
  CHECK("prop_get NULL input returns NULL",
    (exec1i(db, "SELECT msgpack_prop_get(NULL, 1)", &isNull), isNull == 1));
  CHECK("prop_has NULL input returns NULL",
    (exec1i(db, "SELECT msgpack_prop_has(NULL, 1)", &isNull), isNull == 1));
  CHECK("prop_valid NULL input returns NULL",
    (exec1i(db, "SELECT msgpack_prop_valid(NULL)", &isNull), isNull == 1));

  /* Nested structs, primitive arrays, struct arrays, bin, ext, timestamp */
  t = exec1t(db,
    "WITH b AS (SELECT msgpack_prop_object("
    "  1, msgpack_object('street', 'Main', 'zip', 19341),"
    "  2, msgpack_array(10, 20, 30),"
    "  3, msgpack_array(msgpack_object('x', 1.5), msgpack_object('x', 2.5)),"
    "  4, msgpack_bin(X'DEADBEEF'),"
    "  5, msgpack_ext(7, X'0102'),"
    "  6, msgpack_timestamp(1768478400)"
    ") AS m)"
    "SELECT msgpack_extract(msgpack_prop_get(m, 1), '$.street') || '|'"
    "  || msgpack_extract(msgpack_prop_get(m, 2), '$[2]') || '|'"
    "  || msgpack_extract(msgpack_prop_get(m, 3), '$[1].x') || '|'"
    "  || hex(msgpack_prop_get(m, 4)) || '|'"
    "  || msgpack_type(msgpack_prop_get(m, 5)) || '|'"
    "  || msgpack_prop_get(m, 6)"
    " FROM b");
  CHECK("nested struct/arrays/bin/ext/timestamp round-trip",
    t && strcmp(t, "Main|30|2.5|C404DEADBEEF|ext|1768478400") == 0);
  sqlite3_free(t);

  /* Error cases */
  CHECK("prop_object odd argc error", exec_err(db, "SELECT msgpack_prop_object(1)"));
  CHECK("prop_object negative id error", exec_err(db, "SELECT msgpack_prop_object(-1, 'a')"));
  CHECK("prop_object text id error", exec_err(db, "SELECT msgpack_prop_object('1', 'a')"));
  CHECK("prop_object real id error", exec_err(db, "SELECT msgpack_prop_object(1.0, 'a')"));
  CHECK("prop_object null id error", exec_err(db, "SELECT msgpack_prop_object(NULL, 'a')"));
  CHECK("prop_object duplicate id error", exec_err(db, "SELECT msgpack_prop_object(5, 'a', 5, 'b')"));
  CHECK("prop_get negative id error", exec_err(db, "SELECT msgpack_prop_get(msgpack_prop_object(1, 2), -1)"));
  CHECK("prop_get non-blob error", exec_err(db, "SELECT msgpack_prop_get('abc', 1)"));
  CHECK("prop_get array blob error", exec_err(db, "SELECT msgpack_prop_get(msgpack_array(1,2), 1)"));
}

static void test_encodings_and_corruption(sqlite3 *db){
  sqlite3_int64 v = 0;
  /* Non-canonical nonnegative int encodings:
  ** fixmap(4):
  **   int8(5)   -> 10   : d0 05 0a
  **   int16(6)  -> 20   : d1 00 06 14
  **   int32(7)  -> 30   : d2 00 00 00 07 1e
  **   int64(8)  -> 40   : d3 00 00 00 00 00 00 00 08 28
  */
  static const unsigned char noncanon[] = {
    0x84,
    0xd0, 0x05, 0x0a,
    0xd1, 0x00, 0x06, 0x14,
    0xd2, 0x00, 0x00, 0x00, 0x07, 0x1e,
    0xd3, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x28
  };
  CHECK("non-canonical int8/16/32/64 keys valid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", noncanon, sizeof(noncanon), &v, NULL) == SQLITE_OK && v == 1);
  CHECK("non-canonical int8 key=5 lookup",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 5)", noncanon, sizeof(noncanon), &v, NULL) == SQLITE_OK && v == 10);
  CHECK("non-canonical int16 key=6 lookup",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 6)", noncanon, sizeof(noncanon), &v, NULL) == SQLITE_OK && v == 20);
  CHECK("non-canonical int32 key=7 lookup",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 7)", noncanon, sizeof(noncanon), &v, NULL) == SQLITE_OK && v == 30);
  CHECK("non-canonical int64 key=8 lookup",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 8)", noncanon, sizeof(noncanon), &v, NULL) == SQLITE_OK && v == 40);

  /* Duplicate key across different encodings: posfixint(5) and uint16(5) */
  static const unsigned char dup_enc[] = { 0x82, 0x05, 0x01, 0xcd, 0x00, 0x05, 0x02 };
  CHECK("duplicate key across encodings invalid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", dup_enc, sizeof(dup_enc), &v, NULL) == SQLITE_OK && v == 0);
  CHECK("prop_get rejects duplicate requested key",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 5)", dup_enc, sizeof(dup_enc), &v, NULL) != SQLITE_OK);

  /* Duplicate unrequested key: valid=0, requested key=5 rejected, unrequested key=1 readable (O(1) read) */
  static const unsigned char dup_other[] = { 0x83, 0x05, 0x01, 0x05, 0x02, 0x01, 0x09 };
  CHECK("duplicate unrequested key invalid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", dup_other, sizeof(dup_other), &v, NULL) == SQLITE_OK && v == 0);
  CHECK("prop_get O(1) read allows lookup of non-duplicated key",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 1)", dup_other, sizeof(dup_other), &v, NULL) == SQLITE_OK && v == 9);

  /* Negative fixint key (-1 = 0xff) */
  static const unsigned char neg_key[] = { 0x81, 0xff, 0x01 };
  CHECK("negative fixint key invalid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", neg_key, sizeof(neg_key), &v, NULL) == SQLITE_OK && v == 0);
  CHECK("prop_get rejects negative key in map",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 1)", neg_key, sizeof(neg_key), &v, NULL) != SQLITE_OK);

  /* uint64 > INT64_MAX (0x8000000000000000) */
  static const unsigned char u64_ovf[] = { 0x81, 0xcf, 0x80, 0,0,0,0,0,0,0, 0x01 };
  CHECK("uint64 > INT64_MAX key invalid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", u64_ovf, sizeof(u64_ovf), &v, NULL) == SQLITE_OK && v == 0);
  CHECK("prop_get rejects uint64 > INT64_MAX key",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 1)", u64_ovf, sizeof(u64_ovf), &v, NULL) != SQLITE_OK);

  /* Mixed map: string key "a" + int key 1 */
  static const unsigned char mixed[] = { 0x82, 0xa1, 'a', 0x2a, 0x01, 0x63 };
  CHECK("mixed string+int map valid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", mixed, sizeof(mixed), &v, NULL) == SQLITE_OK && v == 1);
  CHECK("mixed map int lookup succeeds",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 1)", mixed, sizeof(mixed), &v, NULL) == SQLITE_OK && v == 99);
  CHECK("mixed map preserves string key across prop_set",
    exec_blob_i(db, "SELECT msgpack_extract(msgpack_prop_set(?, 2, 77), '$.a')", mixed, sizeof(mixed), &v, NULL) == SQLITE_OK && v == 42);

  /* Trailing bytes & truncated map */
  static const unsigned char trailing[] = { 0x81, 0x01, 0x02, 0x00 };
  static const unsigned char truncated[] = { 0x82, 0x01, 0x02 };
  CHECK("trailing bytes invalid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", trailing, sizeof(trailing), &v, NULL) == SQLITE_OK && v == 0);
  CHECK("prop_get rejects trailing bytes",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 1)", trailing, sizeof(trailing), &v, NULL) != SQLITE_OK);
  CHECK("truncated map invalid",
    exec_blob_i(db, "SELECT msgpack_prop_valid(?)", truncated, sizeof(truncated), &v, NULL) == SQLITE_OK && v == 0);
  CHECK("prop_get rejects truncated map",
    exec_blob_i(db, "SELECT msgpack_prop_get(?, 1)", truncated, sizeof(truncated), &v, NULL) != SQLITE_OK);
}

static void test_mutations_and_patch(sqlite3 *db){
  int isNull = 0;

  /* Batch set: replace existing + insert new + set explicit NULL + preserve untouched */
  CHECK("prop_set batch replace/insert/nil/preserve",
    exec1i(db,
      "WITH b0 AS (SELECT msgpack_prop_object(1, 'old', 2, msgpack_array(1,2,3), 3, 100) AS m),"
      "     b1 AS (SELECT msgpack_prop_set(m, 1, 'new', 3, NULL, 4, 400) AS m FROM b0)"
      "SELECT msgpack_prop_valid(m)"
      "  AND msgpack_prop_get(m, 1) = 'new'"
      "  AND msgpack_extract(msgpack_prop_get(m, 2), '$[1]') = 2"
      "  AND msgpack_prop_has(m, 3) = 1"
      "  AND msgpack_prop_get(m, 3) IS NULL"
      "  AND msgpack_prop_get(m, 4) = 400"
      " FROM b1", NULL) == 1);

  /* Batch set with >32 edits (exercises heap path) */
  CHECK("prop_set >32 edits heap path",
    exec1i(db,
      "WITH b1 AS (SELECT msgpack_prop_set(msgpack_prop_object(),"
      "  1,1, 2,2, 3,3, 4,4, 5,5, 6,6, 7,7, 8,8, 9,9, 10,10,"
      "  11,11, 12,12, 13,13, 14,14, 15,15, 16,16, 17,17, 18,18, 19,19, 20,20,"
      "  21,21, 22,22, 23,23, 24,24, 25,25, 26,26, 27,27, 28,28, 29,29, 30,30,"
      "  31,31, 32,32, 33,33, 34,34, 35,35, 36,36, 37,37, 38,38, 39,39, 40,40) AS m)"
      "SELECT msgpack_prop_valid(m) AND msgpack_prop_get(m, 1)=1 AND msgpack_prop_get(m, 40)=40 FROM b1",
      NULL) == 1);

  CHECK("prop_set duplicate arg ID error",
    exec_err(db, "SELECT msgpack_prop_set(msgpack_prop_object(), 1, 'a', 1, 'b')"));
  CHECK("prop_set NULL input returns NULL",
    (exec1i(db, "SELECT msgpack_prop_set(NULL, 1, 'a')", &isNull), isNull == 1));

  /* Batch remove */
  CHECK("prop_remove batch + missing key no-op",
    exec1i(db,
      "WITH b0 AS (SELECT msgpack_prop_object(1, 'a', 2, 'b', 3, 'c', 4, 'd') AS m),"
      "     b1 AS (SELECT msgpack_prop_remove(m, 2, 4, 999) AS m FROM b0)"
      "SELECT msgpack_prop_valid(m)"
      "  AND msgpack_prop_has(m, 1) = 1 AND msgpack_prop_get(m, 1) = 'a'"
      "  AND msgpack_prop_has(m, 2) = 0"
      "  AND msgpack_prop_has(m, 3) = 1 AND msgpack_prop_get(m, 3) = 'c'"
      "  AND msgpack_prop_has(m, 4) = 0"
      " FROM b1", NULL) == 1);

  /* Blob-based msgpack_prop_patch: replace, insert, nil-delete, NULL patch, empty patch */
  CHECK("prop_patch replace/insert/nil-delete",
    exec1i(db,
      "WITH b0 AS (SELECT msgpack_prop_object(1, 'keep', 2, 'old', 3, 'del') AS m),"
      "     p  AS (SELECT msgpack_prop_object(2, 'new', 3, NULL, 4, 'add', 5, NULL) AS pm),"
      "     b1 AS (SELECT msgpack_prop_patch(m, pm) AS m FROM b0, p)"
      "SELECT msgpack_prop_valid(m)"
      "  AND msgpack_prop_get(m, 1) = 'keep'"
      "  AND msgpack_prop_get(m, 2) = 'new'"
      "  AND msgpack_prop_has(m, 3) = 0"
      "  AND msgpack_prop_get(m, 4) = 'add'"
      "  AND msgpack_prop_has(m, 5) = 0"
      " FROM b1", NULL) == 1);

  CHECK("prop_patch NULL patch returns valid copy",
    exec1i(db,
      "SELECT msgpack_prop_get(msgpack_prop_patch(msgpack_prop_object(1, 42), NULL), 1)",
      NULL) == 42);

  CHECK("prop_patch rejects string-keyed patch",
    exec_err(db,
      "SELECT msgpack_prop_patch(msgpack_prop_object(1, 2), msgpack_object('a', 3))"));

  /* Wide 200-key patch (constructed in C, avoiding variadic arg limits) */
  {
    /* Build 200-entry map: map16(200) + [i -> i*10] */
    unsigned char patch[2048];
    int pos = 0, i;
    patch[pos++] = 0xde; patch[pos++] = 0x00; patch[pos++] = 200;
    for( i = 0; i < 200; i++ ){
      if( i <= 127 ){ patch[pos++] = (unsigned char)i; }
      else { patch[pos++] = 0xcc; patch[pos++] = (unsigned char)i; }
      /* value = i * 10 as uint16 */
      patch[pos++] = 0xcd;
      patch[pos++] = (unsigned char)((i * 10) >> 8);
      patch[pos++] = (unsigned char)((i * 10) & 0xff);
    }
    sqlite3_int64 ok = 0;
    CHECK("prop_patch 200-key wide patch",
      exec_blob_i(db,
        "WITH m AS (SELECT msgpack_prop_patch(msgpack_prop_object(), ?) AS b)"
        "SELECT msgpack_prop_valid(b)"
        "  AND msgpack_prop_get(b, 0) = 0"
        "  AND msgpack_prop_get(b, 127) = 1270"
        "  AND msgpack_prop_get(b, 199) = 1990 FROM m",
        patch, pos, &ok, NULL) == SQLITE_OK && ok == 1);
  }
}

static void test_vtab_and_indexes(sqlite3 *db){
  char *t;

  /* Invalid vtab declarations */
  CHECK("vtab 0 cols rejected",
    exec_err(db, "CREATE VIRTUAL TABLE temp.bad0 USING msgpack_props()"));
  CHECK("vtab reserved _data rejected",
    exec_err(db, "CREATE VIRTUAL TABLE temp.bad1 USING msgpack_props(_data 1)"));
  CHECK("vtab reserved _present rejected",
    exec_err(db, "CREATE VIRTUAL TABLE temp.bad2 USING msgpack_props(_present 1)"));
  CHECK("vtab duplicate ID rejected",
    exec_err(db, "CREATE VIRTUAL TABLE temp.bad3 USING msgpack_props(a 1, b 1)"));
  {
    char *err = NULL;
    int rc = sqlite3_exec(db, "CREATE VIRTUAL TABLE temp.bad4 USING msgpack_props(a 1, A 2)", NULL, NULL, &err);
    CHECK("vtab duplicate name rejected with msgpack_props error",
      rc != SQLITE_OK && err && strstr(err, "duplicate column name in msgpack_props") != NULL);
    sqlite3_free(err);
  }
  CHECK("vtab negative ID rejected",
    exec_err(db, "CREATE VIRTUAL TABLE temp.bad5 USING msgpack_props(a -1)"));
  CHECK("vtab invalid type rejected",
    exec_err(db, "CREATE VIRTUAL TABLE temp.bad6 USING msgpack_props(a 1 BOGUS)"));

  /* Create source table and temp vtab */
  CHECK("create pipes table", exec_ok(db,
    "CREATE TABLE pipes(id INTEGER PRIMARY KEY, props BLOB);"
    "INSERT INTO pipes VALUES"
    "  (1, msgpack_prop_object(1, 'P-100', 2, 12.5, 3, 'steel', 4, msgpack_array(10, 20))),"
    "  (2, msgpack_prop_object(1, 'P-200', 2, NULL, 3, 'pvc')),"
    "  (3, msgpack_prop_object()),"
    "  (4, NULL);"));

  CHECK("create temp pipe_props vtab", exec_ok(db,
    "CREATE VIRTUAL TABLE temp.pipe_props USING msgpack_props("
    "  code 1 TEXT, diameter 2 REAL, material 3 TEXT, tags 4 BLOB"
    ");"));

  /* Bare query without _data = ... must fail (SQLITE_CONSTRAINT) */
  CHECK("vtab without _data constraint rejected",
    exec_err(db, "SELECT * FROM temp.pipe_props"));

  /* INNER JOIN: 3 rows (id=4 NULL excluded, id=3 {} included) */
  CHECK("vtab INNER JOIN cardinality (NULL=0, {}=1)",
    exec1i(db,
      "SELECT count(*) FROM pipes p JOIN temp.pipe_props pp ON pp._data = p.props",
      NULL) == 3);

  /* LEFT JOIN: all 4 rows preserved */
  CHECK("vtab LEFT JOIN cardinality (all 4 rows)",
    exec1i(db,
      "SELECT count(*) FROM pipes p LEFT JOIN temp.pipe_props pp ON pp._data = p.props",
      NULL) == 4);

  /* WHERE + ORDER BY + nested array extraction */
  t = exec1t(db,
    "SELECT group_concat(id || ':' || coalesce(code, '-') || ':' || coalesce(material, '-'), ',')"
    " FROM (SELECT p.id AS id, pp.code AS code, pp.material AS material"
    "       FROM pipes p LEFT JOIN temp.pipe_props pp ON pp._data = p.props"
    "       ORDER BY p.id)");
  CHECK("vtab LEFT JOIN values & ordering",
    t && strcmp(t, "1:P-100:steel,2:P-200:pvc,3:-:-,4:-:-") == 0);
  sqlite3_free(t);

  CHECK("vtab WHERE filter + nested BLOB column",
    exec1i(db,
      "SELECT msgpack_extract(pp.tags, '$[1]')"
      " FROM pipes p JOIN temp.pipe_props pp ON pp._data = p.props"
      " WHERE pp.diameter > 10.0 AND pp.material = 'steel'", NULL) == 20);

  /* _present bitset:
  ** Row 1: cols 0,1,2,3 present => 0x0F (15)
  ** Row 2: cols 0,1(nil!),2 present, col 3 absent => 0x07 (7)
  ** Row 3 ({}): none present => 0x00 (0)
  */
  t = exec1t(db,
    "SELECT group_concat(p.id || '=' || hex(pp._present), ',')"
    " FROM (SELECT id, props FROM pipes ORDER BY id) p"
    " JOIN temp.pipe_props pp ON pp._data = p.props");
  CHECK("vtab _present bitset distinguishes nil vs absent",
    t && strcmp(t, "1=0F,2=07,3=00") == 0);
  sqlite3_free(t);

  /* SQLITE_VTAB_INNOCUOUS: CREATE VIEW usable with trusted_schema=OFF */
  CHECK("vtab in CREATE VIEW with trusted_schema=OFF",
    exec_ok(db,
      "CREATE VIRTUAL TABLE main.pipe_props_m USING msgpack_props("
      "  code 1 TEXT, diameter 2 REAL, material 3 TEXT"
      ");"
      "CREATE VIEW main.v_pipes AS"
      "  SELECT p.id, pp.code, pp.diameter, pp.material"
      "  FROM pipes p LEFT JOIN main.pipe_props_m pp ON pp._data = p.props;"
      "PRAGMA trusted_schema = OFF;")
    && exec1i(db, "SELECT count(*) FROM main.v_pipes WHERE material = 'steel'", NULL) == 1);
  exec_ok(db, "PRAGMA trusted_schema = ON;");

  /* Expression index on msgpack_prop_get */
  CHECK("expression index on msgpack_prop_get",
    exec_ok(db, "CREATE INDEX idx_pipes_code ON pipes(msgpack_prop_get(props, 1))")
    && exec1i(db, "SELECT id FROM pipes WHERE msgpack_prop_get(props, 1) = 'P-200'", NULL) == 2);
  t = exec_eqp(db,
    "EXPLAIN QUERY PLAN SELECT id FROM pipes WHERE msgpack_prop_get(props, 1) = 'P-200'");
  CHECK("expression index used in query plan",
    t && strstr(t, "idx_pipes_code") != NULL);
  sqlite3_free(t);

  /* Verify vtab is always inner loop in EXPLAIN QUERY PLAN */
  t = exec_eqp(db,
    "EXPLAIN QUERY PLAN SELECT p.id, pp.code, pp.diameter"
    " FROM pipes p JOIN temp.pipe_props pp ON pp._data = p.props");
  CHECK("vtab join plan puts source table outer, pipe_props inner",
    t && strstr(t, "SCAN p") != NULL && strstr(t, "SCAN pp VIRTUAL TABLE") != NULL
      && strstr(t, "SCAN p") < strstr(t, "SCAN pp VIRTUAL TABLE"));
  sqlite3_free(t);

  /* Wide schema > 63 columns (80 columns) + hash-table path (ID >= 4096 & INT64_MAX) */
  {
    char ddl[4096];
    int pos = 0, i;
    pos += snprintf(ddl + pos, sizeof(ddl) - pos,
      "CREATE VIRTUAL TABLE temp.wide_props USING msgpack_props(");
    for( i = 0; i < 79; i++ ){
      pos += snprintf(ddl + pos, sizeof(ddl) - pos, "%sc%d %d INTEGER",
        i ? ", " : "", i, i * 100);
    }
    snprintf(ddl + pos, sizeof(ddl) - pos, ", c_max 9223372036854775807 TEXT)");
    CHECK("vtab 80-col + INT64_MAX hash-table declaration", exec_ok(db, ddl));
    CHECK("vtab 80-col projection & 10-byte _present",
      exec1i(db,
        "WITH src AS (SELECT msgpack_prop_object("
        "  0, 111, 6400, 222, 7800, 333, 9223372036854775807, 'hi') AS b)"
        "SELECT (w.c0 = 111 AND w.c64 = 222 AND w.c78 = 333"
        "  AND w.c_max = 'hi' AND w.c1 IS NULL AND length(w._present) = 10)"
        " FROM src JOIN temp.wide_props w ON w._data = src.b", NULL) == 1);
  }

  /* Statement reuse (sqlite3_reset) & interleaved cursors (self-join) */
  {
    sqlite3_stmt *s = NULL;
    int rc = sqlite3_prepare_v2(db,
      "SELECT pp.code FROM pipes p JOIN temp.pipe_props pp ON pp._data = p.props WHERE p.id = ?",
      -1, &s, NULL);
    int ok = (rc == SQLITE_OK);
    if( ok ){
      sqlite3_bind_int(s, 1, 1);
      ok = ok && (sqlite3_step(s) == SQLITE_ROW)
              && strcmp((const char*)sqlite3_column_text(s, 0), "P-100") == 0;
      sqlite3_reset(s);
      sqlite3_bind_int(s, 1, 2);
      ok = ok && (sqlite3_step(s) == SQLITE_ROW)
              && strcmp((const char*)sqlite3_column_text(s, 0), "P-200") == 0;
      sqlite3_reset(s);
      sqlite3_bind_int(s, 1, 4);
      ok = ok && (sqlite3_step(s) == SQLITE_DONE);
    }
    sqlite3_finalize(s);
    CHECK("vtab prepared statement reset & reuse", ok);
  }
  CHECK("vtab interleaved self-join cursors",
    exec1i(db,
      "SELECT count(*) FROM pipes p1"
      " JOIN temp.pipe_props a ON a._data = p1.props"
      " JOIN pipes p2 ON p2.id > p1.id"
      " JOIN temp.pipe_props b ON b._data = p2.props"
      " WHERE a.code = 'P-100' AND b.code = 'P-200'", NULL) == 1);

  /* Malformed & duplicate-key BLOBs fail cleanly in vtab */
  CHECK("vtab rejects non-map BLOB",
    exec_err(db,
      "WITH src AS (SELECT msgpack_array(1,2) AS b)"
      "SELECT pp.code FROM src JOIN temp.pipe_props pp ON pp._data = src.b"));
  CHECK("vtab rejects duplicate mapped property ID",
    exec_err(db,
      "WITH src AS (SELECT X'8201010102' AS b)"
      "SELECT pp.code FROM src JOIN temp.pipe_props pp ON pp._data = src.b"));
}

int main(void){
  sqlite3 *db = NULL;
  if( sqlite3_open(":memory:", &db) != SQLITE_OK ){
    fprintf(stderr, "cannot open db\n");
    return 1;
  }
  if( sqlite3_msgpack_init(db, NULL, NULL) != SQLITE_OK ){
    fprintf(stderr, "cannot init msgpack\n");
    return 1;
  }

  test_prop_object_and_boundaries(db);
  test_encodings_and_corruption(db);
  test_mutations_and_patch(db);
  test_vtab_and_indexes(db);

  sqlite3_close(db);
  printf("\n%d passed, %d failed\n", g_pass, g_fail);
  return g_fail ? 1 : 0;
}
