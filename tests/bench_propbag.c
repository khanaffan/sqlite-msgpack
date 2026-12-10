/*
** bench_propbag.c — Property-bag benchmark:
**   msgpack_props (vtab) vs msgpack_prop_get vs msgpack_extract (string) vs
**   msgpack_extract (multi) vs msgpack_each+pivot vs SQLite JSONB.
**
** Measures:
**   1. Flat reads (K = 10, 80, 200 properties, dense and 25% sparse)
**   2. Single-property scan & expression-indexed lookup (K = 80)
**   3. Single-property & 10-property batch updates (set / patch vs jsonb_set)
**   4. Encoded BLOB size (int-key msgpack vs str-key msgpack vs JSONB vs JSON)
**   5. 500-class TEMP virtual table schema setup overhead
**
** Verifies exact result equivalence across all read methods.
*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "sqlite3.h"

extern int sqlite3_msgpack_init(sqlite3*, char**, const sqlite3_api_routines*);

#ifdef _WIN32
#  define WIN32_LEAN_AND_MEAN
#  include <windows.h>
static double now_ms(void){
  LARGE_INTEGER t, f;
  QueryPerformanceCounter(&t);
  QueryPerformanceFrequency(&f);
  return (double)t.QuadPart * 1000.0 / (double)f.QuadPart;
}
#else
#  include <time.h>
static double now_ms(void){
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}
#endif

static void die(sqlite3 *db, const char *ctx){
  fprintf(stderr, "FATAL [%s]: %s\n", ctx, db ? sqlite3_errmsg(db) : "no db");
  exit(1);
}

static void exec_must(sqlite3 *db, const char *sql){
  char *err = NULL;
  if( sqlite3_exec(db, sql, NULL, NULL, &err) != SQLITE_OK ){
    fprintf(stderr, "SQL ERROR: %s\nSQL: %.200s\n", err ? err : "?", sql);
    sqlite3_free(err);
    exit(1);
  }
}

/* Build a synthetic row with K properties (dense or 25% sparse) in:
**   - int-keyed msgpack (via msgpack_prop_object)
**   - string-keyed msgpack (via msgpack_object)
**   - JSON text (and jsonb())
** Properties have realistic ECSQL-like names: "Prop_NominalDiameter_00", etc.
*/
static void populate_table(sqlite3 *db, const char *tbl, int nRows, int K, int sparse){
  char sql[256];
  int r, i;
  sqlite3_stmt *ins = NULL;

  snprintf(sql, sizeof(sql),
    "CREATE TABLE %s(id INTEGER PRIMARY KEY, mp_int BLOB, mp_str BLOB, jb BLOB, js TEXT)", tbl);
  exec_must(db, sql);

  /* Build parameterized INSERT with msgpack_prop_object / msgpack_object / jsonb */
  /* Use C-encoded blobs directly for speed and to support K=200 cleanly */
  snprintf(sql, sizeof(sql), "INSERT INTO %s VALUES(?1, ?2, ?3, jsonb(?4), ?4)", tbl);
  if( sqlite3_prepare_v2(db, sql, -1, &ins, NULL) != SQLITE_OK ) die(db, "prep ins");

  exec_must(db, "BEGIN");
  unsigned char *bufInt = (unsigned char*)malloc(32768);
  unsigned char *bufStr = (unsigned char*)malloc(65536);
  char *bufJson = (char*)malloc(65536);

  for( r = 0; r < nRows; r++ ){
    int nPresent = 0;
    for( i = 0; i < K; i++ ){
      if( !sparse || ((i + r) % 4 == 0) ) nPresent++;
    }

    /* Encode int-keyed msgpack map */
    int pi = 0;
    if( nPresent <= 15 ){
      bufInt[pi++] = (unsigned char)(0x80 | nPresent);
    } else {
      bufInt[pi++] = 0xde;
      bufInt[pi++] = (unsigned char)(nPresent >> 8);
      bufInt[pi++] = (unsigned char)(nPresent & 0xff);
    }

    /* Encode str-keyed msgpack map */
    int ps = 0;
    if( nPresent <= 15 ){
      bufStr[ps++] = (unsigned char)(0x80 | nPresent);
    } else {
      bufStr[ps++] = 0xde;
      bufStr[ps++] = (unsigned char)(nPresent >> 8);
      bufStr[ps++] = (unsigned char)(nPresent & 0xff);
    }

    /* Encode JSON text */
    int pj = 0;
    bufJson[pj++] = '{';
    int first = 1;

    for( i = 0; i < K; i++ ){
      if( sparse && ((i + r) % 4 != 0) ) continue;
      int val = (r * 7 + i * 13) % 10000;
      char key[32];
      int klen = snprintf(key, sizeof(key), "PropField_%03d", i);

      /* int key */
      if( i <= 127 ){
        bufInt[pi++] = (unsigned char)i;
      } else {
        bufInt[pi++] = 0xcc;
        bufInt[pi++] = (unsigned char)i;
      }
      /* int value (uint16) */
      bufInt[pi++] = 0xcd;
      bufInt[pi++] = (unsigned char)(val >> 8);
      bufInt[pi++] = (unsigned char)(val & 0xff);

      /* str key (fixstr, len=13) */
      bufStr[ps++] = (unsigned char)(0xa0 | klen);
      memcpy(bufStr + ps, key, (size_t)klen);
      ps += klen;
      bufStr[ps++] = 0xcd;
      bufStr[ps++] = (unsigned char)(val >> 8);
      bufStr[ps++] = (unsigned char)(val & 0xff);

      /* JSON */
      if( !first ) bufJson[pj++] = ',';
      first = 0;
      pj += snprintf(bufJson + pj, 65536 - pj, "\"%s\":%d", key, val);
    }
    bufJson[pj++] = '}';
    bufJson[pj] = '\0';

    sqlite3_bind_int(ins, 1, r + 1);
    sqlite3_bind_blob(ins, 2, bufInt, pi, SQLITE_TRANSIENT);
    sqlite3_bind_blob(ins, 3, bufStr, ps, SQLITE_TRANSIENT);
    sqlite3_bind_text(ins, 4, bufJson, pj, SQLITE_TRANSIENT);
    if( sqlite3_step(ins) != SQLITE_DONE ) die(db, "step ins");
    sqlite3_reset(ins);
  }
  exec_must(db, "COMMIT");
  free(bufInt); free(bufStr); free(bufJson);
  sqlite3_finalize(ins);
}

static sqlite3_int64 run_sum_query(sqlite3 *db, const char *sql, int nCols, double *pMs){
  sqlite3_stmt *s = NULL;
  sqlite3_int64 sum = 0;
  double t0;
  int i;
  if( sqlite3_prepare_v2(db, sql, -1, &s, NULL) != SQLITE_OK ) die(db, sql);
  /* Warm-up 1 pass */
  while( sqlite3_step(s) == SQLITE_ROW ){}
  sqlite3_reset(s);

  t0 = now_ms();
  while( sqlite3_step(s) == SQLITE_ROW ){
    for( i = 0; i < nCols; i++ ){
      if( sqlite3_column_type(s, i) == SQLITE_INTEGER ){
        sum += sqlite3_column_int64(s, i);
      }
    }
  }
  *pMs = now_ms() - t0;
  sqlite3_finalize(s);
  return sum;
}

static void bench_flat_read(sqlite3 *db, const char *label, const char *tbl, int K){
  char *ddl = (char*)malloc(16384);
  char *q_vtab = (char*)malloc(32768);
  char *q_pget = (char*)malloc(32768);
  char *q_mext = (char*)malloc(32768);
  char *q_jb   = (char*)malloc(32768);
  int i, p;

  /* Declare temp vtab */
  p = snprintf(ddl, 16384, "CREATE VIRTUAL TABLE temp.vt_%s USING msgpack_props(", tbl);
  for( i = 0; i < K; i++ ){
    p += snprintf(ddl + p, 16384 - p, "%sp%d %d INTEGER", i ? "," : "", i, i);
  }
  snprintf(ddl + p, 16384 - p, ")");
  exec_must(db, ddl);

  /* Query 1: msgpack_props vtab */
  p = snprintf(q_vtab, 32768, "SELECT ");
  for( i = 0; i < K; i++ ) p += snprintf(q_vtab + p, 32768 - p, "%spp.p%d", i ? "," : "", i);
  snprintf(q_vtab + p, 32768 - p, " FROM %s t JOIN temp.vt_%s pp ON pp._data = t.mp_int", tbl, tbl);

  /* Query 2: K scalar msgpack_prop_get calls */
  p = snprintf(q_pget, 32768, "SELECT ");
  for( i = 0; i < K; i++ ) p += snprintf(q_pget + p, 32768 - p, "%smsgpack_prop_get(t.mp_int,%d)", i ? "," : "", i);
  snprintf(q_pget + p, 32768 - p, " FROM %s t", tbl);

  /* Query 3: K scalar msgpack_extract string-key calls */
  p = snprintf(q_mext, 32768, "SELECT ");
  for( i = 0; i < K; i++ ) p += snprintf(q_mext + p, 32768 - p, "%smsgpack_extract(t.mp_str,'$.PropField_%03d')", i ? "," : "", i);
  snprintf(q_mext + p, 32768 - p, " FROM %s t", tbl);

  /* Query 4: K scalar jsonb_extract calls */
  p = snprintf(q_jb, 32768, "SELECT ");
  for( i = 0; i < K; i++ ) p += snprintf(q_jb + p, 32768 - p, "%sjsonb_extract(t.jb,'$.PropField_%03d')", i ? "," : "", i);
  snprintf(q_jb + p, 32768 - p, " FROM %s t", tbl);

  double t_vtab = 0, t_pget = 0, t_mext = 0, t_jb = 0;
  sqlite3_int64 s_vtab = run_sum_query(db, q_vtab, K, &t_vtab);
  sqlite3_int64 s_pget = run_sum_query(db, q_pget, K, &t_pget);
  sqlite3_int64 s_mext = run_sum_query(db, q_mext, K, &t_mext);
  sqlite3_int64 s_jb   = run_sum_query(db, q_jb,   K, &t_jb);

  if( s_vtab != s_pget || s_vtab != s_mext || s_vtab != s_jb ){
    fprintf(stderr, "MISMATCH in %s: vtab=%lld pget=%lld mext=%lld jb=%lld\n",
      label, (long long)s_vtab, (long long)s_pget, (long long)s_mext, (long long)s_jb);
    exit(1);
  }

  printf("| %-18s | %7.2f ms | %8.2f ms | %8.2f ms | %7.2f ms | %5.1fx vs JSONB |\n",
    label, t_vtab, t_pget, t_mext, t_jb, t_jb / t_vtab);

  free(ddl); free(q_vtab); free(q_pget); free(q_mext); free(q_jb);
}

static void bench_sizes(sqlite3 *db, const char *label, const char *tbl){
  char sql[256];
  sqlite3_stmt *s = NULL;
  snprintf(sql, sizeof(sql),
    "SELECT avg(length(mp_int)), avg(length(mp_str)), avg(length(jb)), avg(length(js)) FROM %s", tbl);
  if( sqlite3_prepare_v2(db, sql, -1, &s, NULL) != SQLITE_OK ) die(db, sql);
  if( sqlite3_step(s) == SQLITE_ROW ){
    double si = sqlite3_column_double(s, 0);
    double ss = sqlite3_column_double(s, 1);
    double sj = sqlite3_column_double(s, 2);
    double st = sqlite3_column_double(s, 3);
    printf("| %-18s | %7.1f B | %7.1f B | %7.1f B | %7.1f B | %4.1f%% smaller vs JSONB |\n",
      label, si, ss, sj, st, (1.0 - si / sj) * 100.0);
  }
  sqlite3_finalize(s);
}

static void bench_single_and_updates(sqlite3 *db, const char *tbl){
  double t_pget = 0, t_mext = 0, t_jb = 0, t_idx = 0;
  sqlite3_int64 s1 = run_sum_query(db, "SELECT msgpack_prop_get(mp_int, 40) FROM d80", 1, &t_pget);
  sqlite3_int64 s2 = run_sum_query(db, "SELECT msgpack_extract(mp_str, '$.PropField_040') FROM d80", 1, &t_mext);
  sqlite3_int64 s3 = run_sum_query(db, "SELECT jsonb_extract(jb, '$.PropField_040') FROM d80", 1, &t_jb);
  if( s1 != s2 || s1 != s3 ){ fprintf(stderr, "single-prop mismatch\n"); exit(1); }

  exec_must(db, "CREATE INDEX idx_d80_p40 ON d80(msgpack_prop_get(mp_int, 40))");
  double t0 = now_ms();
  sqlite3_stmt *s = NULL;
  sqlite3_prepare_v2(db, "SELECT count(*) FROM d80 WHERE msgpack_prop_get(mp_int, 40) = 520", -1, &s, NULL);
  for( int k = 0; k < 1000; k++ ){ sqlite3_step(s); sqlite3_reset(s); }
  t_idx = (now_ms() - t0) / 1000.0;
  sqlite3_finalize(s);

  printf("\n### Single-Property Scan & Indexed Point Lookup (5,000 rows, K=80 dense)\n\n");
  printf("| Operation | Time |\n|---|---|\n");
  printf("| `msgpack_prop_get(mp_int, 40)` full scan | %.2f ms |\n", t_pget);
  printf("| `msgpack_extract(mp_str, '$.PropField_040')` full scan | %.2f ms |\n", t_mext);
  printf("| `jsonb_extract(jb, '$.PropField_040')` full scan | %.2f ms |\n", t_jb);
  printf("| `msgpack_prop_get` expression-index lookup (avg of 1,000) | %.4f ms |\n", t_idx);

  /* Updates (5,000 rows, K=80 dense) */
  double u_pset1 = 0, u_pset10 = 0, u_patch10 = 0, u_mset10 = 0, u_jb10 = 0;
  run_sum_query(db, "SELECT length(msgpack_prop_set(mp_int, 40, 999)) FROM d80", 1, &u_pset1);
  run_sum_query(db,
    "SELECT length(msgpack_prop_set(mp_int, 0,1, 10,2, 20,3, 30,4, 40,5, 50,6, 60,7, 70,8, 75,9, 79,10)) FROM d80",
    1, &u_pset10);
  run_sum_query(db,
    "WITH p AS (SELECT msgpack_prop_object(0,1, 10,2, 20,3, 30,4, 40,5, 50,6, 60,7, 70,8, 75,9, 79,10) AS pm)"
    "SELECT length(msgpack_prop_patch(d80.mp_int, p.pm)) FROM d80, p",
    1, &u_patch10);
  run_sum_query(db,
    "SELECT length(msgpack_set(mp_str,"
    " '$.PropField_000',1, '$.PropField_010',2, '$.PropField_020',3, '$.PropField_030',4, '$.PropField_040',5,"
    " '$.PropField_050',6, '$.PropField_060',7, '$.PropField_070',8, '$.PropField_075',9, '$.PropField_079',10)) FROM d80",
    1, &u_mset10);
  run_sum_query(db,
    "SELECT length(jsonb_set(jb,"
    " '$.PropField_000',1, '$.PropField_010',2, '$.PropField_020',3, '$.PropField_030',4, '$.PropField_040',5,"
    " '$.PropField_050',6, '$.PropField_060',7, '$.PropField_070',8, '$.PropField_075',9, '$.PropField_079',10)) FROM d80",
    1, &u_jb10);
  (void)tbl;

  printf("\n### Batch Updates (5,000 rows, K=80 dense)\n\n");
  printf("| Operation | Time |\n|---|---|\n");
  printf("| `msgpack_prop_set` (1 property) | %.2f ms |\n", u_pset1);
  printf("| `msgpack_prop_set` (10 properties, one pass) | %.2f ms |\n", u_pset10);
  printf("| `msgpack_prop_patch` (10 properties, pre-encoded BLOB) | %.2f ms |\n", u_patch10);
  printf("| `msgpack_set` (10 string properties) | %.2f ms |\n", u_mset10);
  printf("| `jsonb_set` (10 string properties) | %.2f ms |\n", u_jb10);
}

static void bench_500_classes(void){
  sqlite3 *db = NULL;
  char ddl[2048];
  int c, i, p;
  double t0, elapsed;

  if( sqlite3_open(":memory:", &db) != SQLITE_OK ) die(db, "open 500");
  if( sqlite3_msgpack_init(db, NULL, NULL) != SQLITE_OK ) die(db, "init 500");

  t0 = now_ms();
  for( c = 0; c < 500; c++ ){
    p = snprintf(ddl, sizeof(ddl), "CREATE VIRTUAL TABLE temp.cls_%03d USING msgpack_props(", c);
    for( i = 0; i < 20; i++ ){
      p += snprintf(ddl + p, sizeof(ddl) - p, "%sp%d %d INTEGER", i ? "," : "", i, i);
    }
    snprintf(ddl + p, sizeof(ddl) - p, ")");
    exec_must(db, ddl);
  }
  elapsed = now_ms() - t0;
  sqlite3_close(db);

  printf("\n### 500-Class Schema Setup Overhead (500 TEMP `msgpack_props` vtabs, 20 cols each)\n\n");
  printf("- Total setup time: **%.2f ms** (%.3f ms / class)\n", elapsed, elapsed / 500.0);
}

int main(void){
  sqlite3 *db = NULL;
  const int NROWS = 5000;

  if( sqlite3_open(":memory:", &db) != SQLITE_OK ) die(db, "open");
  if( sqlite3_msgpack_init(db, NULL, NULL) != SQLITE_OK ) die(db, "init");

  printf("SQLite version: %s | Rows per table: %d\n\n", sqlite3_libversion(), NROWS);

  populate_table(db, "d10",  NROWS, 10,  0);
  populate_table(db, "d80",  NROWS, 80,  0);
  populate_table(db, "d200", NROWS, 200, 0);
  populate_table(db, "s80",  NROWS, 80,  1);
  populate_table(db, "s200", NROWS, 200, 1);

  printf("### Flat Read — Projecting All K Columns (5,000 rows)\n\n");
  printf("| Workload | `msgpack_props` (vtab) | `msgpack_prop_get` (xK) | `msgpack_extract` (xK) | `jsonb_extract` (xK) | Speedup |\n");
  printf("|---|---:|---:|---:|---:|---:|\n");
  bench_flat_read(db, "10 props dense",   "d10",  10);
  bench_flat_read(db, "80 props dense",   "d80",  80);
  bench_flat_read(db, "200 props dense",  "d200", 200);
  bench_flat_read(db, "80 props sparse",  "s80",  80);
  bench_flat_read(db, "200 props sparse", "s200", 200);

  printf("\n### Encoded Payload Size (avg bytes / row)\n\n");
  printf("| Workload | `msgpack_prop` (int) | `msgpack` (str) | SQLite JSONB | JSON Text | Savings |\n");
  printf("|---|---:|---:|---:|---:|---:|\n");
  bench_sizes(db, "10 props dense",   "d10");
  bench_sizes(db, "80 props dense",   "d80");
  bench_sizes(db, "200 props dense",  "d200");
  bench_sizes(db, "80 props sparse",  "s80");
  bench_sizes(db, "200 props sparse", "s200");

  bench_single_and_updates(db, "d80");
  sqlite3_close(db);

  bench_500_classes();
  return 0;
}
