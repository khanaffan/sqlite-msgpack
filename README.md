<img src="docs/repo.png" width="100%" alt="sqlite-msgpack — MessagePack extension for SQLite">

# sqlite-msgpack

[![CI](https://github.com/khanaffan/sqlite-msgpack/actions/workflows/ci.yml/badge.svg)](https://github.com/khanaffan/sqlite-msgpack/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-website-0b6bcb.svg)](https://khanaffan.github.io/sqlite-msgpack/)

📖 **[Read the documentation site →](https://khanaffan.github.io/sqlite-msgpack/)**

**sqlite-msgpack** is a SQLite extension that adds functions for creating, querying, and
mutating [MessagePack](https://msgpack.org/) BLOBs directly inside SQL queries. The API is
modeled after SQLite's built-in
[JSON1 extension](https://www.sqlite.org/json1.html) so it is immediately familiar to anyone
who has used `json_extract`, `json_set`, or `json_each`.

MessagePack values are stored as ordinary SQLite `BLOB` columns. All functions are
deterministic and side-effect free (copy-on-write mutation).

A standalone **[C++ Blob API](cpp/README.md)** is also provided for use outside
SQLite — it supports all msgpack primitive types (including fixed-width integers,
float32/64, ext, timestamp, and binary) and produces byte-identical blobs.  It
lives in its own [`cpp/`](cpp/) package alongside the other language ports.  Full
[interop tests](tests/test_interop.cpp) verify round-trip compatibility between
the SQL and C++ APIs, and a [fuzz harness](cpp/tests/fuzz_msgpack_blob.cpp) exercises
every public entry point with arbitrary byte sequences.

Native re-implementations of the Blob API are also available for
**[Python](python/)**, **[TypeScript / JavaScript](js/)**, **[Rust](rust/)** and
**[Go](go/)**.  They expose the same `Blob` / `Builder` / `Value` / `Iterator`
API and produce byte-identical output, so blobs are fully interchangeable
between SQL, C++, Python, JS, Rust and Go.  All ports are validated against a
[shared set of test vectors](tests/vectors/blob_vectors.json) generated from the
C++ reference implementation.

---

## Table of contents

1. [Loading the extension](#loading-the-extension)
2. [Building from source](#building-from-source)
3. [Quick start](#quick-start)
4. [Path syntax](#path-syntax)
5. [Type system](#type-system)
6. [Function reference](#function-reference)
   - [Encoding & validation](#encoding--validation)
   - [Construction](#construction)
   - [Extraction](#extraction)
   - [Mutation](#mutation)
   - [JSON conversion](#json-conversion)
   - [Aggregates](#aggregates)
   - [Table-valued functions](#table-valued-functions)
   - [Typed constructors](#typed-constructors)
   - [Timestamp](#timestamp)
   - [Schema validation](#schema-validation)
   - [Integer-keyed property bags](#integer-keyed-property-bags)
7. [BLOB auto-embedding](#blob-auto-embedding)
8. [MessagePack spec compliance](#messagepack-spec-compliance)
9. [Performance benchmarks](#performance-benchmarks)
10. [Serialised-size comparison](#serialised-size-comparison)
11. [Property-bag benchmarks](#property-bag-benchmarks)
12. [C++ Blob API](cpp/README.md)
13. [Python & JS/TS libraries](#language-libraries)
14. [Testing](#testing)

---

## Loading the extension

```sql
-- SQLite shell
.load ./msgpack

-- Application code (C)
sqlite3_load_extension(db, "./msgpack", NULL, &zErr);
```

Once loaded, all `msgpack_*` functions (including typed constructors, timestamp
helpers, and schema validation) and the two table-valued functions
(`msgpack_each`, `msgpack_tree`) are available in every database connection.

---

## Building from source

Requires **CMake ≥ 3.16** and a **C11** and **C++17** compiler (GCC, Clang, or MSVC).
The SQLite extension itself compiles with C99; C++17 is required for the
standalone C++ Blob library and its tests.

```bash
cmake -B build
cmake --build build
ctest --test-dir build
```

The default build produces:

| Artifact | Description |
|----------|-------------|
| `msgpack.so` / `msgpack.dll` / `msgpack.dylib` | Loadable extension |
| `sqlite3_cli` | SQLite shell with extension-loading enabled |

### Build options

| CMake option | Default | Effect |
|---|---|---|
| `BUILD_SHARED_LIBS` | `ON` | Build the loadable extension |
| `MSGPACK_BUILD_TESTS` | `ON` | Build and register CTest test targets |
| `MSGPACK_BUILD_BENCH` | `OFF` | Build benchmark binaries and graph-generation targets |
| `MSGPACK_BUILD_FUZZ` | `OFF` | Build fuzz-testing targets |

---

## Quick start

```sql
-- Encode a scalar value
SELECT hex(msgpack_quote(42));         -- 2A
SELECT hex(msgpack_quote('hello'));    -- A568656C6C6F
SELECT hex(msgpack_quote(NULL));       -- C0  (nil)

-- Build a map and extract from it
SELECT msgpack_extract(
  msgpack_object('name', 'Alice', 'age', 30),
  '$.name'
);  -- Alice

-- Build an array and query its length
SELECT msgpack_array_length(msgpack_array(10, 20, 30));  -- 3

-- Update a value (returns a new BLOB, original is unchanged)
SELECT msgpack_to_json(
  msgpack_set(msgpack_object('a', 1), '$.b', 2)
);  -- {"a":1,"b":2}

-- Convert to/from JSON
SELECT msgpack_to_json(msgpack_from_json('[1,true,"hi"]'));  -- [1,true,"hi"]

-- Aggregate rows into a msgpack array
CREATE TABLE t(v INTEGER);
INSERT INTO t VALUES (1),(2),(3);
SELECT msgpack_to_json(msgpack_group_array(v)) FROM t;  -- [1,2,3]
```

---

## Path syntax

Path expressions follow the same conventions as SQLite's JSON1:

| Expression | Meaning |
|------------|---------|
| `$` | The root element |
| `$.key` | Value stored under `key` in a map |
| `$[N]` | Element at zero-based index `N` in an array |
| `$.a.b[2].c` | Chained navigation |

A path that does not exist returns `NULL` from scalar functions and is
treated as a missing element in multi-path and mutation operations.

---

## Type system

Each MessagePack element has a type string returned by `msgpack_type()`:

| Type string | MessagePack formats | SQL affinity |
|-------------|---------------------|--------------|
| `null`      | nil (`0xc0`) | NULL |
| `bool`      | false (`0xc2`), true (`0xc3`) | INTEGER (0 or 1) when extracted |
| `integer`   | positive fixint, negative fixint, uint8–uint64, int8–int64 | INTEGER |
| `real`      | float32, float64 | REAL |
| `text`      | fixstr, str8, str16, str32 | TEXT |
| `blob`      | bin8, bin16, bin32 | BLOB |
| `array`     | fixarray, array16, array32 | BLOB |
| `map`       | fixmap, map16, map32 | BLOB |
| `ext`       | fixext1/2/4/8/16, ext8, ext16, ext32 | BLOB |
| `timestamp` | ext type −1 (ts32, ts64, ts96) | BLOB (use `msgpack_timestamp_s/ns` to decode) |

> **Note on SQL booleans.** SQLite has no boolean type; `1=1` evaluates to
> integer `1`. The `bool` type is only produced by `msgpack_from_json` when it
> parses JSON `true` or `false` literals, or by passing a manually crafted
> BLOB containing `0xc2`/`0xc3`. When a bool element is *extracted* with
> `msgpack_extract` it becomes SQL integer `0` or `1`.

---

## Function reference

### Encoding & validation

#### `msgpack_version()`

Returns the extension version string.

```sql
SELECT msgpack_version();  -- '1.2.0'
```

#### `msgpack_quote(value)`

Encodes a single SQL value as a msgpack BLOB using the smallest valid format:

```sql
SELECT hex(msgpack_quote(NULL));   -- C0
SELECT hex(msgpack_quote(0));      -- 00
SELECT hex(msgpack_quote(127));    -- 7F  (positive fixint)
SELECT hex(msgpack_quote(128));    -- CC80  (uint8)
SELECT hex(msgpack_quote(-32));    -- E0  (negative fixint)
SELECT hex(msgpack_quote(-33));    -- D0DF  (int8)
SELECT hex(msgpack_quote(3.14));   -- CB400...  (float64)
SELECT hex(msgpack_quote('hi'));   -- A268 69  (fixstr)
SELECT hex(msgpack_quote(x'DEAD'));-- C402DEAD  (bin8)
```

#### `msgpack_valid(mp)`  
#### `msgpack_valid(mp, path)`

Returns `1` if `mp` is a well-formed msgpack BLOB, `0` otherwise. With a
`path` argument, returns `1` if the element at that path is well-formed.

```sql
SELECT msgpack_valid(msgpack_quote(42));          -- 1
SELECT msgpack_valid(x'FF');                      -- 0  (0xFF is reserved)
SELECT msgpack_valid(msgpack_array(1,2,3), '$[1]'); -- 1
```

#### `msgpack_error_position(mp)`

Returns the byte offset (1-based) of the first encoding error in `mp`, or
`0` if the BLOB is valid. Useful for diagnosing corrupt data.

```sql
SELECT msgpack_error_position(msgpack_quote(42));  -- 0  (valid)
SELECT msgpack_error_position(x'C1');              -- 1  (0xC1 is never-used byte)
```

---

### Construction

#### `msgpack(mp)`

Validates `mp` and returns it unchanged. Raises an error if `mp` is not a
well-formed msgpack BLOB. Passing `NULL` returns `NULL`.

```sql
SELECT hex(msgpack(msgpack_array(1,2)));  -- same bytes
SELECT msgpack('not a blob');             -- error
```

#### `msgpack_array(v1, v2, ...)`

Returns a msgpack array containing the encoded values. Any number of
arguments is accepted (including zero for an empty array). BLOB arguments
that are themselves valid msgpack are embedded directly as nested elements;
raw BLOBs are stored as `bin` type.

```sql
SELECT msgpack_to_json(msgpack_array(1, 'hello', NULL, 3.14));
-- [1,"hello",null,3.14]

SELECT msgpack_to_json(msgpack_array());
-- []

-- Nested array
SELECT msgpack_to_json(
  msgpack_array(msgpack_array(1,2), msgpack_array(3,4))
);
-- [[1,2],[3,4]]
```

#### `msgpack_object(key1, val1, key2, val2, ...)`

Returns a msgpack map. Arguments must appear in key/value pairs; keys must
be TEXT. Duplicate keys are allowed (last writer wins on extraction, matching
JSON1 behaviour). Raises an error if an odd number of arguments is given.

```sql
SELECT msgpack_to_json(msgpack_object('x', 1, 'y', 2));
-- {"x":1,"y":2}

-- Nested map
SELECT msgpack_to_json(
  msgpack_object('user', msgpack_object('name', 'Bob', 'age', 25))
);
-- {"user":{"name":"Bob","age":25}}
```

---

### Extraction

#### `msgpack_extract(mp, path)`  
#### `msgpack_extract(mp, path1, path2, ...)`

Returns the element at `path` as a SQL value. Arrays and maps are returned
as BLOBs. A missing path returns `NULL`.

With two or more path arguments, returns a new msgpack array whose elements
correspond to each path in order. Missing paths produce `nil` elements in
the result array.

```sql
SELECT msgpack_extract(msgpack_object('a',1,'b',2), '$.a');  -- 1
SELECT msgpack_extract(msgpack_array(10,20,30), '$[2]');     -- 30

-- Multi-path → array
SELECT msgpack_to_json(
  msgpack_extract(msgpack_object('a',1,'b',2,'c',3), '$.a','$.c')
);
-- [1,3]
```

#### `msgpack_type(mp)`  
#### `msgpack_type(mp, path)`

Returns the type string of the root element or the element at `path`. See
[Type system](#type-system) for the full list. Returns `NULL` if the path
does not exist.

```sql
SELECT msgpack_type(msgpack_quote(42));                       -- integer
SELECT msgpack_type(msgpack_quote('hi'));                     -- text
SELECT msgpack_type(msgpack_array(1,2), '$[0]');              -- integer
SELECT msgpack_type(msgpack_object('a', msgpack_array(1)));   -- map
```

#### `msgpack_array_length(mp)`  
#### `msgpack_array_length(mp, path)`

Returns the number of elements in the array or map at `mp` (or at `path`
inside `mp`). Returns `NULL` for scalar values.

```sql
SELECT msgpack_array_length(msgpack_array(1,2,3));    -- 3
SELECT msgpack_array_length(msgpack_object('a',1));   -- 1
SELECT msgpack_array_length(msgpack_quote(99));        -- NULL
SELECT msgpack_array_length(
  msgpack_object('arr', msgpack_array(10,20,30)), '$.arr'
);                                                    -- 3
```

---

### Mutation

All mutation functions are **copy-on-write**: they return a new msgpack BLOB
and leave the original unchanged.

Each function accepts multiple `path, value` pairs in a single call,
applied left to right.

#### `msgpack_set(mp, path, val, ...)`

Inserts or replaces the element at each `path`. If the path does not exist,
it is created (if the parent exists). Equivalent to JSON1's `json_set`.

```sql
SELECT msgpack_to_json(msgpack_set(msgpack_object('a',1), '$.b', 2));
-- {"a":1,"b":2}

SELECT msgpack_to_json(msgpack_set(msgpack_object('a',1), '$.a', 99));
-- {"a":99}
```

#### `msgpack_insert(mp, path, val, ...)`

Inserts only — no-op when the path already exists.

```sql
SELECT msgpack_to_json(msgpack_insert(msgpack_object('a',1), '$.a', 99));
-- {"a":1}  (unchanged — 'a' exists)

SELECT msgpack_to_json(msgpack_insert(msgpack_object('a',1), '$.b', 2));
-- {"a":1,"b":2}
```

#### `msgpack_replace(mp, path, val, ...)`

Replaces only — no-op when the path does not exist.

```sql
SELECT msgpack_to_json(msgpack_replace(msgpack_object('a',1), '$.b', 2));
-- {"a":1}  (unchanged — 'b' missing)

SELECT msgpack_to_json(msgpack_replace(msgpack_object('a',1), '$.a', 99));
-- {"a":99}
```

#### `msgpack_remove(mp, path, ...)`

Removes each element at `path`. Missing paths are silently ignored.

```sql
SELECT msgpack_to_json(msgpack_remove(msgpack_object('a',1,'b',2), '$.a'));
-- {"b":2}

SELECT msgpack_to_json(msgpack_remove(msgpack_array(10,20,30), '$[1]'));
-- [10,30]
```

#### `msgpack_array_insert(mp, path, val, ...)`

Inserts `val` *before* the element at the array index specified in `path`.
Use `$[#]` to append to the end of the array.

```sql
SELECT msgpack_to_json(msgpack_array_insert(msgpack_array(1,3), '$[1]', 2));
-- [1,2,3]

SELECT msgpack_to_json(msgpack_array_insert(msgpack_array(1,2), '$[#]', 3));
-- [1,2,3]
```

#### `msgpack_patch(mp, patch)`

Applies an [RFC 7386 merge-patch](https://www.rfc-editor.org/rfc/rfc7386)
to `mp`. `patch` must be a msgpack map. Keys in `patch` whose values are
`nil` remove the corresponding key from `mp`; all other keys are set.

```sql
SELECT msgpack_to_json(
  msgpack_patch(
    msgpack_from_json('{"a":1,"b":2}'),
    msgpack_from_json('{"b":null,"c":3}')
  )
);
-- {"a":1,"c":3}
```

#### `msgpack_strip_nulls(mp)`

Recursively removes every map key whose value is `nil`, shrinking the
encoded size. Recurses into nested maps, including maps nested inside
arrays. Array **elements** are always preserved (a literal `null` inside
an array stays), so array length/order never changes — only map keys are
dropped.

```sql
SELECT msgpack_to_json(
  msgpack_strip_nulls(msgpack_from_json('{"a":1,"b":null,"c":{"x":null,"y":2}}'))
);
-- {"a":1,"c":{"y":2}}

SELECT msgpack_to_json(msgpack_strip_nulls(msgpack_array(1, null, 3)));
-- [1,null,3]   (array elements untouched)

-- Shrinks storage for sparse wide records:
SELECT length(mp), length(msgpack_strip_nulls(mp))
FROM (SELECT msgpack_object('a',1,'b',NULL,'c',NULL,'d',NULL) AS mp);
```

---

### JSON conversion

#### `msgpack_from_json(json_text)`

Parses a JSON text string and returns the equivalent msgpack BLOB.
Supports all JSON value types: `null`, `true`, `false`, numbers, strings,
arrays, and objects.

```sql
SELECT hex(msgpack_from_json('null'));        -- C0
SELECT hex(msgpack_from_json('true'));        -- C3
SELECT hex(msgpack_from_json('false'));       -- C2
SELECT hex(msgpack_from_json('42'));          -- 2A
SELECT hex(msgpack_from_json('"hello"'));     -- A568656C6C6F
SELECT msgpack_to_json(msgpack_from_json('[1,2,3]'));       -- [1,2,3]
SELECT msgpack_to_json(msgpack_from_json('{"a":1}'));       -- {"a":1}
```

#### `msgpack_to_json(mp)`  
#### `msgpack_to_jsonb(mp)` *(alias)*

Serializes a msgpack BLOB to a JSON text string. Type mapping:

| msgpack type | JSON output |
|---|---|
| nil | `null` |
| false | `false` |
| true | `true` |
| integer | number |
| float32 / float64 | number (`null` for NaN/Infinity) |
| text (UTF-8) | `"string"` with JSON escaping |
| bin | lowercase hex string (e.g. `"deadbeef"`) |
| array | `[...]` |
| map | `{...}` |
| ext | `null` |
| timestamp (ext −1) | `null` (use `msgpack_timestamp_s/ns` for numeric access) |

```sql
SELECT msgpack_to_json(msgpack_array(1, 'hi', NULL, true));
-- [1,"hi",null,true]   -- note: SQL TRUE is integer 1, not msgpack true
```

#### `msgpack_pretty(mp)`  
#### `msgpack_pretty(mp, indent)`

Returns a multi-line, indented JSON string. `indent` controls the number of
spaces per level (default `2`). Useful for debugging stored BLOBs.

```sql
SELECT msgpack_pretty(msgpack_from_json('{"a":1,"b":[2,3]}'));
-- {
--   "a": 1,
--   "b": [
--     2,
--     3
--   ]
-- }
```

---

### Aggregates

Both aggregate functions also work as **window functions** with an `OVER`
clause.

#### `msgpack_group_array(value)`

Accumulates values from every row in the group into a single msgpack array.

```sql
CREATE TABLE scores(player TEXT, score INTEGER);
INSERT INTO scores VALUES ('Alice',10),('Bob',20),('Carol',30);

SELECT msgpack_to_json(msgpack_group_array(score)) FROM scores;
-- [10,20,30]

-- As a window function
SELECT player,
       msgpack_to_json(msgpack_group_array(score) OVER ()) AS all_scores
FROM scores;
```

#### `msgpack_group_object(key, value)`

Accumulates key/value pairs into a single msgpack map. Later rows with a
duplicate key overwrite earlier ones.

```sql
SELECT msgpack_to_json(msgpack_group_object(player, score)) FROM scores;
-- {"Alice":10,"Bob":20,"Carol":30}
```

---

### Table-valued functions

Table-valued functions expand a msgpack BLOB into a result set. Both
functions emit **one row per element** and share the same column schema:

| Column | Type | Description |
|--------|------|-------------|
| `key` | TEXT or INTEGER | Map key (text) or array index (integer) |
| `value` | any | The element value as a SQL scalar; arrays/maps as BLOBs |
| `type` | TEXT | Type string (see [Type system](#type-system)) |
| `atom` | any | Scalar value; `NULL` for arrays and maps |
| `id` | INTEGER | Unique node identifier within this traversal |
| `parent` | INTEGER | `id` of the parent node; `NULL` for the root |
| `fullkey` | TEXT | Full path expression to this element (e.g. `$.a[2]`) |
| `path` | TEXT | Path to the *parent* container |

#### `msgpack_each(mp)`  
#### `msgpack_each(mp, path)`

Iterates the **direct children** of the root element (or of the element at
`path`). Does not recurse into nested arrays or maps.

```sql
SELECT key, value, type
FROM msgpack_each(msgpack_object('a', 1, 'b', 'hello', 'c', NULL));
```

| key | value | type |
|-----|-------|------|
| a | 1 | integer |
| b | hello | text |
| c | NULL | null |

```sql
-- Iterate an array
SELECT key, value FROM msgpack_each(msgpack_array(10, 20, 30));
-- 0 | 10
-- 1 | 20
-- 2 | 30

-- Start at a nested path
SELECT key, value
FROM msgpack_each(msgpack_object('arr', msgpack_array(1,2,3)), '$.arr');
-- 0 | 1
-- 1 | 2
-- 2 | 3
```

#### `msgpack_tree(mp)`  
#### `msgpack_tree(mp, path)`

Recursively traverses **all nodes** in the subtree rooted at `mp` (or at
`path`), in depth-first pre-order. Unlike `msgpack_each`, it descends into
nested containers.

```sql
SELECT fullkey, type, atom
FROM msgpack_tree(msgpack_from_json('{"x":[1,2],"y":3}'));
```

| fullkey | type | atom |
|---------|------|------|
| `$` | map | NULL |
| `$.x` | array | NULL |
| `$.x[0]` | integer | 1 |
| `$.x[1]` | integer | 2 |
| `$.y` | integer | 3 |

```sql
-- Count all leaf nodes (non-containers) in a nested structure
SELECT count(*)
FROM msgpack_tree(msgpack_from_json('{"a":{"b":[1,2,3]}}'))
WHERE type NOT IN ('array','map');
-- 3
```

---

### Typed constructors

These functions create msgpack BLOBs with explicit control over the encoded
type and width, bypassing the automatic "smallest encoding" and auto-embed
rules used by `msgpack_quote`.

#### `msgpack_nil()` / `msgpack_true()` / `msgpack_false()`

Return single-byte msgpack BLOBs for the `nil`, `true`, and `false` constants.
Unlike `msgpack_quote(NULL)`, these are explicit MessagePack types.

```sql
SELECT hex(msgpack_nil());    -- C0
SELECT hex(msgpack_true());   -- C3
SELECT hex(msgpack_false());  -- C2
```

#### `msgpack_bool(value)`

Converts an integer to a msgpack boolean: `0` → `false` (`0xC2`),
non-zero → `true` (`0xC3`).

```sql
SELECT hex(msgpack_bool(1));   -- C3  (true)
SELECT hex(msgpack_bool(0));   -- C2  (false)
```

#### `msgpack_float32(value)`

Encodes a number as a 32-bit IEEE 754 float (5 bytes), regardless of whether
a more compact encoding exists.

```sql
SELECT hex(msgpack_float32(3.14));  -- CA4048F5C3
SELECT hex(msgpack_float32(0));     -- CA00000000
```

#### `msgpack_int8(value)` / `msgpack_int16(value)` / `msgpack_int32(value)`

Encode a signed integer in the specified fixed width. Raises an error if the
value is out of range for the requested type.

| Function | Range | msgpack bytes |
|----------|-------|---------------|
| `msgpack_int8` | −128 to 127 | 2 |
| `msgpack_int16` | −32 768 to 32 767 | 3 |
| `msgpack_int32` | −2 147 483 648 to 2 147 483 647 | 5 |

```sql
SELECT hex(msgpack_int8(-1));     -- D0FF
SELECT hex(msgpack_int16(1000));  -- D103E8
SELECT hex(msgpack_int32(100000));-- D2000186A0
```

#### `msgpack_uint8(value)` / `msgpack_uint16(value)` / `msgpack_uint32(value)` / `msgpack_uint64(value)`

Encode an unsigned integer in the specified fixed width. Raises an error if
the value is out of range.

| Function | Range | msgpack bytes |
|----------|-------|---------------|
| `msgpack_uint8` | 0–255 | 2 |
| `msgpack_uint16` | 0–65 535 | 3 |
| `msgpack_uint32` | 0–4 294 967 295 | 5 |
| `msgpack_uint64` | 0–2⁶⁴−1 | 9 |

```sql
SELECT hex(msgpack_uint8(200));    -- CC C8
SELECT hex(msgpack_uint16(1000));  -- CD03E8
SELECT hex(msgpack_uint64(42));    -- CF000000000000002A
```

#### `msgpack_bin(blob)`

Encodes a BLOB as msgpack `bin` type, **bypassing** the auto-embed logic.
Use this when you want to store raw bytes that happen to be valid msgpack
without having them interpreted as a nested element.

```sql
-- msgpack_quote auto-embeds valid msgpack; msgpack_bin does not
SELECT hex(msgpack_bin(x'2A'));         -- C4012A  (bin8, 1 byte)
SELECT hex(msgpack_bin(x'DEADBEEF'));   -- C404DEADBEEF
```

#### `msgpack_ext(type_code, data)`

Creates a msgpack extension type. `type_code` is a signed integer in
\[−128, 127\]. Uses fixext formats when the data length is 1, 2, 4, 8, or 16
bytes.

```sql
SELECT hex(msgpack_ext(1, x'AABB'));    -- D501AABB  (fixext2, type=1)
SELECT hex(msgpack_ext(42, x'0102'));   -- D52A0102
```

---

### Timestamp

MessagePack defines an extension type (type code `−1`) for timestamps.
These functions create and decode timestamp values.

#### `msgpack_timestamp(seconds)`

Creates a timestamp ext from a numeric value. Integer input is treated as
whole seconds; real (float) input splits into seconds and nanoseconds.
Automatically uses the most compact encoding (ts32, ts64, or ts96).

```sql
-- Integer seconds → ts32 (fixext4, 6 bytes)
SELECT hex(msgpack_timestamp(1712345678));  -- D7FF660EA...

-- Real seconds with fractional nanoseconds → ts64 (fixext8, 10 bytes)
SELECT hex(msgpack_timestamp(1712345678.5));
```

#### `msgpack_timestamp_s(mp)`

Extracts the whole-seconds component from a msgpack timestamp BLOB.

```sql
SELECT msgpack_timestamp_s(msgpack_timestamp(1712345678));     -- 1712345678
SELECT msgpack_timestamp_s(msgpack_timestamp(1712345678.5));   -- 1712345678
```

#### `msgpack_timestamp_ns(mp)`

Extracts the nanoseconds component (0–999 999 999) from a msgpack timestamp.

```sql
SELECT msgpack_timestamp_ns(msgpack_timestamp(1712345678));    -- 0
SELECT msgpack_timestamp_ns(msgpack_timestamp(1712345678.5));  -- 500000000
```

---

### Schema validation

#### `msgpack_schema_validate(mp, schema)`

Validates a MessagePack BLOB against a schema definition. Returns `1` if the
data conforms to the schema, `0` otherwise. This function enables data-contract
enforcement directly in SQL — via `CHECK` constraints, triggers, or ad-hoc
queries.

| Parameter | Type | Description |
|-----------|------|-------------|
| `mp` | BLOB | MessagePack value to validate |
| `schema` | TEXT or BLOB | Schema — either a JSON text string or a pre-compiled msgpack BLOB |

**Schema caching.** When `schema` is a constant expression (the common case in
`CHECK` constraints and triggers), the parsed schema is cached automatically via
SQLite's auxiliary data API. Subsequent rows reuse the cached schema, so there
is no per-row JSON parsing overhead.

##### Boolean schemas

The simplest schemas are literal booleans:

```sql
-- true: accept anything
SELECT msgpack_schema_validate(msgpack_quote(42), 'true');   -- 1

-- false: reject everything
SELECT msgpack_schema_validate(msgpack_quote(42), 'false');  -- 0

-- empty object: accept anything (same as true)
SELECT msgpack_schema_validate(msgpack_quote(42), '{}');     -- 1
```

##### Type validation — `type`

The `type` keyword restricts the allowed MessagePack type. Valid type names:

| Type name | Matches |
|-----------|---------|
| `"null"` | nil (`0xc0`) |
| `"bool"` | true (`0xc3`) and false (`0xc2`) |
| `"integer"` | all integer formats (fixint, uint8–64, int8–64) |
| `"real"` | float32 and float64 |
| `"text"` | all string formats (fixstr, str8/16/32) |
| `"blob"` | all binary formats (bin8/16/32) |
| `"array"` | all array formats (fixarray, array16/32) |
| `"map"` | all map formats (fixmap, map16/32) |
| `"any"` | any type (no restriction) |

```sql
-- Single type
SELECT msgpack_schema_validate(msgpack_quote(42), '{"type":"integer"}');    -- 1
SELECT msgpack_schema_validate(msgpack_quote('hi'), '{"type":"integer"}');  -- 0

-- Union type (array of types)
SELECT msgpack_schema_validate(
  msgpack_quote(NULL),
  '{"type":["integer","null"]}'
);  -- 1

-- Boolean matching
SELECT msgpack_schema_validate(
  msgpack_from_json('true'),
  '{"type":"bool"}'
);  -- 1
```

> **Note:** `msgpack_type()` returns `"true"` or `"false"` for boolean values,
> not `"bool"`. The schema type `"bool"` is a convenience that matches both.
> The type `"any"` matches every value type.

##### Constant matching — `const`

The `const` keyword requires the value to be byte-identical to a specific
constant:

```sql
SELECT msgpack_schema_validate(
  msgpack_quote(42),
  '{"const":42}'
);  -- 1

SELECT msgpack_schema_validate(
  msgpack_quote(99),
  '{"const":42}'
);  -- 0
```

##### Enumeration — `enum`

The `enum` keyword lists the allowed values. The data must exactly match one of
them:

```sql
SELECT msgpack_schema_validate(
  msgpack_quote('active'),
  '{"enum":["active","inactive","pending"]}'
);  -- 1

-- Mixed types are allowed
SELECT msgpack_schema_validate(
  msgpack_quote(NULL),
  '{"enum":[1,2,3,"text",null,true,false]}'
);  -- 1
```

##### Numeric constraints — `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`

These keywords constrain integer and real values. All comparisons are performed
using double-precision floating-point arithmetic.

| Keyword | Meaning |
|---------|---------|
| `minimum` | value ≥ minimum |
| `maximum` | value ≤ maximum |
| `exclusiveMinimum` | value > exclusiveMinimum |
| `exclusiveMaximum` | value < exclusiveMaximum |

```sql
-- Age must be 0–150
SELECT msgpack_schema_validate(
  msgpack_quote(25),
  '{"type":"integer","minimum":0,"maximum":150}'
);  -- 1

-- Exclusive bounds
SELECT msgpack_schema_validate(
  msgpack_quote(0),
  '{"type":"integer","exclusiveMinimum":0}'
);  -- 0  (must be strictly > 0)

-- Works with real values too
SELECT msgpack_schema_validate(
  msgpack_quote(3.14),
  '{"type":"real","minimum":0.0,"maximum":10.0}'
);  -- 1
```

> Numeric constraints are only evaluated when the data type is `"integer"` or
> `"real"`. They are silently ignored for other types.

##### Text constraints — `minLength`, `maxLength`

These keywords constrain text (string) length measured in **UTF-8 codepoints**
(not bytes).

| Keyword | Meaning |
|---------|---------|
| `minLength` | codepoint count ≥ value |
| `maxLength` | codepoint count ≤ value |

```sql
SELECT msgpack_schema_validate(
  msgpack_quote('hello'),
  '{"type":"text","minLength":1,"maxLength":100}'
);  -- 1

-- Empty string fails minLength:1
SELECT msgpack_schema_validate(
  msgpack_quote(''),
  '{"type":"text","minLength":1}'
);  -- 0

-- Multi-byte UTF-8 characters count as single codepoints
SELECT msgpack_schema_validate(
  msgpack_quote('café'),
  '{"type":"text","maxLength":4}'
);  -- 1  (4 codepoints, not 5 bytes)
```

> Text constraints are only evaluated when the data type is `"text"`.

##### Array constraints — `items`, `minItems`, `maxItems`

| Keyword | Meaning |
|---------|---------|
| `items` | Schema that every element must satisfy, or `false` to disallow all elements |
| `minItems` | array length ≥ value |
| `maxItems` | array length ≤ value |

```sql
-- Array of integers, 1–10 elements
SELECT msgpack_schema_validate(
  msgpack_array(1, 2, 3),
  '{"type":"array","items":{"type":"integer"},"minItems":1,"maxItems":10}'
);  -- 1

-- Items validation catches bad elements
SELECT msgpack_schema_validate(
  msgpack_array(1, 'oops', 3),
  '{"type":"array","items":{"type":"integer"}}'
);  -- 0

-- items:false means the array must be empty
SELECT msgpack_schema_validate(
  msgpack_array(),
  '{"type":"array","items":false}'
);  -- 1

SELECT msgpack_schema_validate(
  msgpack_array(1),
  '{"type":"array","items":false}'
);  -- 0

-- items:true accepts any elements (same as omitting items)
SELECT msgpack_schema_validate(
  msgpack_array(1, 'mixed', NULL),
  '{"type":"array","items":true}'
);  -- 1
```

> Array constraints are only evaluated when the data type is `"array"`.

##### Map constraints — `properties`, `required`, `additionalProperties`

| Keyword | Meaning |
|---------|---------|
| `properties` | Map of `key name → schema` for known properties |
| `required` | Array of key names that must be present |
| `additionalProperties` | `true` (default), `false`, or a schema for unknown keys |

```sql
-- User object with required fields
SELECT msgpack_schema_validate(
  msgpack_object('name', 'Alice', 'age', 30),
  '{
    "type": "map",
    "required": ["name", "age"],
    "properties": {
      "name": {"type": "text", "minLength": 1},
      "age":  {"type": "integer", "minimum": 0}
    },
    "additionalProperties": false
  }'
);  -- 1

-- Missing required key
SELECT msgpack_schema_validate(
  msgpack_object('name', 'Alice'),
  '{"type":"map","required":["name","age"]}'
);  -- 0

-- Additional properties: false rejects unknown keys
SELECT msgpack_schema_validate(
  msgpack_object('name', 'Alice', 'extra', 1),
  '{
    "type": "map",
    "properties": {"name": {"type": "text"}},
    "additionalProperties": false
  }'
);  -- 0

-- Additional properties: schema validates unknown keys
SELECT msgpack_schema_validate(
  msgpack_object('name', 'Alice', 'tag', 'vip'),
  '{
    "type": "map",
    "properties": {"name": {"type": "text"}},
    "additionalProperties": {"type": "text"}
  }'
);  -- 1
```

> Map constraints are only evaluated when the data type is `"map"`.

##### Nested schemas

Schemas compose naturally. The `items` keyword for arrays and the `properties`
keyword for maps both accept full schemas, allowing arbitrarily deep validation:

```sql
-- Array of user objects
SELECT msgpack_schema_validate(
  msgpack_array(
    msgpack_object('name','Alice','age',30),
    msgpack_object('name','Bob','age',25)
  ),
  '{
    "type": "array",
    "items": {
      "type": "map",
      "required": ["name", "age"],
      "properties": {
        "name": {"type": "text"},
        "age":  {"type": "integer", "minimum": 0}
      }
    }
  }'
);  -- 1

-- Deeply nested: map → map → array → integer
SELECT msgpack_schema_validate(
  msgpack_object('outer',
    msgpack_object('inner',
      msgpack_array(1, 2, 3))),
  '{
    "type": "map",
    "properties": {
      "outer": {
        "type": "map",
        "properties": {
          "inner": {
            "type": "array",
            "items": {"type": "integer"}
          }
        }
      }
    }
  }'
);  -- 1
```

Recursion is limited to a depth of 200 levels to prevent stack overflow.

##### Usage patterns

**CHECK constraints on table columns:**

```sql
CREATE TABLE events (
  id    INTEGER PRIMARY KEY,
  data  BLOB NOT NULL
    CHECK (msgpack_schema_validate(data, '{
      "type": "map",
      "required": ["event", "ts"],
      "properties": {
        "event": {"type": "text"},
        "ts":    {"type": "integer", "minimum": 0},
        "meta":  {"type": "map"}
      }
    }'))
);

-- Succeeds
INSERT INTO events(data) VALUES (
  msgpack_object('event', 'click', 'ts', 1712345678)
);

-- Fails CHECK constraint — missing 'ts'
INSERT INTO events(data) VALUES (
  msgpack_object('event', 'click')
);
```

**Stored schemas in a lookup table:**

```sql
CREATE TABLE schemas (
  name   TEXT PRIMARY KEY,
  schema TEXT NOT NULL
);

INSERT INTO schemas VALUES ('user_v1', '{
  "type": "map",
  "required": ["name", "email"],
  "properties": {
    "name":  {"type": "text", "minLength": 1},
    "email": {"type": "text"},
    "age":   {"type": "integer", "minimum": 0, "maximum": 150}
  }
}');

-- Validate on insert via trigger
CREATE TRIGGER validate_users BEFORE INSERT ON users
BEGIN
  SELECT RAISE(ABORT, 'schema validation failed')
  WHERE NOT msgpack_schema_validate(
    NEW.profile,
    (SELECT schema FROM schemas WHERE name = 'user_v1')
  );
END;
```

**Finding invalid rows in existing data:**

```sql
SELECT rowid, msgpack_to_json(data)
FROM events
WHERE NOT msgpack_schema_validate(data, '{
  "type": "map",
  "required": ["event", "ts"]
}');
```

##### Schema keyword reference

| Category | Keyword | Value type | Description |
|----------|---------|------------|-------------|
| General | `type` | text or array | Required type name(s) |
| General | `const` | any | Exact value match |
| General | `enum` | array | List of allowed values |
| Numeric | `minimum` | number | value ≥ minimum |
| Numeric | `maximum` | number | value ≤ maximum |
| Numeric | `exclusiveMinimum` | number | value > exclusiveMinimum |
| Numeric | `exclusiveMaximum` | number | value < exclusiveMaximum |
| Text | `minLength` | integer | UTF-8 codepoint count ≥ value |
| Text | `maxLength` | integer | UTF-8 codepoint count ≤ value |
| Array | `items` | schema or bool | Schema for all elements, or `false` to require empty |
| Array | `minItems` | integer | array length ≥ value |
| Array | `maxItems` | integer | array length ≤ value |
| Map | `properties` | object | Map of key name → sub-schema |
| Map | `required` | array of text | Keys that must exist |
| Map | `additionalProperties` | bool or schema | Constraint for unlisted keys |

---

### Integer-keyed property bags

An opt-in API for wide, schema-driven business properties stored in a single
integer-keyed MessagePack map BLOB without growing physical SQLite table
columns. Existing string-keyed `msgpack_*` functions and wire format are
unchanged.

- **Keys:** nonnegative signed 64-bit integers (`0 .. 9223372036854775807`),
  matched numerically across valid MessagePack integer encodings (`posfixint`,
  `uint8/16/32/64`, nonnegative `int8/16/32/64`). Negative integers and
  `uint64 > INT64_MAX` are rejected. Duplicate integer keys are rejected on
  write and validation (`msgpack_prop_valid`, `msgpack_prop_object`,
  `msgpack_prop_set`, `msgpack_prop_remove`, `msgpack_prop_patch`); O(1)-memory
  reads (`msgpack_prop_get`, `msgpack_prop_has`, `msgpack_props`) reject
  duplicates of the requested/mapped property ID(s).
- **Values:** any SQLite scalar, `NULL` (encoded as MessagePack `nil`), or
  auto-embedded MessagePack BLOB (nested structs, primitive arrays, struct
  arrays, `msgpack_bin`, `msgpack_ext`, `msgpack_timestamp`).
- **Missing vs explicit `nil`:** value accessors return SQL `NULL` for both;
  use `msgpack_prop_has(mp, id)` or the virtual table's hidden `_present`
  bitset column to distinguish absent keys from explicit `nil`.
- **Mixed maps:** non-integer keys in a mixed map are ignored by integer-key
  reads and preserved verbatim by `msgpack_prop_set`, `msgpack_prop_remove`,
  and `msgpack_prop_patch`.

#### Scalar functions

| Function | Description |
|---|---|
| `msgpack_prop_object([id1, val1, ...])` | Build an integer-keyed MessagePack map. Rejects odd argument counts, non-integer/negative IDs, and duplicate IDs. |
| `msgpack_prop_valid(mp)` | Returns `1` if `mp` is a valid map with all integer keys in `[0, INT64_MAX]` and no duplicate integer keys; `0` otherwise; `NULL` on `NULL`. |
| `msgpack_prop_get(mp, id)` | Deterministic single-property lookup (usable in SQLite expression indexes). Returns SQL scalar, nested MessagePack BLOB, or `NULL` if missing/`nil`/`mp` is `NULL`. |
| `msgpack_prop_has(mp, id)` | Returns `1` if `id` is present (even if its value is `nil`), `0` if absent, `NULL` if `mp` is `NULL`. |
| `msgpack_prop_set(mp, id1, val1, ...)` | Single-pass batched top-level insert/replace. SQL `NULL` writes MessagePack `nil` (key stays present). Preserves untouched entries verbatim. |
| `msgpack_prop_remove(mp, id1, ...)` | Single-pass batched top-level key removal. Preserves untouched entries verbatim. |
| `msgpack_prop_patch(mp, patch_mp)` | Single-pass top-level RFC 7386 merge-patch from a second integer-keyed map BLOB: `nil` values in `patch_mp` delete keys, non-`nil` values insert/replace. A `NULL` `patch_mp` returns a validated copy of `mp`. Avoids `SQLITE_MAX_FUNCTION_ARG` limits on wide updates. |

#### Flat SQL reads: `msgpack_props` virtual table

`msgpack_props` is a schema-defined, `SQLITE_VTAB_INNOCUOUS` virtual table
that decodes a property-bag BLOB **once per source row** into named, typed SQL
columns usable directly in `SELECT`, `WHERE`, `ORDER BY`, `GROUP BY`, and
`CREATE VIEW` (even with `PRAGMA trusted_schema = OFF`):

```sql
-- 1. Declare a (TEMP or persistent) column mapping: "<col_name> <prop_id> [TYPE]"
CREATE VIRTUAL TABLE temp.pipe_props USING msgpack_props(
    code     1 TEXT,
    diameter 2 REAL,
    material 3 TEXT,
    tags     4 BLOB
);

-- 2. Join against a source table's BLOB column via the hidden _data column
SELECT p.id, pp.code, pp.diameter, pp.material,
       msgpack_extract(pp.tags, '$[0]') AS first_tag
FROM pipes p
LEFT JOIN temp.pipe_props pp ON pp._data = p.props
WHERE pp.diameter > 10.0
ORDER BY pp.code;

-- 3. Optional expression index for selective hot predicates
CREATE INDEX idx_pipes_code ON pipes(msgpack_prop_get(props, 1));
```

Virtual-table behavior and hidden columns:
- `_data BLOB HIDDEN` — required equality join input (`xBestIndex` returns
  `SQLITE_CONSTRAINT` if absent/unusable, ensuring SQLite always places the
  source table in the outer loop).
- `_present BLOB HIDDEN` — compact presence bitset (`ceil(nCols / 8)` bytes;
  bit `i` in byte `i / 8` is `1` iff column `i` was present in the map,
  including explicit `nil`).
- **Cardinality:** `NULL` `_data` emits 0 rows (`LEFT JOIN` preserves the
  source row with `NULL`s; `INNER JOIN` filters it); a valid empty map `{}`
  emits 1 row with all `NULL` values and an all-zero `_present` bitset.
- **Nested updates:** extract the nested struct/array with `msgpack_prop_get`,
  mutate it with `msgpack_set`/`msgpack_remove`, and write it back with
  `msgpack_prop_set` or `msgpack_prop_patch`.
- **Interop & external integration notes:**
  - Existing `msgpack_each` / `msgpack_tree` still treat non-string map keys
    as `key = NULL` / `fullkey = '$.?'`.
  - Property-ID assignment, stability, and schema evolution belong to the
    consumer (e.g., an ECSQL / schema metadata layer).
  - Updating any property in a bag rewrites the BLOB column as a whole in
    SQLite. Property-level SQLite Session changesets or conflict-free merges
    require an external changeset/merge layer that diffs/merges property IDs.
  - The new `msgpack_prop_*` and `msgpack_props` APIs are SQL-level; the
    standalone language libraries already support integer-keyed maps natively.

---

## BLOB auto-embedding

When a BLOB value is passed to any construction or mutation function, the
extension checks whether it is valid msgpack:

- **Valid msgpack BLOB** → embedded directly as a nested element (transparent nesting)
- **Invalid / raw BLOB** → stored as msgpack `bin` type

This makes composition natural without extra wrapping:

```sql
-- Works just like JSON1's json() wrapper for nested values
SELECT msgpack_to_json(
  msgpack_object(
    'tags',   msgpack_array('sqlite', 'msgpack'),
    'meta',   msgpack_object('version', 1)
  )
);
-- {"tags":["sqlite","msgpack"],"meta":{"version":1}}
```

---

## MessagePack spec compliance

This extension implements the
[MessagePack specification](https://github.com/msgpack/msgpack/blob/master/spec.md)
in full:

- **Smallest encoding rule** — values are always encoded in the most compact
  valid format (e.g., `42` uses positive fixint `0x2a`, not uint8 `0xcc 0x2a`).
  Use the typed constructors (`msgpack_int8`, `msgpack_uint32`, etc.) when you
  need a specific wire width.
- **All 36 format families** — nil, bool, positive fixint, negative fixint,
  uint8/16/32/64, int8/16/32/64, float32/64, fixstr, str8/16/32,
  bin8/16/32, fixarray, array16/32, fixmap, map16/32, fixext1/2/4/8/16,
  ext8/16/32.
- **Extension types** — arbitrary ext types via `msgpack_ext(type_code, data)`.
- **Timestamp extension** — built-in support for the standard timestamp
  extension type (type code −1) with ts32, ts64, and ts96 encodings via
  `msgpack_timestamp()`.
- **Copy-on-write mutation** — no in-place modification; every mutation
  returns a new BLOB.
- **Never-used byte** — `0xc1` is treated as an error by `msgpack_valid`
  and `msgpack_error_position`.

### Limits and robustness

The implementation enforces the following hard limits to keep operations on
untrusted blobs bounded:

| Limit | Value | Applies to |
|---|---|---|
| Maximum nesting depth | **200** | Validation, JSON conversion, schema validation, merge-patch, iteration |
| Maximum output buffer | **64 MB** | Encoding, JSON conversion, mutation results |

Inputs that exceed these limits are rejected as invalid rather than
processed (validation returns false, mutating operations raise an SQL
error). All decoding paths are bounds-checked: malformed, truncated, or
adversarially deeply-nested blobs cannot crash the process or read out of
bounds. The fuzz corpus exercises these adversarial cases (see
[Testing](#testing)). For the security model and reporting policy see
[SECURITY.md](SECURITY.md).

---

## License

[MIT](LICENSE) — see the `LICENSE` file for details.

SQLite itself is in the [public domain](https://www.sqlite.org/copyright.html).

---

<!-- BENCH_START -->
## Performance benchmarks

> Nanoseconds per operation — lower is better.  
> `json/mp` and `jsonb/mp`: ratio relative to msgpack (>1 means msgpack is faster).  
> Platform: macOS · SQLite 3.55.0

| Operation                          | msgpack ns/op | json ns/op | jsonb ns/op |  json/mp |  jsonb/mp |
|----------------------------------- |---------------|------------|-------------|----------|-----------|
| map build (4 fields)               |         134.6 |      192.6 |       243.9 |    1.43x |     1.81x |
| array build (8 integers)           |         101.0 |      158.1 |       194.7 |    1.57x |     1.93x |
| nested build (map + array)         |         233.9 |      160.3 |       314.2 |    0.69x |     1.34x |
| extract text field ($.name)        |         122.4 |      222.6 |       128.9 |    1.82x |     1.05x |
| extract numeric field ($.score)    |         114.7 |      227.3 |       130.3 |    1.98x |     1.14x |
| multi-extract (4 fields)           |         195.6 |      288.3 |       220.9 |    1.47x |     1.13x |
| type check ($.name)                |         113.1 |      220.8 |       121.5 |    1.95x |     1.07x |
| set field ($.extra = 42)           |         195.0 |      333.3 |       168.1 |    1.71x |     0.86x |
| batch set (4 fields)               |         230.2 |      527.9 |       335.3 |    2.29x |     1.46x |
| remove field ($.active)            |         186.1 |      272.8 |       137.7 |    1.47x |     0.74x |
| merge patch (3 ops)                |         233.1 |      439.5 |       204.8 |    1.89x |     0.88x |
| group_array (1 000 rows)           |       19905.0 |    21895.0 |     27430.0 |    1.10x |     1.38x |
| group_object (1 000 rows)          |       32480.0 |    33865.0 |     45300.0 |    1.04x |     1.39x |
| each — iterate 4-field map       |         813.2 |      263.6 |       206.4 |    0.32x |     0.25x |
| valid check                        |         108.2 |      201.8 |       101.1 |    1.86x |     0.93x |
| from_json (JSON → binary)        |         244.0 |        n/a |       215.4 |      n/a |     0.88x |
| to_json (binary → JSON)          |         275.6 |        n/a |       164.9 |      n/a |     0.60x |
| from_json ~4 KB str (no escapes)   |         525.5 |        n/a |      1141.2 |      n/a |     2.17x |
| to_json ~4 KB str (no escapes)     |         485.1 |        n/a |       345.0 |      n/a |     0.71x |
| to_json ~4 KB str (all escapes)    |        7737.5 |        n/a |       470.9 |      n/a |     0.06x |



![sqlite-msgpack vs JSON vs JSONB performance](docs/bench.png)

<!-- BENCH_END -->



---

<!-- SIZE_START -->
## Serialised-size comparison

Byte sizes for identical logical data encoded as msgpack, JSON (text),
and SQLite JSONB (binary).  `mp/json %` and `mp/jsonb %` show msgpack
size as a percentage of the other format — below 100 % means msgpack
is more compact.

> Platform: macOS · SQLite 3.55.0

| Payload                                |  msgpack (B) |   json (B) |   jsonb (B) |  mp/json % |  mp/jsonb % |
|--------------------------------------- |--------------|------------|-------------|------------|-------------|
| null                                   |            1 |          4 |           1 |        25% |        100% |
| true  (via from_json)                  |            1 |          4 |           1 |        25% |        100% |
| false (via from_json)                  |            1 |          5 |           1 |        20% |        100% |
| integer 0                              |            1 |          1 |           2 |       100% |         50% |
| integer 42                             |            1 |          2 |           3 |        50% |         33% |
| integer 128  (uint8 boundary)          |            2 |          3 |           4 |        67% |         50% |
| integer 65536  (uint32 range)          |            5 |          5 |           6 |       100% |         83% |
| integer 1 000 000 000                  |            5 |         10 |          11 |        50% |         45% |
| integer -1                             |            1 |          2 |           3 |        50% |         33% |
| integer -128  (int8 boundary)          |            2 |          4 |           5 |        50% |         40% |
| float 3.14                             |            9 |          4 |           5 |       225% |        180% |
| string  2 chars  ("hi")                |            3 |          4 |           3 |        75% |        100% |
| string 11 chars  ("hello world")       |           12 |         13 |          12 |        92% |        100% |
| string 31 chars  (fixstr max)          |           32 |         33 |          33 |        97% |         97% |
| string 32 chars  (str8 range)          |           34 |         34 |          34 |       100% |        100% |
| array  3 ints   [1,2,3]                |            4 |          7 |           7 |        57% |         57% |
| array 10 ints   [1..10]                |           11 |         22 |          23 |        50% |         48% |
| array 10 floats  [1.1..10.1]           |           91 |         42 |          43 |       217% |        212% |
| map  2 fields   {a:1,b:2}              |            7 |         13 |           9 |        54% |         78% |
| user record (5 fields)                 |           49 |         63 |          46 |        78% |        107% |
| full user record (8 fields)            |          102 |        130 |         104 |        78% |         98% |
| nested  3 levels  {a:{b:{c:42}}}       |           10 |         20 |          12 |        50% |         83% |
| array of 3 user objects                |           62 |         98 |          75 |        63% |         83% |
| config object (mixed types)            |           87 |        116 |          88 |        75% |         99% |
| array 100 integers [1..100]            |          103 |        293 |         295 |        35% |         35% |



![Serialised-size comparison](docs/size_comparison.png)

<!-- SIZE_END -->

---

## Property-bag benchmarks

Measured with `bench_propbag` (Release build, bundled SQLite 3.53.1, 5,000 rows
per table, exact numeric sum equivalence asserted across all read paths):

```bash
cmake -S . -B build-bench -DMSGPACK_BUILD_BENCH=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build-bench --target bench_propbag
./build-bench/bench_propbag
```

<!-- PROPBAG_BENCH_START -->
> Platform: macOS · SQLite 3.55.0 · 5,000 rows per table (Release build)

### Flat read — projecting all K columns (5,000 rows)

| Workload | `msgpack_props` (vtab) | `msgpack_prop_get` (×K) | `msgpack_extract` (×K) | `jsonb_extract` (×K) | Speedup vs JSONB |
|---|---:|---:|---:|---:|---:|
| 10 props dense | 1.64 ms | 3.23 ms | 3.48 ms | 4.02 ms | **2.5×** |
| 80 props dense | 11.02 ms | 97.07 ms | 89.27 ms | 91.63 ms | **8.3×** |
| 200 props dense | 26.94 ms | 635.13 ms | 465.49 ms | 379.11 ms | **14.1×** |
| 80 props sparse (25%) | 7.23 ms | 32.87 ms | 42.13 ms | 50.50 ms | **7.0×** |
| 200 props sparse (25%) | 17.86 ms | 179.65 ms | 204.99 ms | 211.67 ms | **11.9×** |

### Encoded payload size (avg bytes / row)

| Workload | `msgpack_prop` (int) | `msgpack` (str) | SQLite JSONB | JSON text | Savings vs JSONB |
|---|---:|---:|---:|---:|---:|
| 10 props dense | 41.0 B | 171.0 B | 200.8 B | 209.8 B | **79.6%** |
| 80 props dense | 323.0 B | 1363.0 B | 1594.3 B | 1672.3 B | **79.7%** |
| 200 props dense | 875.0 B | 3403.0 B | 3982.8 B | 4180.8 B | **78.0%** |
| 80 props sparse (25%) | 83.0 B | 343.0 B | 400.8 B | 418.8 B | **79.3%** |
| 200 props sparse (25%) | 221.0 B | 853.0 B | 998.0 B | 1046.0 B | **77.9%** |

![Integer-keyed property-bag and msgpack_props benchmarks](docs/propbag_bench.png)

### Single-property reads, batch updates, and schema setup (5,000 rows, K=80 dense)

| Operation | Time |
|---|---:|
| `msgpack_prop_get(mp_int, 40)` full scan | 1.63 ms |
| `msgpack_extract(mp_str, '$.PropField_040')` full scan | 2.27 ms |
| `jsonb_extract(jb, '$.PropField_040')` full scan | 2.16 ms |
| `msgpack_prop_get` expression-index lookup (avg of 1,000) | 0.0002 ms |
| `msgpack_prop_set` (1 property) | 6.01 ms |
| `msgpack_prop_set` (10 properties, single pass) | 6.23 ms |
| `msgpack_prop_patch` (10 properties, pre-encoded BLOB) | 6.50 ms |
| `msgpack_set` (10 string properties) | 10.38 ms |
| `jsonb_set` (10 string properties) | 10.13 ms |
| 500-class `TEMP` `msgpack_props` setup (20 cols each) | 12.22 ms (0.024 ms/class) |
<!-- PROPBAG_BENCH_END -->

---

## Language libraries

Besides the SQLite extension, the Blob API ships as self-contained packages —
the reference **[C++ library](cpp/README.md)** plus native, zero-dependency
re-implementations in other languages. Each one exposes the same `Blob` /
`Builder` / `Value` / `Iterator` API and produces **byte-identical** msgpack
output, so blobs round-trip freely between SQL, C++, Python, JavaScript, Rust and
Go.

| Library | Location | Runtime | Tests |
|---|---|---|---|
| C++ (reference) | [`cpp/`](cpp/) | C++17, no deps | `cmake -B build cpp && ctest --test-dir build` |
| Python | [`python/`](python/) | Python ≥ 3.7, stdlib only | `python -m unittest discover -s tests` |
| TypeScript / JS | [`js/`](js/) | Node ≥ 18 (ESM), no deps | `npm test` |
| Rust | [`rust/`](rust/) | Rust ≥ 1.70, no deps | `cargo test` |
| Go | [`go/`](go/) | Go ≥ 1.21, stdlib only | `go test ./...` |

```python
# Python
from msgpack_blob import Blob, Value
blob = Blob.from_json('{"name":"Alice"}')
blob.set("$.age", Value.integer(30)).to_json()   # '{"name":"Alice","age":30}'
```

```ts
// TypeScript
import { Blob, Value } from "msgpack-blob";
const blob = Blob.fromJson('{"name":"Alice"}');
blob.set("$.age", Value.integer(30)).toJson();    // '{"name":"Alice","age":30}'
```

```rust
// Rust
use msgpack_blob::{Blob, Value};
let blob = Blob::from_json(r#"{"name":"Alice"}"#);
blob.set("$.age", &Value::integer(30)).to_json();  // {"name":"Alice","age":30}
```

```go
// Go
import mb "github.com/khanaffan/sqlite-msgpack/go"
blob := mb.FromJSON(`{"name":"Alice"}`)
blob.Set("$.age", mb.Int(30)).ToJSON()             // {"name":"Alice","age":30}
```

All ports are verified against a [shared vector file](tests/vectors/blob_vectors.json)
generated from the C++ reference implementation
([`cpp/tests/gen_blob_vectors.cpp`](cpp/tests/gen_blob_vectors.cpp), CTest target
`blob_vectors_gen`), guaranteeing cross-language byte-identity for encoding,
JSON conversion, mutation, extraction and iteration.

---

## Testing

The project includes a comprehensive test suite covering both the SQL extension and the C++ API.

```bash
cmake -B build -DMSGPACK_BUILD_TESTS=ON
cmake --build build
cd build && ctest --output-on-failure
```

### Test targets

| CTest target | Language | Tests | Description |
|---|---|---|---|
| `msgpack_unit` | C | 29 | Core SQLite extension unit tests |
| `msgpack_sql` | SQL | — | SQL integration tests via CLI |
| `msgpack_spec_p1`–`p10` | C | 10 suites | Per-section msgpack spec compliance |
| `msgpack_blob_unit` | C++ | 632 | Standalone C++ API (no SQLite dependency) |
| `msgpack_interop` | C++ | 197 | C++ ↔ SQLite interoperability |
| `fuzz_corpus` | C | 100+ | Fuzz corpus against SQL extension |
| `fuzz_blob_corpus` | C++ | 100+ | Fuzz corpus against C++ API |

### Fuzz testing

Both the SQL extension and C++ API have dedicated libFuzzer harnesses
(`tests/fuzz_msgpack.c` and `cpp/tests/fuzz_msgpack_blob.cpp`).  Without libFuzzer,
the corpus runners (`fuzz_corpus_runner` and `fuzz_blob_corpus_runner`) exercise
the same code paths using 100+ seed files (including adversarially deep
nesting, truncated length prefixes, and reserved-byte inputs) as part of the
normal CTest suite.

```bash
# With libFuzzer (Clang required)
cmake -B build-fuzz -DMSGPACK_BUILD_FUZZ=ON \
  -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++
cmake --build build-fuzz
./build-fuzz/fuzz_msgpack tests/fuzz_corpus -max_total_time=300
./build-fuzz/cpp/fuzz_msgpack_blob tests/fuzz_corpus -max_total_time=300
```
