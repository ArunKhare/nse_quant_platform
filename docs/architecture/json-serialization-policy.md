# JSON serialization and hash compatibility

The platform uses two intentionally separate JSON paths.

## Fast interchange codec

`nse_quant.data_platform.json_codec` exposes:

- `loads`: orjson decoding for valid UTF-8 JSON text and bytes.
- `dumps_bytes`: orjson UTF-8 bytes for new IPC, stream and BLOB formats.
- `dumps_str`: orjson output where a text value is required.

The orjson encoder requires string dictionary keys by default and has different
float formatting, Unicode escaping, datetime handling and return types from the
stdlib encoder. Do not replace an existing serializer merely because the output
is valid JSON. Treat each persisted payload format as a versioned contract.

## SHA-256 canonicalization

`canonical_hash_bytes` deliberately uses stdlib `json.dumps` with sorted keys,
compact separators and `allow_nan=False`. Its default `ensure_ascii=True`
matches the existing Bronze `_json` and dataset-contract fingerprint behavior.
It also preserves stdlib non-string-key coercion and float/Unicode formatting.

Some new formats may intentionally use a different established policy. The
provider-only legacy option-stream migration historically used
`ensure_ascii=False`; it passes that policy explicitly so this refactor does
not change its payload, source-row, batch, scope or config digest bytes.

Never switch a persisted hash path to orjson. A future canonicalization change
requires an explicit versioned migration and historical digest compatibility
tests.

## Change checklist

1. Identify whether the JSON bytes are persisted, hashed, or only transient.
2. For persisted formats, preserve exact bytes or introduce a new format version.
3. For SHA-256 identities, compare exact canonical bytes and historical digest
   fixtures before changing the implementation.
4. Use orjson serialization for new hot paths only when datetime, numeric,
   Unicode and key semantics are explicitly part of the format contract.


## Platform standard and incremental adoption

For new production Python code, `nse_quant.data_platform.json_codec` is the
platform JSON interface. Do not introduce direct stdlib JSON calls in new
production boundaries unless the boundary explicitly requires stdlib-specific
semantics and records that exception. Tests may use the stdlib encoder as an
independent compatibility oracle.

Existing code is migrated one boundary at a time. A migration must classify
the payload before selecting an API:

| Payload boundary | Standard API | Migration constraint |
| --- | --- | --- |
| UTF-8 JSON text/bytes input | `loads` | Preserve accepted input types and decode-error handling. |
| New UTF-8 text output | `dumps_str` | Confirm string-key, datetime, float and Unicode behavior. |
| New byte-oriented IPC/stream/BLOB output | `dumps_bytes` | Define the byte format before persisting or hashing it. |
| Existing SHA-256 identity/canonical payload | `canonical_hash_bytes` | Preserve the exact historical options and bytes; do not substitute orjson. |
| Existing serializer with `default=str`, custom separators, indentation, or non-string keys | No automatic substitution | Add an explicit codec capability only after compatibility requirements are specified and tested. |

### Migration sequence

1. **Shared contract:** keep codec behavior and exact canonical-hash tests as
   the compatibility foundation.
2. **Operational control-file boundary:** migrate small state files whose
   schema is JSON objects and whose readers tolerate compact JSON. The kill
   switch is the first migrated boundary; malformed and non-object documents
   continue to fail closed.
3. **Operational snapshot and status files:** migrate only after explicitly
   specifying datetime conversion, fallback handling and reader compatibility.
4. **Persistence repositories and feature stores:** classify each VARCHAR/BLOB
   column and historical row contract; add round-trip fixtures before changing
   writers or readers.
5. **Capture journals, Bronze envelopes, manifests and migration receipts:**
   preserve exact payload bytes, digest inputs, format versions and lineage
   identifiers. These are not eligible for mechanical replacement.
6. **Research, reporting and scripts:** migrate lower-risk transient/reporting
   boundaries after production contracts are covered.

Each boundary change should include focused tests for semantic round-trip,
legacy-read compatibility, malformed input behavior and (where persisted)
byte/digest parity. Record the boundary and any deferred compatibility issue
in this policy. Keep the stdlib import in a module only when a remaining call
in that module still needs its exact semantics; do not remove it merely to
make imports look uniform.

### Current adoption status

- Shared codec and hash-compatibility tests: established.
- Kill-switch state file: migrated to `loads`/`dumps_str`; malformed and
  non-object documents retain fail-closed behavior.
- Live snapshot, PaperLoop status, capture journal, persistence repositories,
  feature store, replay files, provider migration and report/script boundaries:
  not yet migrated; each requires its own compatibility review.
