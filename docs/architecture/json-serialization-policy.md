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
