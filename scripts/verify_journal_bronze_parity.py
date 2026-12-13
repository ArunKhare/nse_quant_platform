import json
from pathlib import Path

import duckdb

ROOT = Path(".")
JOURNAL_ROOT = ROOT / "data/medallion/bronze/journals"
DB_PATH = ROOT / "data/medallion/medallion.duckdb"

SESSION_IDS = [
    "459ec763b7a549be8801166f66fe99bb",
    "e91e134b97e14fa89629f5ecdfd251b0",
]

con = duckdb.connect(str(DB_PATH), read_only=True)

try:
    batches = con.execute("""
        SELECT
            batch_key,
            input_file_hash,
            input_events,
            inserted_variants,
            job_id
        FROM bronze.ingest_batches
        WHERE
            starts_with(batch_key, 'kite:459ec763b7a549be8801166f66fe99bb:')
            OR starts_with(batch_key, 'kite:e91e134b97e14fa89629f5ecdfd251b0:')
        ORDER BY batch_key
    """).fetchall()
finally:
    con.close()

batch_by_key = {}
for row in batches:
    key = row[0]
    if key in batch_by_key:
        raise SystemExit(f"DUPLICATE BRONZE BATCH KEY: {key}")
    batch_by_key[key] = {
        "input_file_hash": row[1],
        "input_events": row[2],
        "inserted_variants": row[3],
        "job_id": row[4],
    }

print("Sample Bronze batch keys:")
for key in list(batch_by_key)[:5]:
    print(" ", key)

print("\nSeal-to-Bronze comparison")
print("=" * 100)

total_seals = 0
matched = 0
missing = []
mismatches = []
used_batch_keys = set()

for session_id in SESSION_IDS:
    session_dir = JOURNAL_ROOT / session_id
    final_path = session_dir / "session_final.json"

    if not final_path.exists():
        raise SystemExit(f"MISSING SESSION FINAL: {final_path}")

    final = json.loads(final_path.read_text(encoding="utf-8"))
    session_seals = 0

    for seal_name in final["seals"]:
        seal_path = session_dir / seal_name
        if not seal_path.exists():
            missing.append((session_id, seal_name, "SEAL_FILE_MISSING"))
            continue

        seal = json.loads(seal_path.read_text(encoding="utf-8"))
        total_seals += 1
        session_seals += 1

        filename = seal["file"]

        # Expected key convention: kite:<session_id>:<segment filename>
        expected_key = f"kite:{session_id}:{filename}:{seal['sha256']}"

        batch = batch_by_key.get(expected_key)

        if batch is None:
            # Print unmatched keys for diagnosis; do not guess a match.
            missing.append((session_id, filename, "BRONZE_BATCH_NOT_FOUND"))
            continue

        used_batch_keys.add(expected_key)
        problems = []

        if seal.get("capture_session_id") != session_id:
            problems.append("SESSION_ID_MISMATCH")

        if seal.get("sha256") != batch["input_file_hash"]:
            problems.append("SHA256_MISMATCH")

        if seal.get("records") != batch["input_events"]:
            problems.append("RECORD_COUNT_MISMATCH")

        if batch["inserted_variants"] != batch["input_events"]:
            problems.append("INSERTED_VARIANTS_MISMATCH")

        if problems:
            mismatches.append((session_id, filename, ",".join(problems)))
        else:
            matched += 1

    print(f"{session_id}: seals={session_seals}, journal_records={final.get('records')}")

unused = sorted(set(batch_by_key) - used_batch_keys)

print("\nSUMMARY")
print("=" * 100)
print(f"Seal files checked:       {total_seals}")
print(f"Exact matches:            {matched}")
print(f"Missing matches:          {len(missing)}")
print(f"Field mismatches:         {len(mismatches)}")
print(f"Unused Bronze batch keys: {len(unused)}")

if missing:
    print("\nMISSING")
    for item in missing:
        print(item)

if mismatches:
    print("\nMISMATCHES")
    for item in mismatches:
        print(item)

if unused:
    print("\nUNUSED BRONZE BATCH KEYS (first 20)")
    for key in unused[:20]:
        print(key)

print("\nVERDICT:")
if total_seals == 319 and matched == 319 and not missing and not mismatches and not unused:
    print("PASS — all 319 journal seals match exactly one Bronze batch.")
else:
    print("NOT PASS — inspect the discrepancies above.")
