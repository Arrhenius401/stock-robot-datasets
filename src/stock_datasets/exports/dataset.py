import json
import os
import shutil
import tempfile
from contextlib import closing
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from stock_datasets.config import LOCAL
from stock_datasets.exports.tables import table_query
from stock_datasets.exports.writers import ROWS_PER_FILE, export_table
from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.comparison import read_db
from stock_datasets.snapshots.layout import RELEASE_AUDIT
from stock_datasets.snapshots.verification import verify_snapshot

"""固定数据集版本，流式导出逐日宽表或指定原始表。"""

def export_dataset(args):
    catalog = (args.catalog or LOCAL / "datasets" / "catalog.json").resolve()
    document = json.loads(catalog.read_bytes())
    matches = [
        entry for entry in document["datasets"] if entry["index"] == args.dataset
    ]
    if len(matches) != 1:
        raise ValueError("Choose a registered dataset identifier using --dataset.")
    entry = matches[0]
    database = (catalog.parent / entry["database"]).resolve(strict=True)
    manifest, audit, actual_sha = verify_snapshot(database)
    if entry.get("database_sha256", actual_sha) != actual_sha:
        raise ValueError("The database does not match the selected catalog entry.")
    kind = manifest.get("kind", "comprehensive")
    if kind not in {"prices", "comprehensive"}:
        kind = "comprehensive"
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    name = f"{args.dataset}-{entry['version']}-{args.format}-{uuid4().hex[:8]}"
    staging = Path(tempfile.mkdtemp(prefix=".export-", dir=output))
    tables = list(dict.fromkeys(args.table or ["daily"]))
    print(
        f"Exporting dataset {args.dataset} | version {entry['version']} | format {args.format}",
        flush=True,
    )
    try:
        exports = []
        with closing(read_db(database)) as db:
            db.execute("BEGIN")
            for table in tables:
                result = export_table(
                    db, table_query(db, table, kind), table, args.format, staging
                )
                exports.append(result)
                print(
                    f"{table} | rows {result['rows']} | files {len(result['parts'])}",
                    flush=True,
                )
        for source_name in ("data-gaps.csv", "accepted-gaps.json", RELEASE_AUDIT):
            source = database.parent / source_name
            if source.is_file():
                shutil.copy2(source, staging / source_name)
        metadata = {
            "dataset_id": args.dataset,
            "version": entry["version"],
            "type": kind,
            "status": manifest.get("status", "ready"),
            "database_sha256": actual_sha,
            "observation_period": [
                manifest["settings"]["start"],
                manifest["settings"]["end"],
            ],
            "data_as_of": manifest["settings"].get(
                "data_as_of", manifest["settings"].get("quote_end")
            ),
            "exported_at": datetime.now().astimezone().isoformat(),
            "format": args.format,
            "rows_per_file": ROWS_PER_FILE,
            "tables": exports,
            "gap_count": manifest.get("gap_count", 0),
            "accepted_gaps": manifest.get("accepted_gaps"),
            "missing_values": "CSV empty cells and XLSX blank cells represent database NULL values. Status columns and data-gaps.csv explain availability.",
            "units": {
                "open/high/low/close": "CNY per share, unadjusted",
                "volume": "shares",
                "amount": "CNY",
                "pe_ttm/pb_mrq": "ratio",
                "return_N/stock_return": "decimal price return",
            },
            "code_import": "Codes are six-character text. When opening CSV in spreadsheet software, import code as text.",
            "pool_marker": "Membership is a selection attribute. Full tracking includes both in-pool and out-of-pool observation days.",
            "audit": audit,
        }
        atomic_json(staging / "export-manifest.json", metadata)
        shutil.copy2(database.parent / "sources.json", staging / "sources.json")
        (staging / "field-notes.txt").write_text(
            "One row in the default daily table represents one security and one observation day.\n"
            "Prices are unadjusted CNY values. Volume is shares and amount is CNY. Returns are decimal ratios.\n"
            "Scores and dividend yields retain the frozen model's stored units.\n"
            "Blank cells represent NULL. See availability columns, audit and accepted gap records.\n"
            "Labels use the next-session open and Nth-session close. See export-manifest.json for the frozen version.\n"
            "CSV codes must be imported as text to preserve leading zeroes.\n",
            encoding="utf8",
        )
        destination = output / name
        os.replace(staging, destination)
    except BaseException:
        # 导出隔离边界，失败产物保留在明确标记的临时目录供核对。
        print(f"Export did not complete. Temporary files: {staging}", flush=True)
        raise
    print(f"Export completed: {destination}", flush=True)
    return 0
