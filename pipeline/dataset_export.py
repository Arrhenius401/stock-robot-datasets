"""固定数据集版本，流式导出逐日宽表或指定原始表。"""

import csv
import json
import os
import shutil
import tempfile
from contextlib import closing
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from .collection_cache import atomic_json
from .dataset_layout import RELEASE_AUDIT
from .dataset_release import fingerprint, verify_snapshot
from .snapshot_comparison import read_db

ROWS_PER_FILE = 1_000_000
BATCH_ROWS = 2048


def wide_query(db, kind):
    if kind == "prices":
        return ("SELECT p.*,s.name,s.listed_on,s.delisted_on FROM price_observations p "
                "LEFT JOIN securities s USING(code) ORDER BY p.code,p.day")
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema")}
    columns = {row[1] for row in db.execute("PRAGMA table_info(observation_facts)")}
    extra = [f"f.{name}" for name in ("open", "high", "low", "close", "volume", "amount", "tradestatus",
                                      "sw_code", "sw_name", "financial_status", "dividend_status") if name in columns]
    joins = ["LEFT JOIN observation_facts f USING(code,day)"]
    if "daily_point_in_time_eligibility" in tables:
        extra.append("p.point_in_time_status")
        joins.append("LEFT JOIN daily_point_in_time_eligibility p USING(code,day)")
    if {"interface_financial_days", "interface_financial_snapshots"} <= tables:
        joins.extend(("LEFT JOIN interface_financial_days fd USING(code,day)",
                      "LEFT JOIN interface_financial_snapshots fs ON fs.id=fd.snapshot_id"))
        fields = ("fiscal_quarter", "revenue", "net_profit", "deducted_net_profit", "total_assets", "total_equity",
                  "operating_cash_flow", "operating_cash_flow_per_share", "basic_eps", "roe", "gross_margin",
                  "report_currency", "amount_unit", "period_basis")
        extra.extend(f"json_extract(fs.payload,'$.financial_data[0].{field}') AS financial_{field}" for field in fields)
    horizons = sorted(int(row[1][4:]) for row in db.execute("PRAGMA table_info(daily_model_eligibility)")
                      if row[1].startswith("end_") and row[1][4:].isdigit())
    for horizon in horizons:
        name = f"label_{horizon}"
        joins.append(f"LEFT JOIN label_maturity {name} ON {name}.day=m.day AND {name}.horizon={horizon}")
        extra.append(f"""CASE WHEN {name}.status='pending_maturity' THEN 'pending_maturity'
            WHEN m.next_open IS NULL THEN 'next_open_unavailable'
            WHEN m.end_{horizon} IS NULL THEN coalesce({name}.status,'window_end_unavailable')
            WHEN m.return_{horizon} IS NULL THEN 'window_close_unavailable'
            ELSE 'available' END AS label_status_{horizon}""")
    additions = ", " + ", ".join(extra) if extra else ""
    return f"SELECT m.*{additions} FROM daily_model_eligibility m {' '.join(joins)} ORDER BY m.code,m.day"


def table_query(db, name, kind):
    if name == "daily":
        return wide_query(db, kind)
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type IN ('table','view')")}
    if name not in tables or name.startswith("sqlite_"):
        raise ValueError(f"Unknown export table: {name}. Available tables: {', '.join(sorted(tables))}")
    quoted = '"' + name.replace('"', '""') + '"'
    columns = [row[1] for row in db.execute(f"PRAGMA table_info({quoted})")]
    order = [column for column in ("code", "day", "horizon", "period", "id") if column in columns]
    if not order:
        order = columns
    ordering = ",".join('"' + value.replace('"', '""') + '"' for value in order)
    return f"SELECT * FROM {quoted} ORDER BY {ordering}"


def cells_for_excel(sheet, values):
    from openpyxl.cell import WriteOnlyCell

    cells = []
    for value in values:
        cell = WriteOnlyCell(sheet, value=value)
        if isinstance(value, str):
            if len(value) > 32767:
                raise ValueError("An XLSX cell exceeds its text capacity. Export this raw table as CSV.")
            cell.data_type = "s"
        cells.append(cell)
    return cells


def export_table(db, query, name, kind, folder):
    cursor = db.execute(query)
    headers = [item[0] for item in cursor.description]
    if len(headers) != len(set(headers)):
        raise ValueError(f"The {name} export contains duplicate column names.")
    parts = []
    stream = None
    workbook = None
    rows_in_part = 0
    total = 0
    safe_name = "".join(character if character.isalnum() or character in "-_" else "_" for character in name)

    def close_part():
        nonlocal stream, workbook
        if workbook is not None:
            workbook.save(folder / parts[-1]["file"])
            workbook.close()
            workbook = None
        if stream is not None:
            stream.close()
            stream = None

    try:
        writer = None
        sheet = None
        while True:
            batch = cursor.fetchmany(BATCH_ROWS)
            if not batch and parts:
                break
            for row in batch or [None]:
                if not parts or rows_in_part == ROWS_PER_FILE:
                    close_part()
                    part = {"file": f"{safe_name}-{len(parts) + 1:04d}.{kind}", "rows": 0}
                    parts.append(part)
                    rows_in_part = 0
                    if kind == "csv":
                        stream = (folder / part["file"]).open("w", encoding="utf-8-sig", newline="")
                        writer = csv.writer(stream)
                        writer.writerow(headers)
                    else:
                        from openpyxl import Workbook

                        workbook = Workbook(write_only=True)
                        sheet = workbook.create_sheet("Data")
                        sheet.append(cells_for_excel(sheet, headers))
                if row is None:
                    break
                if kind == "csv":
                    assert writer is not None
                    writer.writerow(row)
                else:
                    assert sheet is not None
                    sheet.append(cells_for_excel(sheet, row))
                rows_in_part += 1
                total += 1
                parts[-1]["rows"] += 1
            if not batch:
                break
        close_part()
    finally:
        if stream is not None:
            stream.close()
        if workbook is not None:
            for sheet in workbook.worksheets:
                if not sheet.closed:
                    sheet.close()
            workbook.close()
    for part in parts:
        part["sha256"] = fingerprint(folder / part["file"])
    return {"table": name, "columns": headers, "rows": total, "parts": parts}


def export_dataset(args, api):
    catalog = (args.catalog or api.LOCAL / "datasets" / "catalog.json").resolve()
    document = json.loads(catalog.read_bytes())
    matches = [entry for entry in document["datasets"] if entry["index"] == args.dataset]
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
    print(f"Exporting dataset {args.dataset} | version {entry['version']} | format {args.format}", flush=True)
    try:
        exports = []
        with closing(read_db(database)) as db:
            db.execute("BEGIN")
            for table in tables:
                result = export_table(db, table_query(db, table, kind), table, args.format, staging)
                exports.append(result)
                print(f"{table} | rows {result['rows']} | files {len(result['parts'])}", flush=True)
        for source_name in ("data-gaps.csv", "accepted-gaps.json", RELEASE_AUDIT):
            source = database.parent / source_name
            if source.is_file():
                shutil.copy2(source, staging / source_name)
        metadata = {"dataset_id": args.dataset, "version": entry["version"], "type": kind,
                    "status": manifest.get("status", "ready"), "database_sha256": actual_sha,
                    "observation_period": [manifest["settings"]["start"], manifest["settings"]["end"]],
                    "data_as_of": manifest["settings"].get("data_as_of", manifest["settings"].get("quote_end")),
                    "exported_at": datetime.now().astimezone().isoformat(), "format": args.format,
                    "rows_per_file": ROWS_PER_FILE, "tables": exports,
                    "gap_count": manifest.get("gap_count", 0), "accepted_gaps": manifest.get("accepted_gaps"),
                    "missing_values": "CSV empty cells and XLSX blank cells represent database NULL values. Status columns and data-gaps.csv explain availability.",
                    "units": {"open/high/low/close": "CNY per share, unadjusted", "volume": "shares",
                              "amount": "CNY", "pe_ttm/pb_mrq": "ratio", "return_N/stock_return": "decimal price return"},
                    "code_import": "Codes are six-character text. When opening CSV in spreadsheet software, import code as text.",
                    "pool_marker": "Membership is a selection attribute. Full tracking includes both in-pool and out-of-pool observation days.",
                    "audit": audit}
        atomic_json(staging / "export-manifest.json", metadata)
        shutil.copy2(database.parent / "sources.json", staging / "sources.json")
        (staging / "field-notes.txt").write_text(
            "One row in the default daily table represents one security and one observation day.\n"
            "Prices are unadjusted CNY values. Volume is shares and amount is CNY. Returns are decimal ratios.\n"
            "Scores and dividend yields retain the frozen model's stored units.\n"
            "Blank cells represent NULL. See availability columns, audit and accepted gap records.\n"
            "Labels use the next-session open and Nth-session close. See export-manifest.json for the frozen version.\n"
            "CSV codes must be imported as text to preserve leading zeroes.\n", encoding="utf8")
        destination = output / name
        os.replace(staging, destination)
    except BaseException:
        # 导出隔离边界，失败产物保留在明确标记的临时目录供核对。
        print(f"Export did not complete. Temporary files: {staging}", flush=True)
        raise
    print(f"Export completed: {destination}", flush=True)
    return 0
