"""按固定行数流式分卷，记录完整行数与文件摘要。"""

from stock_datasets.exports.csv import CsvPart
from stock_datasets.exports.xlsx import XlsxPart
from stock_datasets.snapshots.files import fingerprint

ROWS_PER_FILE = 1_000_000
BATCH_ROWS = 2048


def export_table(db, query, name, kind, folder):
    cursor = db.execute(query)
    headers = [item[0] for item in cursor.description]
    if len(headers) != len(set(headers)):
        raise ValueError(f"The {name} export contains duplicate column names.")
    parts = []
    writer = None
    rows_in_part = total = 0
    safe_name = "".join(
        character if character.isalnum() or character in "-_" else "_"
        for character in name
    )
    writer_type = CsvPart if kind == "csv" else XlsxPart
    try:
        while True:
            batch = cursor.fetchmany(BATCH_ROWS)
            if not batch and parts:
                break
            for row in batch or [None]:
                if not parts or rows_in_part == ROWS_PER_FILE:
                    if writer is not None:
                        writer.close()
                        writer = None
                    part = {
                        "file": f"{safe_name}-{len(parts) + 1:04d}.{kind}",
                        "rows": 0,
                    }
                    parts.append(part)
                    rows_in_part = 0
                    writer = writer_type(folder / part["file"], headers)
                if row is None:
                    break
                assert writer is not None
                writer.write(row)
                rows_in_part += 1
                total += 1
                parts[-1]["rows"] += 1
            if not batch:
                break
        if writer is not None:
            writer.close()
            writer = None
    finally:
        if writer is not None:
            writer.abort()
    for part in parts:
        part["sha256"] = fingerprint(folder / part["file"])
    return {"table": name, "columns": headers, "rows": total, "parts": parts}
