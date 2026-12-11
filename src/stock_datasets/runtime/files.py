"""原子文件写入。"""

import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def atomic_json(path, value):
    with NamedTemporaryFile(
        "w", encoding="utf8", dir=path.parent, delete=False
    ) as temp:
        name = Path(temp.name)
        try:
            json.dump(
                value,
                temp,
                ensure_ascii=False,
                allow_nan=False,
                default=str,
                separators=(",", ":"),
            )
        except (ValueError, TypeError, OSError):
            temp.close()
            name.unlink(missing_ok=True)
            raise
    try:
        os.replace(name, path)
    finally:
        name.unlink(missing_ok=True)
