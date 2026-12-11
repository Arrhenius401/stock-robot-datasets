import sys
from importlib import metadata

from stock_datasets.snapshots.files import file_receipt
from stock_datasets.universe.pools import digest


def model_identity(model, kind):
    if kind == "prices":
        return {"type": "prices"}
    if not (model / "analysis/stock_model.py").is_file():
        raise ValueError(
            f"The scoring source is missing. Set --model-src to the Stock Robot src directory: {model}"
        )
    files = [
        path
        for path in model.rglob("*")
        if path.is_file()
        and path.suffix in {".py", ".yaml", ".json"}
        and "__pycache__" not in path.parts
    ]
    return {
        "type": kind,
        "model_sha256": digest(file_receipt(model, files)),
        "python": sys.version,
        "dependencies": {
            name: metadata.version(name)
            for name in ("numpy", "pandas", "pydantic", "PyYAML")
        },
    }
