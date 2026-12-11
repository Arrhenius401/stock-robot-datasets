import hashlib
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def folder_manifest(root):
    manifest = {}
    links = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file() or "__pycache__" in path.parts:
            continue
        info = path.stat()
        key = (info.st_dev, info.st_ino) if info.st_nlink > 1 and info.st_ino else None
        digest = links.get(key)
        if digest is None:
            digest = fingerprint(path)
            if key is not None:
                links[key] = digest
        manifest[path.relative_to(root).as_posix()] = digest
    return manifest


def write_json(path, value):
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
    )


def copy_verified_inputs(base, work, inputs):
    """复制已冻结的基础输入并核对副本摘要。"""
    entries = []
    for name, expected in inputs.items():
        relative = Path(name)
        source = (base / relative).resolve(strict=True)
        if relative.anchor or ".." in relative.parts or not source.is_relative_to(base):
            raise ValueError(f"输入路径越界：{name}")
        entries.append((source, work / relative, expected))
    for parent in {dest.parent for _, dest, _ in entries}:
        parent.mkdir(parents=True, exist_ok=True)

    def copy_file(entry):
        source, dest, expected = entry
        shutil.copy2(source, dest)
        if fingerprint(dest) != expected:
            raise ValueError(f"输入快照已改变：{dest.relative_to(work)}")
        return dest.stat().st_size

    with ThreadPoolExecutor(max_workers=4) as pool:
        size = sum(pool.map(copy_file, entries))
    return {
        "copied_files": len(entries),
        "copied_bytes": size,
        "linked_files": 0,
        "linked_bytes": 0,
        "io_threads": 4,
    }


def fingerprint(path):
    with path.open("rb") as content:
        return hashlib.file_digest(content, "sha256").hexdigest()


def verify_inputs(directory, files):
    for relative, expected in files.items():
        path = (directory / relative).resolve(strict=True)
        if not path.is_relative_to(directory) or fingerprint(path) != expected:
            raise ValueError(f"构建输入摘要不符：{relative}")


def file_receipt(directory, paths):
    return {
        path.relative_to(directory).as_posix(): fingerprint(path)
        for path in paths
        if path.is_file()
    }
