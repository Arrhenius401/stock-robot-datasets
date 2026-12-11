import shutil
from hashlib import sha256


def archive_selection_sources(evidence, cache, directory):
    sources = []
    missing = []
    for original in evidence.get("sources", []):
        source = dict(original)
        relative = source.get("file")
        if relative:
            local = (directory / relative).resolve()
            path = (
                local
                if local.is_relative_to(directory.resolve()) and local.is_file()
                else (cache / relative).resolve()
            )
            if not (
                path.is_relative_to(cache.resolve())
                or path.is_relative_to(directory.resolve())
            ):
                raise ValueError(
                    "A constituent source path leaves the declared input cache."
                )
            if path.is_file():
                expected = source.get("sha256")
                actual = sha256(path.read_bytes()).hexdigest()
                if expected and actual != expected:
                    raise ValueError(
                        f"Constituent evidence digest mismatch: {relative}."
                    )
                target = directory / "selection-sources" / (actual + path.suffix)
                target.parent.mkdir(exist_ok=True)
                if path != target.resolve():
                    shutil.copy2(path, target)
                source.update(
                    file=target.relative_to(directory).as_posix(), sha256=actual
                )
            else:
                missing.append(
                    f"Referenced constituent source is unavailable: {relative}."
                )
        elif source.get("url") and source.get("sha256"):
            missing.append(
                f"The original constituent source is unavailable: {source['url']}."
            )
        sources.append(source)
    return {**evidence, "sources": sources, "source_gaps": missing}
