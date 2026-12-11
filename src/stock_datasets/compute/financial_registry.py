import json
from pathlib import Path


def read_verified_financial(root: Path):
    seen = set()
    for path in sorted(root.glob("*-verified.json")):
        evidence = json.loads(path.read_text(encoding="utf8"))
        # 旧月度文件也保存在同一目录。逐日证据须显式提供模板信息。
        if "industry" not in evidence or "name" not in evidence:
            continue
        key = evidence["symbol"], evidence["available_from"]
        if key in seen:
            raise ValueError(f"同标的披露日期有多份财务证据: {key}")
        seen.add(key)
        yield evidence
