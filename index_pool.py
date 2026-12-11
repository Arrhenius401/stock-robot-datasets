"""数据仓兼容命令入口，优先加载同目录归档的源码。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from stock_datasets.cli import index_main as main

if __name__ == "__main__":
    raise SystemExit(main())
