"""项目位置和显式阶段参数；导入时不读取任务文件或创建运行资源。"""

import json
import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOCAL = PROJECT_ROOT / "local"
CONFIG_DIR = PROJECT_ROOT / "config"


class UsageError(ValueError):
    """由 CLI 统一呈现的参数错误。"""


@dataclass(frozen=True)
class RunContext:
    work: Path
    settings: dict
    model_src: Path
    codes: tuple[str, ...] = ()
    refresh: bool = False
    legacy_calendar: bool = False
    interface_mode: bool = True
    rescore_codes: tuple[str, ...] = ()
    reuse_database: Path | None = None

    @classmethod
    def from_environment(cls, env=None):
        """只在工作进程边界读取既有命令协议。"""
        env = os.environ if env is None else env
        return cls(
            work=Path(env["DATASET_WORK"]),
            settings=json.loads(Path(env["DATASET_CONFIG"]).read_bytes()),
            model_src=Path(env["DATASET_MODEL_SRC"]),
            codes=tuple(filter(None, env.get("DATASET_CODES", "").split(","))),
            refresh=env.get("DATASET_REFRESH") == "1",
            legacy_calendar=env.get("DATASET_LEGACY_CALENDAR") == "1",
            interface_mode=env.get("STOCK_ROBOT_INTERFACE_DATASET") == "1",
            rescore_codes=tuple(
                filter(None, env.get("STOCK_ROBOT_RESCORE_CODES", "").split(","))
            ),
            reuse_database=Path(env["DATASET_REUSE_DB"])
            if env.get("DATASET_REUSE_DB")
            else None,
        )

    def thresholds(self):
        return {
            name: float(value) for name, value in self.settings["thresholds"].items()
        }
