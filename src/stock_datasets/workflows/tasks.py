"""本地构建任务、版本和阶段提交记录。"""

import json
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime
from uuid import uuid4

from stock_datasets.runtime.clock import now
from stock_datasets.runtime.files import atomic_json

READY_STATES = {"ready", "ready_with_gaps"}


class BuildTasks:
    def __init__(self, root, request):
        self.root = root / request.dataset_id
        self.root.mkdir(parents=True, exist_ok=True)
        self.request = request
        self.index = self.root / "task.json"

    @contextmanager
    def lock(self):
        with closing(
            sqlite3.connect(self.root / "task-lock.sqlite", timeout=0)
        ) as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as error:
                raise RuntimeError(
                    f"This request is already running. Task directory: {self.root}"
                ) from error
            yield

    def select(self, refresh, computation=None):
        latest = json.loads(self.index.read_bytes()) if self.index.is_file() else None
        if latest:
            state = json.loads(
                (self.root / latest["version"] / "task-state.json").read_bytes()
            )
            if state["request"] != self.request.specification:
                raise ValueError(
                    "The saved task does not match the normalized request."
                )
            same_computation = state.get("computation") == computation
            continuing_refresh = state.get("refresh") and not state.get(
                "resume_blocked"
            )
            if same_computation and (
                not refresh
                or (state["status"] not in READY_STATES and continuing_refresh)
            ):
                return state
        version = (
            datetime.now().astimezone().strftime("%Y%m%d-%H%M%S-") + uuid4().hex[:10]
        )
        directory = self.root / version
        directory.mkdir()
        state = {
            "dataset_id": self.request.dataset_id,
            "version": version,
            "request": self.request.specification,
            "status": "running",
            "created_at": now(),
            "updated_at": now(),
            "stages": {},
            "refresh": bool(refresh),
            "collection_errors": {},
            "computation": computation,
            "parent_version": latest["version"] if latest and not refresh else None,
        }
        self.save(state)
        atomic_json(self.index, {"version": version})
        return state

    def directory(self, state):
        return self.root / state["version"]

    def save(self, state):
        state["updated_at"] = now()
        atomic_json(self.directory(state) / "task-state.json", state)

    def completed(self, state, stage, receipt):
        state["stages"][stage] = {"completed_at": now(), **receipt}
        self.save(state)
