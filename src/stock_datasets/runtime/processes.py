"""前台显示英文进度，保存底层日志并协调构建进程退出。"""

import os
import queue
import signal
import subprocess
from threading import Thread
from time import monotonic


def stop_process(process):
    if process.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/PID", str(process.pid), "/T", "/F"],
            capture_output=True,
            check=False,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    else:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        if os.name == "nt":
            process.kill()
        else:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        process.wait()


def run_process(command, env, log_path, label):
    log_path.parent.mkdir(parents=True, exist_ok=True)
    process = subprocess.Popen(
        command,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf8",
        errors="replace",
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
        start_new_session=os.name != "nt",
    )
    output = queue.Queue()

    def read_output():
        if process.stdout is not None:
            try:
                for line in process.stdout:
                    output.put(line)
            finally:
                process.stdout.close()
        output.put(None)

    thread = Thread(target=read_output, daemon=True)
    thread.start()
    started = reported = monotonic()
    print(f"{label} | started | log: {log_path}", flush=True)
    ended = False
    try:
        with log_path.open("a", encoding="utf8") as log:
            while not ended:
                try:
                    line = output.get(timeout=0.25)
                except queue.Empty:
                    line = ""
                if line is None:
                    ended = True
                elif line:
                    log.write(line)
                    log.flush()
                    if line.startswith("DATASET_PROGRESS "):
                        _, completed, total, failures = line.split()
                        print(
                            f"{label} | stocks {completed}/{total} | failures {failures}",
                            flush=True,
                        )
                        reported = monotonic()
                if monotonic() - reported >= 10:
                    print(
                        f"{label} | running | elapsed {int(monotonic() - started)}s",
                        flush=True,
                    )
                    reported = monotonic()
        returncode = process.wait()
    except BaseException:
        # 子进程隔离边界，包含 Ctrl+C，先释放全部工作进程再向调用方传播。
        stop_process(process)
        raise
    finally:
        thread.join(timeout=2)
    print(
        f"{label} | {'completed' if returncode == 0 else 'incomplete'} | elapsed {int(monotonic() - started)}s",
        flush=True,
    )
    return returncode


def run_script(source, stage, env, log_path, label, *, offline=False, parameters=()):
    from stock_datasets.runtime.stages import command

    stage_env = dict(env, DATASET_BUILDER_SRC=str(source))
    return run_process(
        command(stage, stage_env, parameters, offline=offline),
        stage_env,
        log_path,
        label,
    )
