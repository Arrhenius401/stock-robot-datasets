"""在逐日构建进程中禁用 Python 网络访问。"""

import runpy
import sys


def prohibit_network(event, _arguments):
    if event in {
        "socket.connect",
        "socket.getaddrinfo",
        "socket.gethostbyname",
        "socket.sendto",
    }:
        raise RuntimeError(f"离线构建禁止访问网络：{event}")


if __name__ == "__main__":
    sys.addaudithook(prohibit_network)
    sys.argv = sys.argv[1:]
    runpy.run_path(sys.argv[0], run_name="__main__")
