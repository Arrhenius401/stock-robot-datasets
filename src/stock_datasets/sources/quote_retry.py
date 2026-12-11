"""BaoStock 单区间查询的有限重连。"""

from collections.abc import Callable
from socket import socket
from time import sleep
from typing import TypeVar

T = TypeVar("T")


class RetryableQuoteError(RuntimeError):
    """源端连接或会话失效，可以重连重试。"""


class EofAwareSocket(socket):
    """把远端关闭转换成错误，避免 SDK 反复读取空响应。"""

    def recv(self, bufsize, flags=0):
        data = super().recv(bufsize, flags)
        if not data:
            raise ConnectionResetError("BaoStock 连接已关闭")
        return data


def query_with_retry(
    query: Callable[[], T], reconnect: Callable[[], None], *, pause=sleep
) -> T:
    for attempt in range(3):
        try:
            if attempt:
                reconnect()
            return query()
        except (OSError, RetryableQuoteError):
            if attempt == 2:
                raise
            pause(attempt + 1)
    raise AssertionError("行情请求重试次数异常")
