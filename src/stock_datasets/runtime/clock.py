"""沪深市场使用的日期。"""

from datetime import datetime
from zoneinfo import ZoneInfo


def market_day():
    return datetime.now(ZoneInfo("Asia/Shanghai")).date()


def now():
    return datetime.now().astimezone().isoformat()
