"""统一观察范围，成员身份仍由成分区间决定。"""


def observation_scope(settings, alias=""):
    if settings.get("tracking_scope") == "full":
        return "1"
    prefix = f"{alias}." if alias else ""
    return f"{prefix}can_open_position"
