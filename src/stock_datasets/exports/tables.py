"""固定版本的数据查询与宽表列选择。"""


def wide_query(db, kind):
    if kind == "prices":
        return (
            "SELECT p.*,s.name,s.listed_on,s.delisted_on FROM price_observations p "
            "LEFT JOIN securities s USING(code) ORDER BY p.code,p.day"
        )
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema")}
    columns = {row[1] for row in db.execute("PRAGMA table_info(observation_facts)")}
    extra = [
        f"f.{name}"
        for name in (
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
            "tradestatus",
            "sw_code",
            "sw_name",
            "financial_status",
            "dividend_status",
        )
        if name in columns
    ]
    joins = ["LEFT JOIN observation_facts f USING(code,day)"]
    if "daily_point_in_time_eligibility" in tables:
        extra.append("p.point_in_time_status")
        joins.append("LEFT JOIN daily_point_in_time_eligibility p USING(code,day)")
    if {"interface_financial_days", "interface_financial_snapshots"} <= tables:
        joins.extend(
            (
                "LEFT JOIN interface_financial_days fd USING(code,day)",
                "LEFT JOIN interface_financial_snapshots fs ON fs.id=fd.snapshot_id",
            )
        )
        fields = (
            "fiscal_quarter",
            "revenue",
            "net_profit",
            "deducted_net_profit",
            "total_assets",
            "total_equity",
            "operating_cash_flow",
            "operating_cash_flow_per_share",
            "basic_eps",
            "roe",
            "gross_margin",
            "report_currency",
            "amount_unit",
            "period_basis",
        )
        extra.extend(
            f"json_extract(fs.payload,'$.financial_data[0].{field}') AS financial_{field}"
            for field in fields
        )
    horizons = sorted(
        int(row[1][4:])
        for row in db.execute("PRAGMA table_info(daily_model_eligibility)")
        if row[1].startswith("end_") and row[1][4:].isdigit()
    )
    for horizon in horizons:
        name = f"label_{horizon}"
        joins.append(
            f"LEFT JOIN label_maturity {name} ON {name}.day=m.day AND {name}.horizon={horizon}"
        )
        extra.append(f"""CASE WHEN {name}.status='pending_maturity' THEN 'pending_maturity'
            WHEN m.next_open IS NULL THEN 'next_open_unavailable'
            WHEN m.end_{horizon} IS NULL THEN coalesce({name}.status,'window_end_unavailable')
            WHEN m.return_{horizon} IS NULL THEN 'window_close_unavailable'
            ELSE 'available' END AS label_status_{horizon}""")
    additions = ", " + ", ".join(extra) if extra else ""
    return f"SELECT m.*{additions} FROM daily_model_eligibility m {' '.join(joins)} ORDER BY m.code,m.day"


def table_query(db, name, kind):
    if name == "daily":
        return wide_query(db, kind)
    tables = {
        row[0]
        for row in db.execute(
            "SELECT name FROM sqlite_schema WHERE type IN ('table','view')"
        )
    }
    if name not in tables or name.startswith("sqlite_"):
        raise ValueError(
            f"Unknown export table: {name}. Available tables: {', '.join(sorted(tables))}"
        )
    quoted = '"' + name.replace('"', '""') + '"'
    columns = [row[1] for row in db.execute(f"PRAGMA table_info({quoted})")]
    order = [
        column
        for column in ("code", "day", "horizon", "period", "id")
        if column in columns
    ]
    if not order:
        order = columns
    ordering = ",".join('"' + value.replace('"', '""') + '"' for value in order)
    return f"SELECT * FROM {quoted} ORDER BY {ordering}"
