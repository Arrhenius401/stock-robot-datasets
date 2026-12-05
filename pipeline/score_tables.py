"""空结果、单进程和分片评分使用相同的 SQLite 表结构。"""


def create_score_tables(db):
    db.execute("""CREATE TABLE IF NOT EXISTS verified_daily_scores (
        code TEXT, day TEXT, financial REAL, technical REAL, valuation REAL, final REAL, signal TEXT,
        fingerprint TEXT NOT NULL, reason TEXT, PRIMARY KEY(code,day)) WITHOUT ROWID""")
    db.execute("""CREATE TABLE IF NOT EXISTS verified_daily_dividend_yields (
        code TEXT, day TEXT, dividend_yield REAL, PRIMARY KEY(code,day)) WITHOUT ROWID""")
    db.execute("""CREATE TABLE IF NOT EXISTS verified_daily_score_inputs (
        code TEXT, day TEXT, input_sha TEXT NOT NULL, PRIMARY KEY(code,day)) WITHOUT ROWID""")
