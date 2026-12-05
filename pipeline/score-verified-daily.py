"""逐日规则评分的命令行入口。"""
import os
from score_daily import score_database

if __name__ == "__main__":
    score_database(os.environ.get("DATASET_SCORE_DB"))
