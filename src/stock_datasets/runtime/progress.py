"""英文构建交付摘要。"""

from stock_datasets.snapshots.layout import DATABASE


def show_result(work, manifest):
    print(f"Dataset: {manifest['dataset_id']}", flush=True)
    print(
        f"Version: {manifest['version']} | Type: {manifest['kind']} | Status: {manifest['status']}",
        flush=True,
    )
    print(
        f"Stocks: {len(manifest['settings']['symbols'])} | Observations: {manifest['observation_rows']} | Gaps: {manifest['gap_count']}",
        flush=True,
    )
    print(f"Database: {work / DATABASE}\nDataset directory: {work}", flush=True)
    if manifest.get("training_rows_by_horizon"):
        print(
            f"Eligible samples by horizon: {manifest['training_rows_by_horizon']}",
            flush=True,
        )
