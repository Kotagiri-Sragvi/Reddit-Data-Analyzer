import csv
import json
import shutil
from pathlib import Path

CLEANED_DIR = Path(r"C:\Users\LENOVO\OneDrive\Desktop\Kotagiri Sragvi\Projects\P01DA26\ARCTICSHIFT\CleanedData")

def queue_partial_retries(sub_lower: str, min_missing_gap: int = 10):
    posts_csv = CLEANED_DIR / f"verified_{sub_lower}_posts.csv"
    comments_csv = CLEANED_DIR / f"verified_{sub_lower}_comments.csv"
    progress_json = CLEANED_DIR / f"progress_{sub_lower}.json"

    if not posts_csv.exists() or not progress_json.exists():
        print(f"❌ Missing files for r/{sub_lower}")
        return

    # 1. Backup existing files before modifying
    for f in (posts_csv, comments_csv, progress_json):
        if f.exists():
            shutil.copy2(f, f.with_suffix(f.suffix + ".bak"))

    # 2. Identify live PARTIAL_CAPPED posts worth retrying
    retry_ids = set()
    kept_post_rows = []
    with open(posts_csv, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        post_headers = reader.fieldnames
        for row in reader:
            pid = row["post ID"].strip()
            is_live = row.get("exists_on_reddit", "").upper() == "TRUE"
            status = row.get("comment_tree_status", "").upper()
            expected = int(float(row.get("number of comments") or 0))
            fetched = int(float(row.get("fetched_comment_count") or 0))
            gap = expected - fetched

            # Retry if 500-error wiped all comments (fetched == 0 & expected > 0) OR large gap
            if is_live and status == "PARTIAL_CAPPED" and ((fetched == 0 and expected > 0) or gap >= min_missing_gap):
                retry_ids.add(pid)
            else:
                kept_post_rows.append(row)

    print(f"🔍 r/{sub_lower}: Found {len(retry_ids)} live PARTIAL_CAPPED posts to retry.")
    if not retry_ids:
        return

    # 3. Rewrite posts CSV without the retry IDs (prevents duplicate rows)
    with open(posts_csv, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=post_headers)
        writer.writeheader()
        writer.writerows(kept_post_rows)

    # 4. Rewrite comments CSV without stale comments from those retry IDs
    if comments_csv.exists():
        kept_comment_rows = []
        with open(comments_csv, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            comment_headers = reader.fieldnames
            for row in reader:
                if row["parent post ID"].strip() not in retry_ids:
                    kept_comment_rows.append(row)
        with open(comments_csv, "w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=comment_headers)
            writer.writeheader()
            writer.writerows(kept_comment_rows)

    # 5. Remove retry IDs from progress checkpoint
    with open(progress_json, "r", encoding="utf-8") as f:
        prog = json.load(f)

    before_count = len(prog.get("completed_post_ids", []))
    prog["completed_post_ids"] = [
        pid for pid in prog.get("completed_post_ids", []) if pid not in retry_ids
    ]
    prog["completed_count"] = len(prog["completed_post_ids"])

    with open(progress_json, "w", encoding="utf-8") as f:
        json.dump(prog, f, indent=2)

    print(f"✅ Removed {before_count - prog['completed_count']} IDs from checkpoint (.bak backups saved).")

if __name__ == "__main__":
    queue_partial_retries("indiaspeaks", min_missing_gap=10)
    # queue_partial_retries("india", min_missing_gap=10)