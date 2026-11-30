import argparse
import csv
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


CLEANSED_FIELDS = [
    "post_id",
    "full_id",
    "subreddit",
    "author",
    "created_utc",
    "created_iso",
    "title",
    "selftext",
    "link_flair_text",
    "permalink",
    "url",
    "domain",
    "is_self",
    "is_video",
    "over_18",
    "as_score",
    "as_upvote_ratio",
    "as_num_comments",
    "as_archive_flag",
    "as_flag_reason",
    "exists_on_reddit",
]


def log_msg(stage: str, msg: str) -> None:
    now = datetime.now().strftime("%H:%M:%S")
    print(f"[{now}] [{stage}] {msg}", flush=True)


def sanitize_text(val) -> str:
    if val is None:
        return ""
    return str(val).replace("\x00", "").strip()


def evaluate_archive_status(raw: dict) -> tuple[str, str]:
    reasons = []
    meta = raw.get("_meta") or {}

    removed_by_cat = raw.get("removed_by_category")
    if removed_by_cat:
        reasons.append(f"removed_by_category:{removed_by_cat}")

    removal_type = meta.get("removal_type")
    if removal_type:
        reasons.append(f"meta.removal_type:{removal_type}")

    if meta.get("was_deleted_later") is True:
        reasons.append("meta.was_deleted_later:true")

    if meta.get("was_initially_deleted") is True:
        reasons.append("meta.was_initially_deleted:true")

    edited_title = sanitize_text(meta.get("edited_title")).lower()
    if "removed by" in edited_title or "deleted" in edited_title:
        reasons.append(f"meta.edited_title:{meta.get('edited_title')}")

    selftext = sanitize_text(raw.get("selftext")).lower()
    if selftext in {"[removed]", "[deleted]"}:
        reasons.append(f"selftext:{selftext}")

    author = sanitize_text(raw.get("author")).lower()
    if author in {"[deleted]", "[removed]"}:
        reasons.append(f"author:{author}")

    if raw.get("is_robot_indexable") is False and not reasons:
        reasons.append("is_robot_indexable:false")

    if reasons:
        return "FLAGGED_REMOVED_OR_DELETED", ";".join(reasons)
    return "ACTIVE_IN_ARCHIVE", "none"


def normalize_post_record(raw: dict, default_subreddit: str) -> dict | None:
    raw_id = sanitize_text(raw.get("id"))
    if not raw_id:
        raw_name = sanitize_text(raw.get("name"))
        if raw_name.startswith("t3_"):
            raw_id = raw_name[3:]
    if not raw_id:
        return None

    clean_id = raw_id.replace("t3_", "")
    sub = sanitize_text(raw.get("subreddit")) or default_subreddit

    created_raw = raw.get("created_utc") or raw.get("created") or 0
    try:
        created_utc = int(float(created_raw))
    except (ValueError, TypeError):
        created_utc = 0

    created_iso = (
        datetime.fromtimestamp(created_utc, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if created_utc > 0
        else ""
    )

    permalink = sanitize_text(raw.get("permalink"))
    if permalink and not permalink.startswith("http"):
        permalink = f"https://reddit.com{permalink}"

    archive_flag, flag_reason = evaluate_archive_status(raw)

    return {
        "post_id": clean_id,
        "full_id": f"t3_{clean_id}",
        "subreddit": sub,
        "author": sanitize_text(raw.get("author")) or "[deleted]",
        "created_utc": created_utc,
        "created_iso": created_iso,
        "title": sanitize_text(raw.get("title")),
        "selftext": sanitize_text(raw.get("selftext")),
        "link_flair_text": sanitize_text(raw.get("link_flair_text")),
        "permalink": permalink,
        "url": sanitize_text(raw.get("url")),
        "domain": sanitize_text(raw.get("domain")),
        "is_self": bool(raw.get("is_self", False)),
        "is_video": bool(raw.get("is_video", False)),
        "over_18": bool(raw.get("over_18", False)),
        "as_score": int(raw.get("score") or 0),
        "as_upvote_ratio": float(raw.get("upvote_ratio") or 0.0),
        "as_num_comments": int(raw.get("num_comments") or 0),
        "as_archive_flag": archive_flag,
        "as_flag_reason": flag_reason,
        "exists_on_reddit": "PENDING",
    }


def infer_subreddit_from_filename(file_path: Path) -> str:
    stem = file_path.stem.lower()
    if "indiaspeaks" in stem:
        return "indiaspeaks"
    if "india" in stem:
        return "india"
    cleaned = stem.replace("arcticshift", "").replace("posts", "").strip("_- ")
    return cleaned if cleaned else "unknown"


def cleanse_jsonl_file(input_path: Path, output_dir: Path, subreddit_override: str | None = None) -> dict:
    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    subreddit = (subreddit_override or infer_subreddit_from_filename(input_path)).lower()
    output_dir.mkdir(parents=True, exist_ok=True)

    out_jsonl = output_dir / f"cleansed_{subreddit}_posts.jsonl"
    out_csv = output_dir / f"cleansed_{subreddit}_posts.csv"

    log_msg("CLEANSER", f"Starting stream cleanse for r/{subreddit} <- {input_path.name}")
    start_time = time.time()

    seen_ids: set[str] = set()
    total_lines = 0
    malformed_lines = 0
    duplicate_count = 0
    active_flag_count = 0
    removed_flag_count = 0

    with (
        input_path.open("r", encoding="utf-8", errors="replace") as fin,
        out_jsonl.open("w", encoding="utf-8") as fjsonl,
        out_csv.open("w", encoding="utf-8", newline="") as fcsv,
    ):
        writer = csv.DictWriter(fcsv, fieldnames=CLEANSED_FIELDS, lineterminator="\n")
        writer.writeheader()

        for line in fin:
            line = line.strip()
            if not line:
                continue
            total_lines += 1

            try:
                raw_obj = json.loads(line)
            except json.JSONDecodeError:
                malformed_lines += 1
                continue

            record = normalize_post_record(raw_obj, subreddit)
            if not record:
                malformed_lines += 1
                continue

            pid = record["post_id"]
            if pid in seen_ids:
                duplicate_count += 1
                continue
            seen_ids.add(pid)

            if record["as_archive_flag"] == "ACTIVE_IN_ARCHIVE":
                active_flag_count += 1
            else:
                removed_flag_count += 1

            fjsonl.write(json.dumps(record, ensure_ascii=False) + "\n")
            writer.writerow(record)

            if total_lines % 5000 == 0:
                elapsed = max(0.001, time.time() - start_time)
                speed = int(total_lines / elapsed)
                log_msg(
                    "CLEANSER",
                    f"r/{subreddit} | Scanned: {total_lines:,} | Unique Kept: {len(seen_ids):,} | "
                    f"Dupes: {duplicate_count:,} | Archive-Flagged Dead: {removed_flag_count:,} | "
                    f"Speed: {speed:,} rows/s",
                )

    elapsed_total = max(0.001, time.time() - start_time)
    summary = {
        "subreddit": subreddit,
        "input_file": str(input_path),
        "output_jsonl": str(out_jsonl),
        "output_csv": str(out_csv),
        "total_lines_scanned": total_lines,
        "unique_posts_retained": len(seen_ids),
        "duplicates_removed": duplicate_count,
        "malformed_skipped": malformed_lines,
        "archive_active_count": active_flag_count,
        "archive_flagged_dead_count": removed_flag_count,
        "elapsed_seconds": round(elapsed_total, 2),
    }

    log_msg(
        "CLEANSER",
        f"Completed r/{subreddit} in {summary['elapsed_seconds']}s -> "
        f"Unique Posts: {summary['unique_posts_retained']:,} "
        f"(Active Flag: {active_flag_count:,} | Dead Flag: {removed_flag_count:,} | "
        f"Dupes Dropped: {duplicate_count:,})",
    )
    log_msg("CLEANSER", f"Saved JSONL: {out_jsonl.name} & CSV: {out_csv.name}")
    return summary


def auto_discover_inputs(base_dir: Path) -> list[Path]:
    candidates = []
    explicit_dir = Path(r"C:\Users\LENOVO\OneDrive\Desktop\Kotagiri Sragvi\Projects\P01DA26\ARCTICSHIFT")
    search_dirs = [
        base_dir / "ARCTICSHIFT",
        explicit_dir,
        base_dir,
    ]
    seen_paths: set[Path] = set()
    for d in search_dirs:
        if d.exists() and d.is_dir():
            for p in sorted(d.glob("*.jsonl")):
                resolved = p.resolve()
                if not p.name.startswith("cleansed_") and resolved not in seen_paths:
                    seen_paths.add(resolved)
                    candidates.append(p)
    return candidates


def main():
    base_dir = Path(__file__).resolve().parent
    default_out = base_dir / "ARCTICSHIFT" / "CleanedData"

    parser = argparse.ArgumentParser(description="Cleanse & Deduplicate Arctic Shift Post JSONL Archives")
    parser.add_argument("-i", "--inputs", nargs="+", type=str, help="Path(s) to raw Arctic Shift .jsonl files")
    parser.add_argument("-o", "--output-dir", type=str, default=str(default_out), help="Output directory")
    args = parser.parse_args()

    output_dir = Path(args.output_dir) if Path(args.output_dir).is_absolute() else (base_dir / args.output_dir)

    if args.inputs:
        input_files = [Path(p) if Path(p).is_absolute() else (base_dir / p) for p in args.inputs]
    else:
        input_files = auto_discover_inputs(base_dir)

    if not input_files:
        log_msg("CLEANSER", "❌ No raw .jsonl files found. Pass paths via -i <file1.jsonl> <file2.jsonl>.")
        sys.exit(1)

    for fpath in input_files:
        cleanse_jsonl_file(fpath, output_dir)


if __name__ == "__main__":
    main()