import argparse
import csv
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from DevvitLauncher import DevvitPlaytestManager


POST_CSV_FIELDS = [
    "post ID",
    "subreddit name",
    "title",
    "body/self-text",
    "author",
    "creation timestamp",
    "created_iso",
    "score/upvotes",
    "number of comments",
    "URL/permalink",
    "exists_on_reddit",
    "as_archive_flag",
    "comment_tree_status",
    "fetched_comment_count",
    "link_flair_text",
]

COMMENT_CSV_FIELDS = [
    "comment ID",
    "parent post ID",
    "parent comment ID",
    "subreddit",
    "comment text",
    "author",
    "timestamp",
    "score/upvotes",
    "depth",
    "is_top_level",
]


def log_msg(stage: str, msg: str) -> None:
    now = datetime.now().strftime("%H:%M:%S")
    print(f"[{now}] [{stage}] {msg}", flush=True)


def sanitize_csv_val(val) -> str:
    if val is None:
        return ""
    return str(val).replace("\x00", "")


def format_eta(seconds: float) -> str:
    if seconds <= 0 or seconds > 99 * 3600:
        return "calculating..."
    mins, sec = divmod(int(seconds), 60)
    hrs, mins = divmod(mins, 60)
    return f"{hrs}h {mins:02d}m {sec:02d}s" if hrs > 0 else f"{mins}m {sec:02d}s"


def atomic_write_json(target_path: Path, payload: dict) -> None:
    tmp_path = target_path.with_suffix(".json.tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp_path, target_path)


def load_checkpoint(cp_path: Path) -> set[str]:
    if not cp_path.exists():
        return set()
    try:
        with cp_path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return set(data.get("completed_post_ids", []))
    except Exception as e:
        log_msg("EXTRACTOR", f"⚠️ Could not read checkpoint {cp_path.name}: {e}. Starting fresh.")
        return set()


def load_cleansed_posts(jsonl_path: Path, limit: int | None = None) -> list[dict]:
    if not jsonl_path.exists():
        raise FileNotFoundError(f"Cleansed JSONL not found: {jsonl_path}")
    records = []
    with jsonl_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            records.append(json.loads(line))
            if limit and len(records) >= limit:
                break
    return records


def write_devvit_config(
    config_path: Path,
    subreddit: str,
    batch_id: str,
    batch_post_ids: list[str],
    max_comments_per_post: int = 2000,
) -> None:
    payload = {
        "targetSubreddit": subreddit,
        "harvestMode": "verify_and_harvest",
        "batchId": batch_id,
        "batchPostIds": [f"t3_{pid}" for pid in batch_post_ids],
        "maxCommentsPerPost": max_comments_per_post,
    }
    with config_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)


def merge_post_row(archive_post: dict, verify_rec: dict | None) -> dict:
    exists_status = verify_rec.get("exists_on_reddit", "NOT_FOUND") if verify_rec else "NOT_FOUND"
    is_live = exists_status == "TRUE"

    title = (
        verify_rec.get("live_title")
        if (is_live and verify_rec.get("live_title"))
        else archive_post.get("title", "")
    )
    body = (
        verify_rec.get("live_body")
        if (is_live and verify_rec.get("live_body") is not None)
        else archive_post.get("selftext", "")
    )
    author = (
        verify_rec.get("live_author")
        if (is_live and verify_rec.get("live_author"))
        else archive_post.get("author", "[deleted]")
    )
    score = (
        verify_rec.get("live_score", 0)
        if is_live
        else archive_post.get("as_score", 0)
    )
    num_comments = (
        verify_rec.get("live_num_comments", 0)
        if is_live
        else archive_post.get("as_num_comments", 0)
    )
    permalink = (
        verify_rec.get("live_permalink")
        if (is_live and verify_rec.get("live_permalink"))
        else archive_post.get("permalink", "")
    )

    return {
        "post ID": sanitize_csv_val(archive_post.get("post_id")),
        "subreddit name": sanitize_csv_val(archive_post.get("subreddit")),
        "title": sanitize_csv_val(title),
        "body/self-text": sanitize_csv_val(body),
        "author": sanitize_csv_val(author),
        "creation timestamp": archive_post.get("created_utc", 0),
        "created_iso": sanitize_csv_val(archive_post.get("created_iso", "")),
        "score/upvotes": score,
        "number of comments": num_comments,
        "URL/permalink": sanitize_csv_val(permalink),
        "exists_on_reddit": sanitize_csv_val(exists_status),
        "as_archive_flag": sanitize_csv_val(archive_post.get("as_archive_flag", "")),
        "comment_tree_status": sanitize_csv_val(
            verify_rec.get("comment_tree_status", "SKIPPED_DEAD") if verify_rec else "SKIPPED_DEAD"
        ),
        "fetched_comment_count": verify_rec.get("fetched_comment_count", 0) if verify_rec else 0,
        "link_flair_text": sanitize_csv_val(archive_post.get("link_flair_text", "")),
    }


def extract_subreddit_history(
    subreddit: str,
    cleansed_jsonl: Path,
    output_dir: Path,
    devvit_dir: Path,
    launcher: DevvitPlaytestManager,
    base_batch_size: int = 15,
    resume: bool = True,
    limit: int | None = None,
) -> dict:
    subreddit = subreddit.lower().strip()
    output_dir.mkdir(parents=True, exist_ok=True)
    config_path = devvit_dir / "src" / "server" / "config.json"

    posts_csv_path = output_dir / f"verified_{subreddit}_posts.csv"
    comments_csv_path = output_dir / f"verified_{subreddit}_comments.csv"
    checkpoint_path = output_dir / f"progress_{subreddit}.json"

    all_posts = load_cleansed_posts(cleansed_jsonl, limit=limit)
    total_posts = len(all_posts)
    archive_map = {p["post_id"]: p for p in all_posts}

    completed_ids = load_checkpoint(checkpoint_path) if resume else set()
    if not resume:
        for p in [posts_csv_path, comments_csv_path, checkpoint_path]:
            if p.exists():
                p.unlink()

    pending_posts = [p for p in all_posts if p["post_id"] not in completed_ids]
    log_msg(
        "EXTRACTOR",
        f"r/{subreddit}: Total Cleansed: {total_posts:,} | Already Completed: {len(completed_ids):,} | "
        f"Remaining Queue: {len(pending_posts):,}",
    )

    if not pending_posts:
        log_msg("EXTRACTOR", f"✅ All posts for r/{subreddit} are already verified and extracted!")
        return {"subreddit": subreddit, "total_processed": len(completed_ids)}

    posts_file_exists = posts_csv_path.exists() and posts_csv_path.stat().st_size > 0
    comments_file_exists = comments_csv_path.exists() and comments_csv_path.stat().st_size > 0

    session_start = time.time()
    session_processed = 0
    session_active = 0
    session_dead = 0
    session_comments = 0

    cursor = 0
    current_batch_size = base_batch_size
    batch_num = 0
    backoff_sec = 2.0
    consecutive_failures = 0

    with (
        posts_csv_path.open("a", encoding="utf-8", newline="") as f_posts,
        comments_csv_path.open("a", encoding="utf-8", newline="") as f_comments,
    ):
        post_writer = csv.DictWriter(f_posts, fieldnames=POST_CSV_FIELDS, lineterminator="\n")
        comment_writer = csv.DictWriter(f_comments, fieldnames=COMMENT_CSV_FIELDS, lineterminator="\n")

        if not posts_file_exists:
            post_writer.writeheader()
            f_posts.flush()
        if not comments_file_exists:
            comment_writer.writeheader()
            f_comments.flush()

        while cursor < len(pending_posts):
            batch_num += 1
            slice_end = min(cursor + current_batch_size, len(pending_posts))
            batch_slice = pending_posts[cursor:slice_end]

            # Shrink batch dynamically if mega-threads (>= 400 comments) appear in this slice
            if any(p.get("as_num_comments", 0) >= 400 for p in batch_slice) and len(batch_slice) > 5:
                slice_end = cursor + 5
                batch_slice = pending_posts[cursor:slice_end]

            batch_ids = [p["post_id"] for p in batch_slice]
            batch_id_tag = f"{subreddit}_b{batch_num}_{int(time.time())}"
            est_total_batches = batch_num + max(0, (len(pending_posts) - slice_end) // max(1, current_batch_size))

            log_msg(
                "EXTRACTOR",
                f"[Batch {batch_num}/{est_total_batches}] Dispatching {len(batch_ids)} posts "
                f"(t3_{batch_ids[0]} .. t3_{batch_ids[-1]}) to Devvit...",
            )

            launcher.ensure_running()
            launcher.drain_queue()
            write_devvit_config(config_path, subreddit, batch_id_tag, batch_ids)

            verified_rows, comment_rows, summary, clean_done = launcher.collect_batch_stream(
                batch_id=batch_id_tag, timeout_sec=45.0
            )

            if not verified_rows and not clean_done:
                consecutive_failures += 1
                log_msg(
                    "EXTRACTOR",
                    f"⚠️ No response for batch {batch_id_tag} (Attempt {consecutive_failures}/3). "
                    f"Backing off {backoff_sec:.0f}s...",
                )
                time.sleep(backoff_sec)
                backoff_sec = min(30.0, backoff_sec * 2)
                current_batch_size = max(5, current_batch_size // 2)

                if consecutive_failures >= 5:
                    log_msg("EXTRACTOR", "🔄 3 consecutive timeouts — forcing Devvit Playtest tunnel restart...")
                    launcher.stop()
                    time.sleep(3.0)
                    launcher.start(startup_wait_sec=12.0)
                    consecutive_failures = 0
                    backoff_sec = 2.0
                continue

            consecutive_failures = 0

            backoff_sec = 2.0
            verified_by_id = {v["post_id"]: v for v in verified_rows if "post_id" in v}

            # If watchdog stopped early, only advance cursor for IDs actually processed
            actually_processed_ids = (
                summary.get("processedIds", list(verified_by_id.keys()))
                if summary
                else list(verified_by_id.keys())
            )
            if not actually_processed_ids:
                actually_processed_ids = batch_ids

            batch_active = 0
            batch_dead = 0
            for pid in actually_processed_ids:
                if pid in completed_ids:
                    continue
                arch = archive_map.get(pid)
                if not arch:
                    continue
                vrec = verified_by_id.get(pid)
                merged = merge_post_row(arch, vrec)
                post_writer.writerow(merged)
                completed_ids.add(pid)
                session_processed += 1

                if merged["exists_on_reddit"] == "TRUE":
                    batch_active += 1
                    session_active += 1
                else:
                    batch_dead += 1
                    session_dead += 1

            for crow in comment_rows:
                clean_c = {k: sanitize_csv_val(crow.get(k, "")) for k in COMMENT_CSV_FIELDS}
                comment_writer.writerow(clean_c)
                session_comments += 1

            f_posts.flush()
            f_comments.flush()

            # Advance cursor past contiguous completed posts
            while cursor < len(pending_posts) and pending_posts[cursor]["post_id"] in completed_ids:
                cursor += 1

            # Restore batch size gradually if watchdog didn't cut the batch short
            if len(actually_processed_ids) == len(batch_ids) and current_batch_size < base_batch_size:
                current_batch_size = min(base_batch_size, current_batch_size + 2)

            atomic_write_json(
                checkpoint_path,
                {
                    "subreddit": subreddit,
                    "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "total_posts": total_posts,
                    "completed_count": len(completed_ids),
                    "completed_post_ids": sorted(completed_ids),
                },
            )

            elapsed = max(0.1, time.time() - session_start)
            posts_per_min = (session_processed / elapsed) * 60.0
            remaining_count = total_posts - len(completed_ids)
            eta_sec = (remaining_count / max(0.01, session_processed / elapsed)) if session_processed > 0 else 0
            pct = (len(completed_ids) / max(1, total_posts)) * 100.0

            log_msg(
                "EXTRACTOR",
                f"[Batch {batch_num}] Verified: {len(actually_processed_ids)} "
                f"(Live: {batch_active} | Dead/Removed: {batch_dead} | Comments: +{len(comment_rows)}) | "
                f"Progress: {len(completed_ids):,}/{total_posts:,} ({pct:.2f}%) | "
                f"Rate: {posts_per_min:.1f} posts/min | ETA: {format_eta(eta_sec)}",
            )

    log_msg(
        "EXTRACTOR",
        f"🎉 Finished r/{subreddit}! Session Verified: {session_processed:,} "
        f"(Live: {session_active:,} | Dead: {session_dead:,} | Total Comments: {session_comments:,})",
    )
    return {
        "subreddit": subreddit,
        "total_completed": len(completed_ids),
        "session_active": session_active,
        "session_dead": session_dead,
        "session_comments": session_comments,
        "posts_csv": str(posts_csv_path),
        "comments_csv": str(comments_csv_path),
    }


def main():
    parser = argparse.ArgumentParser(description="Cross-Check Cleansed Posts & Harvest Full Comment Trees via Devvit")
    parser.add_argument("-s", "--subreddit", type=str, required=True, help="Target subreddit (e.g., indiaspeaks, india)")
    parser.add_argument("-b", "--batch-size", type=int, default=15, help="Posts per Devvit batch (default: 15)")
    parser.add_argument("--limit", type=int, default=None, help="Optional cap on number of posts to process")
    parser.add_argument("--reset-checkpoint", action="store_true", help="Ignore prior checkpoint and start from post 1")
    parser.add_argument("--echo-devvit", action="store_true", help="Print raw Devvit CLI output lines")
    args = parser.parse_args()

    base_dir = Path(__file__).resolve().parent
    output_dir = base_dir / "ARCTICSHIFT" / "CleanedData"
    devvit_dir = base_dir / "p01am26-flow"
    sub = args.subreddit.lower().strip().replace("r/", "")
    cleansed_jsonl = output_dir / f"cleansed_{sub}_posts.jsonl"

    launcher = DevvitPlaytestManager(devvit_dir, echo_raw_logs=args.echo_devvit)
    try:
        launcher.start()
        extract_subreddit_history(
            subreddit=sub,
            cleansed_jsonl=cleansed_jsonl,
            output_dir=output_dir,
            devvit_dir=devvit_dir,
            launcher=launcher,
            base_batch_size=args.batch_size,
            resume=not args.reset_checkpoint,
            limit=args.limit,
        )
    except KeyboardInterrupt:
        log_msg("EXTRACTOR", "🛑 Interrupted by user (Ctrl+C). Checkpoint safely saved on disk.")
    finally:
        launcher.stop()


if __name__ == "__main__":
    main()