import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

from ArcticShiftDataCleanser import auto_discover_inputs, cleanse_jsonl_file
from DevvitLauncher import DevvitPlaytestManager
from ExtractPrevYear import extract_subreddit_history


def log_banner(title: str) -> None:
    now = datetime.now().strftime("%H:%M:%S")
    bar = "=" * 72
    print(f"\n{bar}\n[{now}] {title}\n{bar}", flush=True)


def resolve_raw_files(base_dir: Path, indiaspeaks_arg: str | None, india_arg: str | None, target_sub: str | None) -> list[tuple[str, Path]]:
    jobs: list[tuple[str, Path]] = []

    if indiaspeaks_arg:
        p = Path(indiaspeaks_arg) if Path(indiaspeaks_arg).is_absolute() else (base_dir / indiaspeaks_arg)
        jobs.append(("indiaspeaks", p))
    if india_arg:
        p = Path(india_arg) if Path(india_arg).is_absolute() else (base_dir / india_arg)
        jobs.append(("india", p))

    if not jobs:
        discovered = auto_discover_inputs(base_dir)
        for fpath in discovered:
            fname = fpath.name.lower()
            if "indiaspeaks" in fname:
                jobs.append(("indiaspeaks", fpath))
            elif "india" in fname:
                jobs.append(("india", fpath))

    # Order indiaspeaks first (smaller file), then india
    order_rank = {"indiaspeaks": 0, "india": 1}
    jobs.sort(key=lambda item: order_rank.get(item[0], 99))

    if target_sub:
        clean_target = target_sub.lower().strip().replace("r/", "")
        jobs = [(sub, path) for sub, path in jobs if sub == clean_target]

    return jobs


def main():
    parser = argparse.ArgumentParser(description="End-to-End Unattended Arctic Shift + Devvit Historical Extractor")
    parser.add_argument("--sub", type=str, default=None, help="Run only one subreddit ('indiaspeaks' or 'india')")
    parser.add_argument("--indiaspeaks-file", type=str, default=None, help="Path to r/indiaspeaks Arctic Shift .jsonl")
    parser.add_argument("--india-file", type=str, default=None, help="Path to r/india Arctic Shift .jsonl")
    parser.add_argument("-b", "--batch-size", type=int, default=15, help="Posts per Devvit batch (default: 15)")
    parser.add_argument("--limit", type=int, default=None, help="Optional max posts per subreddit (for smoke testing)")
    parser.add_argument("--clean-only", action="store_true", help="Only run Stage 1 (ArcticShiftDataCleanser) and exit")
    parser.add_argument("--skip-clean", action="store_true", help="Skip Stage 1 and use existing cleansed_*.jsonl files")
    parser.add_argument("--reset-checkpoint", action="store_true", help="Clear existing progress_*.json before extraction")
    parser.add_argument("--echo-devvit", action="store_true", help="Stream raw Devvit CLI logs to terminal")
    args = parser.parse_args()

    base_dir = Path(__file__).resolve().parent
    output_dir = base_dir / "ARCTICSHIFT" / "CleanedData"
    devvit_dir = base_dir / "p01am26-flow"
    output_dir.mkdir(parents=True, exist_ok=True)

    pipeline_start = time.time()
    jobs = resolve_raw_files(base_dir, args.indiaspeaks_file, args.india_file, args.sub)

    if not jobs and not args.skip_clean:
        print("❌ Could not find raw Arctic Shift .jsonl files in workspace. Supply --indiaspeaks-file / --india-file.", flush=True)
        sys.exit(1)

    if not jobs and args.skip_clean:
        subs = [args.sub.lower().replace("r/", "")] if args.sub else ["indiaspeaks", "india"]
        jobs = [(s, output_dir / f"cleansed_{s}_posts.jsonl") for s in subs]

    # =========================================================================
    # STAGE 1: LOCAL CLEANSING & DEDUPLICATION
    # =========================================================================
    cleansed_map: dict[str, Path] = {}
    if not args.skip_clean:
        log_banner(f"STAGE 1/4: CLEANSING & TAGGING RAW ARCHIVES ({len(jobs)} SUBREDDIT(S))")
        for sub, raw_path in jobs:
            summary = cleanse_jsonl_file(raw_path, output_dir, subreddit_override=sub)
            cleansed_map[sub] = Path(summary["output_jsonl"])
    else:
        log_banner("STAGE 1/4: SKIPPED (--skip-clean enabled)")
        for sub, _ in jobs:
            cleansed_map[sub] = output_dir / f"cleansed_{sub}_posts.jsonl"

    if args.clean_only:
        log_banner("✅ --clean-only COMPLETE. Exiting before Devvit launch.")
        sys.exit(0)

    # =========================================================================
    # STAGE 2: START PERSISTENT DEVVIT PLAYTEST ENVIRONMENT
    # =========================================================================
    log_banner("STAGE 2/4: INITIALIZING PERSISTENT DEVVIT PLAYTEST TUNNEL")
    launcher = DevvitPlaytestManager(devvit_dir, echo_raw_logs=args.echo_devvit)
    final_reports = []

    try:
        launcher.start(startup_wait_sec=12.0)

        # =====================================================================
        # STAGE 3: SEQUENTIAL LIVE CROSS-CHECK & COMMENT TREE EXTRACTION
        # =====================================================================
        for idx, (sub, _) in enumerate(jobs, start=1):
            log_banner(f"STAGE 3/4 [TARGET {idx}/{len(jobs)}]: LIVE VERIFICATION & COMMENT TREES -> r/{sub}")
            c_jsonl = cleansed_map[sub]
            report = extract_subreddit_history(
                subreddit=sub,
                cleansed_jsonl=c_jsonl,
                output_dir=output_dir,
                devvit_dir=devvit_dir,
                launcher=launcher,
                base_batch_size=args.batch_size,
                resume=not args.reset_checkpoint,
                limit=args.limit,
            )
            final_reports.append(report)

    except KeyboardInterrupt:
        print("\n🛑 Master pipeline interrupted via Ctrl+C. Saving state and shutting down...", flush=True)
    finally:
        # =====================================================================
        # STAGE 4: CLEAN SHUTDOWN & FINAL SUMMARY
        # =====================================================================
        log_banner("STAGE 4/4: SHUTTING DOWN DEVVIT & FINAL REPORT")
        launcher.stop()

        total_elapsed = round(time.time() - pipeline_start, 2)
        for rep in final_reports:
            completed_val = rep.get("total_completed") or rep.get("completed_count") or rep.get("already_completed", 0)
            print(
                f"📊 r/{rep.get('subreddit', 'unknown')}: Completed={completed_val:,} | "
                f"Session Live={rep.get('session_active', 0):,} | "
                f"Session Dead={rep.get('session_dead', 0):,} | "
                f"Comments={rep.get('session_comments', 0):,}\n"
                f"   -> Posts CSV:    {rep.get('posts_csv', 'N/A')}\n"
                f"   -> Comments CSV: {rep.get('comments_csv', 'N/A')}",
                flush=True,
            )
        print(f"⏱️ Total Wall-Clock Runtime: {total_elapsed}s", flush=True)


if __name__ == "__main__":
    main()