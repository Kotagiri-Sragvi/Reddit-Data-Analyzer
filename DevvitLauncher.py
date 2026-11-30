import json
import os
import platform
import queue
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path


def log_msg(stage: str, msg: str) -> None:
    now = datetime.now().strftime("%H:%M:%S")
    print(f"[{now}] [{stage}] {msg}", flush=True)


def extract_json_after_prefix(line_text: str, prefix: str) -> dict | None:
    try:
        idx = line_text.find(prefix)
        if idx == -1:
            return None
        raw_json = line_text[idx + len(prefix) :].strip()
        start, end = raw_json.find("{"), raw_json.rfind("}")
        if start != -1 and end != -1:
            return json.loads(raw_json[start : end + 1])
    except Exception:
        pass
    return None


class DevvitPlaytestManager:
    def __init__(self, devvit_dir: Path, echo_raw_logs: bool = False):
        self.devvit_dir = devvit_dir
        self.echo_raw_logs = echo_raw_logs
        self.process: subprocess.Popen | None = None
        self.line_queue: queue.Queue[str] = queue.Queue()
        self._reader_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self.is_ready = False

    def _enqueue_stdout(self, pipe) -> None:
        try:
            for line in iter(pipe.readline, ""):
                if self._stop_event.is_set():
                    break
                self.line_queue.put(line)
        except Exception:
            pass

    def start(self, startup_wait_sec: float = 12.0) -> None:
        if self.is_alive():
            log_msg("LAUNCHER", f"Devvit Playtest already running (PID: {self.process.pid}).")
            return

        if not self.devvit_dir.exists():
            raise FileNotFoundError(f"Devvit directory not found: {self.devvit_dir}")

        self._stop_event.clear()
        self.is_ready = False
        self.drain_queue()

        log_msg("LAUNCHER", f"Starting persistent 'npx devvit playtest' in {self.devvit_dir}...")
        self.process = subprocess.Popen(
            "npx devvit playtest",
            cwd=self.devvit_dir,
            shell=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )

        self._reader_thread = threading.Thread(
            target=self._enqueue_stdout, args=(self.process.stdout,), daemon=True
        )
        self._reader_thread.start()

        log_msg("LAUNCHER", f"Subprocess spawned (PID: {self.process.pid}). Waiting for playtest tunnel...")
        deadline = time.time() + startup_wait_sec
        while time.time() < deadline:
            if not self.is_alive():
                raise RuntimeError("Devvit playtest exited unexpectedly during startup.")
            try:
                line = self.line_queue.get(timeout=0.5)
                clean = line.strip()
                if clean and self.echo_raw_logs:
                    print(f"   [devvit] {clean}", flush=True)
                lower = clean.lower()
                if any(k in lower for k in ["playtest", "listening", "uploaded", "ready", "http"]):
                    self.is_ready = True
            except queue.Empty:
                continue

        self.is_ready = True
        log_msg("LAUNCHER", f"Devvit Playtest ONLINE & warm (PID: {self.process.pid}).")

    def is_alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def ensure_running(self) -> None:
        if not self.is_alive():
            log_msg("LAUNCHER", "⚠️ Devvit Playtest process disconnected. Restarting...")
            self.stop()
            self.start(startup_wait_sec=10.0)

    def drain_queue(self) -> None:
        while not self.line_queue.empty():
            try:
                self.line_queue.get_nowait()
            except queue.Empty:
                break

    def collect_batch_stream(
        self, batch_id: str, timeout_sec: float = 45.0
    ) -> tuple[list[dict], list[dict], dict | None, bool]:
        """
        Reads stdout lines from the warm Devvit playtest session until
        'END STREAM HARVEST' for batch_id is observed or timeout_sec expires.
        Returns: (verified_posts, extracted_comments, batch_summary, completed_cleanly)
        """
        verified_posts: list[dict] = []
        extracted_comments: list[dict] = []
        batch_summary: dict | None = None
        end_marker = f"END STREAM HARVEST"
        deadline = time.time() + timeout_sec
        saw_batch_start = False

        while time.time() < deadline:
            if not self.is_alive():
                log_msg("LAUNCHER", "❌ Playtest process died mid-batch!")
                return verified_posts, extracted_comments, batch_summary, False

            try:
                line = self.line_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            clean = line.strip()
            if not clean:
                continue

            if f"[BATCH: {batch_id}]" in clean and "START STREAM HARVEST" in clean:
                saw_batch_start = True

            if "POST_VERIFY_ROW:" in clean:
                rec = extract_json_after_prefix(clean, "POST_VERIFY_ROW:")
                if rec:
                    verified_posts.append(rec)
            elif "COMMENT_ROW:" in clean:
                rec = extract_json_after_prefix(clean, "COMMENT_ROW:")
                if rec:
                    extracted_comments.append(rec)
            elif "BATCH_SUMMARY:" in clean:
                summary = extract_json_after_prefix(clean, "BATCH_SUMMARY:")
                if summary:
                    batch_summary = summary
            elif end_marker in clean:
                if saw_batch_start or (batch_summary and batch_summary.get("batchId") == batch_id) or (batch_id in clean):
                    return verified_posts, extracted_comments, batch_summary, True
            else:
                if self.echo_raw_logs or "⚠️" in clean or "❌" in clean or "⏱️" in clean:
                    print(f"   [devvit] {clean}", flush=True)

        return verified_posts, extracted_comments, batch_summary, False

    def stop(self) -> None:
        self._stop_event.set()
        if not self.process:
            return
        pid = self.process.pid
        log_msg("LAUNCHER", f"Terminating Devvit Playtest process tree (PID: {pid})...")
        try:
            if platform.system() == "Windows":
                subprocess.run(
                    f"taskkill /F /T /PID {pid}",
                    shell=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            else:
                self.process.terminate()
                self.process.wait(timeout=4)
        except Exception:
            pass
        finally:
            self.process = None
            self.is_ready = False
            log_msg("LAUNCHER", "Devvit Playtest stopped cleanly.")


if __name__ == "__main__":
    base_dir = Path(__file__).resolve().parent
    manager = DevvitPlaytestManager(base_dir / "p01am26-flow", echo_raw_logs=True)
    try:
        manager.start()
        log_msg("LAUNCHER", "Running standalone warm playtest monitor. Press Ctrl+C to exit.")
        while True:
            time.sleep(1)
            manager.ensure_running()
    except KeyboardInterrupt:
        manager.stop()
        sys.exit(0)