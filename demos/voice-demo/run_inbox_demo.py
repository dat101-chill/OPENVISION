"""Run the Voice HUD and an isolated Rust inbox with disposable demo data."""

import argparse
import datetime as dt
import os
from pathlib import Path
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from review_http_smoke import BIN, now, server
from review_runtime_smoke import Lab, build, goal, submit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8766)
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--open", action="store_true")
    args = parser.parse_args()
    if not all((BIN / f"{name}.exe").is_file() for name in ("vision-backend", "worker_loop")):
        parser.error("Build the existing backend first with backend\\dev.ps1 review-smoke")

    with tempfile.TemporaryDirectory(prefix="vision-voice-inbox-") as folder:
        lab = Lab(Path(folder), {"runtime": "stub", "steps": []})
        connection = {}

        def allow_inbox(port, owner):
            connection.update(port=str(port), owner=owner)

        try:
            with server(lab.env, lab.report["steps"], on_ready=allow_inbox) as request:
                deadline = now() + dt.timedelta(minutes=5)
                submit(request,
                       goal("submit", "Bản nộp hội đồng.", ["installer"], "installer", deadline),
                       build("installer", 43, "failed"),
                       goal("other", "Một mục tiêu khác.", ["docs"], "docs", deadline),
                       build("docs", 20, "failed"))
                lab.run("worker_loop", "--seconds", "1")
                cmd = [sys.executable, "-B", str(ROOT / "core" / "voice_hud.py"),
                       "--port", str(args.port), "--inbox-port", connection["port"], "--submission-goal", "submit"]
                if args.open:
                    cmd.append("--open")
                if args.profile:
                    cmd.extend(["--profile", str(args.profile)])
                env = dict(lab.env, VISION_HUD_INBOX_TOKEN=connection["owner"])
                return subprocess.run(cmd, cwd=ROOT, env=env, check=False).returncode
        except KeyboardInterrupt:
            return 0


if __name__ == "__main__":
    raise SystemExit(main())
