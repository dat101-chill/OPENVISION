"""Local microphone lab for the VISION HUD. Store only an opt-in voice embedding."""

import argparse
import base64
import binascii
import hashlib
import json
import os
import re
import tempfile
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import numpy as np
import sherpa_onnx
from faster_whisper.vad import VadOptions, get_speech_timestamps

from voice_pilot import ROOT, load_zipformer, zipformer_text
from voice_inbox import VoiceInbox, is_submission_command


SAMPLE_RATE = 16000
MAX_PCM_BYTES = 6 * SAMPLE_RATE * 2
MAX_ENROLL_BYTES = 4 * MAX_PCM_BYTES + 1024
MODEL = ROOT / "models" / "wespeaker" / "wespeaker_en_voxceleb_resnet34.onnx"
MODEL_SHA256 = "6928c40c3b5c695352998c261cb6f2250c4e52a991e324c0f63c2e10fe7c31f8"
WAKE_PHRASE = "Xin chào trợ lý"
WAKE = re.compile(r"^\s*xin\s+chào\s+trợ\s+lý\b[\s,.!?]*", re.IGNORECASE)
THRESHOLD = 0.55
FOLLOW_UP_SECONDS = 12
WAKE_SPEECH_SECONDS = .65
COMMAND_SPEECH_SECONDS = .8
HUD = ROOT / "demos" / "voice-demo"
STATIC = {
    "/": ("hud.html", "text/html; charset=utf-8"),
    "/voice-live.js": ("voice-live.js", "text/javascript; charset=utf-8"),
    "/voice-worklet.js": ("voice-worklet.js", "text/javascript; charset=utf-8"),
}


def unit(vector, size):
    vector = np.asarray(vector, dtype=np.float32)
    if vector.shape != (size,) or not np.isfinite(vector).all():
        raise ValueError("Invalid speaker embedding")
    norm = np.linalg.norm(vector)
    if not np.isfinite(norm) or norm <= 0:
        raise ValueError("Invalid speaker embedding norm")
    return vector / norm


def speech_from_pcm(raw, minimum):
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_PCM_BYTES or len(raw) % 2:
        raise ValueError("Đoạn ghi âm không hợp lệ.")
    audio = np.frombuffer(raw, dtype="<i2").astype(np.float32) / 32768
    spans = get_speech_timestamps(audio, VadOptions(min_silence_duration_ms=250, speech_pad_ms=0))
    if sum(span["end"] - span["start"] for span in spans) < round(minimum * SAMPLE_RATE):
        raise ValueError("Chưa đủ tiếng nói để kiểm tra. Hãy nói một câu dài hơn.")
    return audio[spans[0]["start"]:spans[-1]["end"]]


class VoiceHUD:
    def __init__(self, profile, inbox=None):
        with MODEL.open("rb") as model_file:
            if hashlib.file_digest(model_file, "sha256").hexdigest() != MODEL_SHA256:
                raise ValueError("Sai checksum model nhận dạng giọng.")
        config = sherpa_onnx.SpeakerEmbeddingExtractorConfig(model=str(MODEL), num_threads=2)
        if not config.validate():
            raise ValueError("Không đọc được model nhận dạng giọng.")
        self.speaker = sherpa_onnx.SpeakerEmbeddingExtractor(config)
        self.asr = load_zipformer(num_threads=2)
        self.profile = profile
        self.inbox = inbox
        self.owner = None
        self.window = None
        if profile.is_file():
            saved = json.loads(profile.read_text(encoding="utf-8"))
            if saved["model"] != MODEL_SHA256:
                raise ValueError("Mẫu giọng thuộc phiên bản model khác.")
            self.owner = unit(saved["embedding"], self.speaker.dim)

    def embedding(self, audio):
        stream = self.speaker.create_stream()
        stream.accept_waveform(SAMPLE_RATE, audio)
        stream.input_finished()
        if not self.speaker.is_ready(stream):
            raise ValueError("Đoạn nói quá ngắn để kiểm tra giọng.")
        return unit(self.speaker.compute(stream), self.speaker.dim)

    def enroll(self, encoded):
        if not isinstance(encoded, list) or len(encoded) != 3:
            raise ValueError("Cần đúng ba mẫu giọng.")
        if self.owner is not None:
            raise ValueError("Hãy xóa mẫu giọng hiện tại trước khi đăng ký lại.")
        try:
            clips = [base64.b64decode(clip, validate=True) for clip in encoded]
        except (binascii.Error, ValueError, TypeError) as error:
            raise ValueError("Mẫu giọng không hợp lệ.") from error
        vectors = [self.embedding(speech_from_pcm(clip, 1.5)) for clip in clips]
        if min(vectors[i] @ vectors[j] for i, j in ((0, 1), (0, 2), (1, 2))) < THRESHOLD:
            raise ValueError("Ba mẫu giọng chưa khớp nhau. Hãy thu lại ở nơi yên tĩnh.")
        owner = unit(np.mean(vectors, axis=0), self.speaker.dim)
        self.profile.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.profile.parent,
                                         prefix="voice-", delete=False) as handle:
            temp = Path(handle.name)
            try:
                json.dump({"model": MODEL_SHA256, "embedding": owner.tolist()}, handle)
            except BaseException:
                handle.close()
                temp.unlink(missing_ok=True)
                raise
        try:
            temp.replace(self.profile)
        finally:
            temp.unlink(missing_ok=True)
        self.owner = owner
        self.window = None

    def forget(self):
        self.profile.unlink(missing_ok=True)
        self.owner = None
        self.window = None

    def utterance(self, raw, session):
        if self.owner is None:
            return {"outcome": "no_profile"}
        follow_up = self.window is not None and self.window[0] == session and time.monotonic() < self.window[1]
        try:
            audio = speech_from_pcm(raw, COMMAND_SPEECH_SECONDS if follow_up else WAKE_SPEECH_SECONDS)
        except ValueError:
            return {"outcome": "short"} if follow_up else {"outcome": "ignored"}
        text = zipformer_text(self.asr, audio)
        wake = WAKE.match(text)
        if not wake and not follow_up:
            return {"outcome": "ignored"}
        if self.embedding(audio) @ self.owner < THRESHOLD:
            return {"outcome": "speaker_mismatch"}
        command = text[wake.end():].strip() if wake else text
        if not command and wake:
            self.window = (session, time.monotonic() + FOLLOW_UP_SECONDS)
            return {"outcome": "awake", "seconds": FOLLOW_UP_SECONDS}
        if not command or len(command) > 400:
            return {"outcome": "unclear"}
        self.window = None
        result = {"outcome": "accepted", "transcript": command}
        if is_submission_command(command):
            result["inbox"] = self.inbox.open_submission() if self.inbox else {"status": "not_configured"}
        return result


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(5)

    def log_message(self, *_):
        pass

    def send_body(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Permissions-Policy", "microphone=(self), camera=()")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Connection", "close")
        self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self' 'unsafe-inline'; "
                         "style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; form-action 'none'")
        self.end_headers()
        self.wfile.write(body)

    def reply(self, status, **data):
        self.send_body(status, "application/json; charset=utf-8", json.dumps(data, ensure_ascii=False).encode())

    @property
    def host(self):
        return f"127.0.0.1:{self.server.server_port}"

    def do_GET(self):
        if self.headers.get_all("Host") != [self.host]:
            return self.reply(403, error="Chỉ cho phép địa chỉ local của HUD.")
        if self.path == "/api/profile":
            return self.reply(200, enrolled=self.server.hud.owner is not None, wake=WAKE_PHRASE,
                              inbox=self.server.hud.inbox is not None)
        if self.path in STATIC:
            filename, content_type = STATIC[self.path]
            return self.send_body(200, content_type, (HUD / filename).read_bytes())
        return self.reply(404, error="Không tìm thấy.")

    def read_body(self, limit, content_type):
        if self.headers.get_all("Content-Type") != [content_type] or self.headers.get("Transfer-Encoding"):
            raise ValueError("Định dạng dữ liệu không hợp lệ.")
        sizes = self.headers.get_all("Content-Length", [])
        if len(sizes) != 1 or not re.fullmatch(r"[0-9]{1,7}", sizes[0]) or not 0 < int(sizes[0]) <= limit:
            raise ValueError("Dữ liệu giọng nói vượt giới hạn.")
        body = self.rfile.read(int(sizes[0]))
        if len(body) != int(sizes[0]):
            raise ValueError("Dữ liệu giọng nói chưa đầy đủ.")
        return body

    def do_POST(self):
        if (self.headers.get_all("Host") != [self.host]
                or self.headers.get_all("Origin") != [f"http://{self.host}"]):
            return self.reply(403, error="Yêu cầu phải đến từ trang HUD local.")
        hud = self.server.hud
        try:
            if self.path == "/api/enroll":
                data = json.loads(self.read_body(MAX_ENROLL_BYTES, "application/json"))
                if not isinstance(data, list):
                    raise ValueError("Mẫu giọng không hợp lệ.")
                hud.enroll(data)
                return self.reply(200, enrolled=True)
            if self.path == "/api/forget":
                if self.read_body(4, "application/json") != b"{}":
                    raise ValueError("Yêu cầu xóa không hợp lệ.")
                hud.forget()
                return self.reply(200, enrolled=False)
            if self.path == "/api/utterance":
                session = self.headers.get("X-Vision-Session", "")
                if not re.fullmatch(r"[0-9a-f]{32}", session):
                    raise ValueError("Phiên mic không hợp lệ.")
                raw = self.read_body(MAX_PCM_BYTES, "application/octet-stream")
                return self.reply(200, **hud.utterance(raw, session))
            return self.reply(404, error="Không tìm thấy.")
        except (ValueError, TypeError) as error:
            return self.reply(400, error=str(error))
        except (OSError, RuntimeError):
            return self.reply(503, error="Không xử lý được giọng nói. Hãy kiểm tra runtime local.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    default_dir = Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "VISION" / "VoiceHUD"
    parser.add_argument("--profile", type=Path, default=default_dir / "owner.json")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--open", action="store_true", help="Open the HUD in the default browser")
    parser.add_argument("--inbox-port", type=int, help="Port of the authorized Rust loopback API")
    parser.add_argument("--inbox-project", default="P1")
    parser.add_argument("--submission-goal", help="Goal ID bound to the voice command for bản nộp")
    args = parser.parse_args()
    inbox = None
    if args.inbox_port is not None or args.submission_goal:
        token = os.environ.get("VISION_HUD_INBOX_TOKEN", "")
        if args.inbox_port is None or not args.submission_goal:
            parser.error("Voice Inbox requires --inbox-port, --submission-goal and VISION_HUD_INBOX_TOKEN")
        try:
            inbox = VoiceInbox(args.inbox_port, token, args.inbox_project, args.submission_goal)
        except ValueError as error:
            parser.error(str(error))
    with HTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.hud = VoiceHUD(args.profile, inbox)
        url = f"http://127.0.0.1:{server.server_port}/"
        print(f"VISION Voice HUD: {url}", flush=True)
        if args.open:
            webbrowser.open(url)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
