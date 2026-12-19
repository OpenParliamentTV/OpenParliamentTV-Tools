"""Audio staging of optv/shared/align.py: complete downloads only, no unplayable media, verified cache hits.

A download is written to ``<clip>.part`` and only renamed when complete; a
stalled one is given up after ``DOWNLOAD_TIMEOUT``. A downloaded file that is
not playable media (the Bundestag CDN serves 429-byte stub MP3s for some
clips) is not kept, so staging falls back to the video. With ``verify_cache``
a cached clip that is unreadable or not as long as declared (cut off, a stub,
a neighbour's clip after the speech indexes shifted) is staged again.
"""

from __future__ import annotations

import http.server
import threading
import time

import pytest

from optv.shared import align


def _speech(duration=250.0, coarse=False):
    speech = {
        "electoralPeriod": {"number": 20}, "session": {"number": 73}, "speechIndex": 22,
        "media": {"duration": duration,
                  "audioFileURI": "https://cdn.example/7548858_mp3_128kb.mp3",
                  "videoFileURI": "https://cdn.example/7548858_h264.mp4"},
        "debug": {"coarseTiming": True} if coarse else {},
    }
    return speech


@pytest.fixture
def server():
    """A local HTTP server: /ok answers 5 bytes, /short announces 10 and sends 5, /stall sends nothing."""
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/missing":
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", "10" if self.path in ("/short", "/stall") else "5")
            self.end_headers()
            if self.path == "/stall":
                time.sleep(3)
                return
            self.wfile.write(b"hello")

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


def test_download_is_renamed_only_when_complete(server, tmp_path):
    target = tmp_path / "clip.mp3"
    align._download(f"{server}/ok", target)
    assert target.read_bytes() == b"hello"
    assert not (tmp_path / "clip.mp3.part").exists()


@pytest.mark.parametrize("path", ["/short", "/stall", "/missing"])
def test_failed_download_leaves_no_file(server, tmp_path, monkeypatch, path):
    monkeypatch.setattr(align, "DOWNLOAD_TIMEOUT", 1)
    target = tmp_path / "clip.mp3"
    with pytest.raises(Exception):
        align._download(f"{server}{path}", target)
    assert list(tmp_path.iterdir()) == []


def test_unplayable_download_is_not_kept(tmp_path, monkeypatch):
    monkeypatch.setattr(align, "_download", lambda url, target: target.write_bytes(b"ID3stub"))
    monkeypatch.setattr(align, "_probe_duration_seconds", lambda media: None)
    speech = _speech()
    assert align.mediafile(speech, tmp_path) is None
    assert not align.cachedfile(speech, "mp3", tmp_path).exists()


def test_playable_download_is_kept(tmp_path, monkeypatch):
    monkeypatch.setattr(align, "_download", lambda url, target: target.write_bytes(b"audio"))
    monkeypatch.setattr(align, "_probe_duration_seconds", lambda media: 250.0)
    speech = _speech()
    assert align.mediafile(speech, tmp_path) == align.cachedfile(speech, "mp3", tmp_path)


def test_stub_mp3_falls_back_to_the_video(tmp_path, monkeypatch):
    downloads = []

    def fake_download(url, target):
        downloads.append(target.suffix)
        target.write_bytes(b"ID3stub" if target.suffix == ".mp3" else b"video")

    def fake_convert(video, audio, track=None):
        audio.write_bytes(b"audio from video")
        return True

    monkeypatch.setattr(align, "_download", fake_download)
    monkeypatch.setattr(align, "_probe_duration_seconds",
                        lambda media: None if media.read_bytes() == b"ID3stub" else 250.0)
    monkeypatch.setattr(align, "convert_video_to_audio", fake_convert)
    speech = _speech()
    staged = align.stage_audio(speech, tmp_path, [None])
    media, from_cache = staged[None]
    assert downloads == [".mp3", ".mp4"]
    assert media.read_bytes() == b"audio from video" and not from_cache


def _cache(tmp_path, speech, content=b"cached"):
    clip = align.cachedfile(speech, "mp3", tmp_path)
    clip.write_bytes(content)
    return clip


def _restage(monkeypatch):
    """Downloads record their call and write a fresh clip of the declared length."""
    calls = []

    def fake_mediafile(speech, cachedir, mediatype="audio"):
        calls.append(mediatype)
        path = align.cachedfile(speech, "mp3" if mediatype == "audio" else "mp4", cachedir)
        path.write_bytes(b"fresh")
        return path

    monkeypatch.setattr(align, "mediafile", fake_mediafile)
    return calls


@pytest.mark.parametrize("probed", [None, 90.0, 280.0])
def test_verified_cache_drops_a_wrong_clip_and_stages_again(tmp_path, monkeypatch, probed):
    speech = _speech(duration=250.0)
    _cache(tmp_path, speech)
    monkeypatch.setattr(align, "_probe_duration_seconds", lambda media: probed)
    calls = _restage(monkeypatch)
    media, from_cache = align.stage_audio(speech, tmp_path, [None], verify_cache=True)[None]
    assert calls == ["audio"]
    assert media.read_bytes() == b"fresh" and not from_cache


@pytest.mark.parametrize("probed", [249.984, 251.5, 253.0])
def test_verified_cache_keeps_a_clip_of_the_declared_length(tmp_path, monkeypatch, probed):
    speech = _speech(duration=250.0)
    clip = _cache(tmp_path, speech)
    monkeypatch.setattr(align, "_probe_duration_seconds", lambda media: probed)
    calls = _restage(monkeypatch)
    assert align.stage_audio(speech, tmp_path, [None], verify_cache=True)[None] == (clip, True)
    assert calls == []


def test_coarse_duration_is_only_checked_for_readability(tmp_path, monkeypatch):
    speech = _speech(duration=240.0, coarse=True)
    clip = _cache(tmp_path, speech)
    monkeypatch.setattr(align, "_probe_duration_seconds", lambda media: 200.0)
    calls = _restage(monkeypatch)
    assert align.stage_audio(speech, tmp_path, [None], verify_cache=True)[None] == (clip, True)
    assert calls == []


def test_without_verify_cache_a_cached_clip_is_used_unprobed(tmp_path, monkeypatch):
    speech = _speech()
    clip = _cache(tmp_path, speech)

    def no_probe(media):
        raise AssertionError("must not probe")

    monkeypatch.setattr(align, "_probe_duration_seconds", no_probe)
    assert align.stage_audio(speech, tmp_path, [None])[None] == (clip, True)


def test_de_align_hook_verifies_the_cache(tmp_path, monkeypatch):
    import importlib
    from types import SimpleNamespace
    workflow = importlib.import_module("optv.parliaments.DE.workflow")
    common = importlib.import_module("optv.parliaments.DE.common")
    seen = {}
    monkeypatch.setattr(workflow, "align_audiofile", lambda *a, **k: seen.update(k))
    args = SimpleNamespace(lang="deu", cache_dir=tmp_path, align_timeout=10, align_max_audio_seconds=100)
    workflow._align(common.Config(tmp_path), "21115", args)
    assert seen.get("verify_cache") is True


def _fresh_short_mp3(monkeypatch, video_header_duration):
    """A fresh MP3 of 72 s for a speech declared at 250 s; the video's header says ``video_header_duration``."""
    downloads = []

    def fake_download(url, target):
        downloads.append(target.suffix)
        target.write_bytes(b"short mp3" if target.suffix == ".mp3" else b"video")

    durations = {b"short mp3": 72.0, b"video": video_header_duration, b"audio from video": video_header_duration}

    def fake_convert(video, audio, track=None):
        audio.write_bytes(b"audio from video")
        return True

    monkeypatch.setattr(align, "_download", fake_download)
    monkeypatch.setattr(align, "_probe_duration_seconds", lambda media: durations[media.read_bytes()])
    monkeypatch.setattr(align, "_probe_url_duration", lambda url: video_header_duration)
    monkeypatch.setattr(align, "convert_video_to_audio", fake_convert)
    return downloads


def test_short_mp3_is_replaced_by_the_audio_of_a_complete_video(tmp_path, monkeypatch):
    downloads = _fresh_short_mp3(monkeypatch, video_header_duration=251.0)
    speech = _speech(duration=250.0)
    media, from_cache = align.stage_audio(speech, tmp_path, [None], verify_cache=True)[None]
    assert downloads == [".mp3", ".mp4"]
    assert media == align.cachedfile(speech, "mp3", tmp_path)
    assert media.read_bytes() == b"audio from video" and not from_cache
    assert sorted(p.name for p in (tmp_path / "audio").iterdir()) == [media.name]


def test_short_mp3_stays_when_the_video_is_not_complete_either(tmp_path, monkeypatch):
    downloads = _fresh_short_mp3(monkeypatch, video_header_duration=72.0)
    speech = _speech(duration=250.0)
    media, _ = align.stage_audio(speech, tmp_path, [None], verify_cache=True)[None]
    assert downloads == [".mp3"]  # the video's header was enough to rule it out
    assert media.read_bytes() == b"short mp3"


def test_short_mp3_is_kept_without_verify_cache(tmp_path, monkeypatch):
    downloads = _fresh_short_mp3(monkeypatch, video_header_duration=251.0)
    media, _ = align.stage_audio(_speech(duration=250.0), tmp_path, [None])[None]
    assert downloads == [".mp3"] and media.read_bytes() == b"short mp3"


def test_timed_out_conversion_leaves_no_partial_audio(tmp_path, monkeypatch):
    import subprocess

    def fake_run(cmd, **kwargs):
        open(cmd[-1], "wb").write(b"partial")
        raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout"))

    monkeypatch.setattr(align.subprocess, "run", fake_run)
    audio = tmp_path / "clip.mp3"
    assert align.convert_video_to_audio(tmp_path / "clip.mp4", audio) is False
    assert not audio.exists()
