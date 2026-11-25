"""Stage per-speech audio for aeneas alignment (DK).

A speech's ``media.videoFileURI`` is a time range of the meeting's recording (``…mp4#t=start,end``), and ``media.audioFileURI`` the same range of the recording's MP3 rendition. That MP3 is as long as the video and counts from the same start, so it is fetched once per meeting, with one request, and the speeches are cut from it. A recording without an MP3 rendition has its audio taken from the MP4, which transfers the whole video file once.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from optv.shared.audio_prep import (
    SpeechAudio, download_ffmpeg, fragment_speech_audio, prepare_per_speech_audio as _prepare,
    slice_reencode,
)


def _extract(speech: dict) -> Optional[SpeechAudio]:
    """The speech's time range, to be cut from the recording's audio."""
    spec = fragment_speech_audio(speech)
    if spec is None:
        return None
    media = speech.get("media") or {}
    audio = (media.get("audioFileURI") or "").split("#", 1)[0]
    return SpeechAudio(source_url=audio or spec.source_url, start=spec.start, duration=spec.duration,
                       session_key=media.get("originMediaID") or spec.session_key)


def _download(url: str, target: Path, *, required_duration: float = 0.0) -> None:
    download_ffmpeg(url, target, required_duration=required_duration, hls=False,
                    reconnect=True, timeout=14400)


def prepare_per_speech_audio(merged_data: list[dict], cachedir: Path,
                             *, force: bool = False) -> tuple[int, int, int]:
    """Ensure each speech with text has its audio ready for ``align_audio``."""
    return _prepare(merged_data, cachedir, force=force,
                    extract=_extract, download_session=_download,
                    slice_fn=slice_reencode, two_pass=True)
