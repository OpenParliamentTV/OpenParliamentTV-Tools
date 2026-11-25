"""Stage per-speech audio for aeneas alignment (PL).

A speech's ``media.videoFileURI`` is its day's transmission cut to the speech by the stream server. Its audio is fetched as that same cut, so the sentence times aeneas finds are times in the clip a player shows.

The address answers with redirects to a playlist of four video renditions, each with the sound in it. The server also gives out the sound alone, under the name its naming scheme has for the first rendition's audio track (``index-f1-a1.m3u8``); that playlist is what ffmpeg is given, so it fetches nothing but audio segments. Where the server refuses it, the smallest video rendition is taken.

Each speech is its own source (``session_key=None``): no shared download, no slicing. The fetch is paced to ``READRATE`` times playback speed: the segments are two seconds long, and ffmpeg would otherwise pull a sitting's tens of thousands of them within minutes.

The staged clip's measured length is written to ``media.duration``: sentence times are positions in the clip, and both the aligner's bounds check and the platform read them against that length.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin
from urllib.request import Request, urlopen

from optv.shared.audio_prep import (
    SpeechAudio, download_ffmpeg, prepare_per_speech_audio as _prepare,
)
from optv.shared.http import USER_AGENT, PoliteHTTP
from optv.shared.whisper_diff import clip_seconds

logger = logging.getLogger(__name__)

# The aligner's default limit (--align-max-audio-seconds).
MAX_ALIGN_SECONDS = 2400

# Fetch speed as a multiple of playback speed: with segments of 2 s about
# 2.5 segment requests per second.
READRATE = 5

# The first rendition as the server names it: file 1, video track 1, audio track 1.
_FIRST_RENDITION_RE = re.compile(r"^(index-f\d+)-v\d+(-a\d+\.m3u8)$")

_http = PoliteHTTP(polite_delay=0.5, none_on_404=True)


def renditions(master: str) -> list[str]:
    """The rendition playlists a master playlist names, in its order."""
    return [line.strip() for line in master.splitlines() if line.strip() and not line.startswith("#")]


def audio_candidates(master_url: str, master: str) -> list[str]:
    """Where a clip's sound is fetched from, best first: the first rendition's audio track alone, then the last (smallest) rendition, then the master itself."""
    names = renditions(master)
    candidates = []
    m = _FIRST_RENDITION_RE.match(names[0]) if names else None
    if m:
        candidates.append(urljoin(master_url, m.group(1) + m.group(2)))
    if names:
        candidates.append(urljoin(master_url, names[-1]))
    candidates.append(master_url)
    return candidates


def _master(url: str) -> tuple[str, str]:
    """The master playlist behind a clip address, with the address the redirects end at."""
    with urlopen(Request(url, headers={"User-Agent": USER_AGENT}), timeout=60) as response:
        return response.geturl(), response.read().decode("utf-8", errors="replace")


def _extract(speech: dict) -> Optional[SpeechAudio]:
    media = speech.get("media") or {}
    url = media.get("videoFileURI") or ""
    if ".m3u8" not in url:
        return None
    # Nothing to align without text.
    if not any((tc.get("textBody") or []) for tc in speech.get("textContents") or []):
        return None
    duration = media.get("duration")
    if isinstance(duration, (int, float)) and duration > MAX_ALIGN_SECONDS:
        speech.setdefault("debug", {})["alignSkip"] = f"clip-too-long-{int(duration)}s"
        return None
    return SpeechAudio(source_url=url, session_key=None)


def _download(url: str, target: Path, *, required_duration: float = 0.0) -> None:
    # One speech's audio failing must not stop the session: log it and leave the
    # target missing, so the aligner skips this speech.
    try:
        master_url, master = _master(url)
        candidates = audio_candidates(master_url, master)
        source = next((c for c in candidates[:-1] if _http.fetch(c, retry_count=3) is not None), candidates[-1])
        download_ffmpeg(source, target, hls=True, reconnect=True, timeout=3600, readrate=READRATE)
    except Exception as e:  # noqa: BLE001
        logger.warning("Audio for %s could not be staged: %s: %s", target.name, type(e).__name__, e)


def _write_clip_length(speech: dict, target: Path) -> None:
    """Set ``media.duration`` to the length of the staged clip; a clip that could not be staged leaves it as merged."""
    seconds = clip_seconds(target)
    if seconds > 0:
        speech.setdefault("media", {})["duration"] = round(seconds, 2)


def prepare_per_speech_audio(merged_data: list[dict], cachedir: Path,
                             *, force: bool = False) -> tuple[int, int, int]:
    """Ensure each speech with text has its audio ready for ``align_audio``, and its ``media.duration`` set to the clip's length."""
    return _prepare(merged_data, cachedir, force=force,
                    extract=_extract, download_session=_download,
                    on_prepared=_write_clip_length, on_existing=_write_clip_length)
