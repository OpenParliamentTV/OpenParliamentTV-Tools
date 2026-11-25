"""Turn the Kaltura records of a DK meeting into ``original/media/{session}-media.json``.

One record per meeting: its recording. The recording is one file from before the meeting opens to after it closes, in several renditions. The record names the moment the recording starts (the creation time of the Kaltura video entry, which is the start time the Folketing's own player counts from), the MP4 rendition the speeches are addressed in, and the MP3 rendition the alignment takes its audio from. The merger turns each speech's clock times into a time range of the recording.

Run on its own: ``python -m optv.parliaments.DK.parsers.media2json <data_dir> --session 20261-007``.
"""

import argparse
import datetime
import json
import logging
import re
from pathlib import Path
from typing import Optional

from optv.shared.cli import load_config, setup_logging
from optv.shared.meta import now_iso

from ..common import in_scope, parse_session_key
from ..scraper.fetch import COPENHAGEN, KALTURA_PARTNER

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

# A rendition of an entry by its parameter id. Kaltura redirects to the file.
RENDITION_URL = ("https://cdnapisec.kaltura.com/p/{partner}/sp/0/playManifest/entryId/{entry}"
                 "/flavorParamIds/{params}/format/url/protocol/https/a.{ext}")
WEBTV_PAGE = "https://www.ft.dk/aktuelt/webtv/video/{samling}/salen/{number}.aspx"

# Kaltura status of a rendition that can be served.
_READY = 2
# The MP4 rendition speeches are addressed in is the largest one up to this height.
MAX_VIDEO_HEIGHT = 720


def _ready(recording: dict, ext: str) -> list[dict]:
    return [f for f in recording.get("flavors") or [] if f.get("fileExt") == ext and f.get("status") == _READY]


def video_rendition(recording: dict) -> Optional[dict]:
    """The MP4 rendition to play: a transcoded one, the largest up to ``MAX_VIDEO_HEIGHT`` and of those the one with the lowest bitrate; the uploaded original only when there is no other."""
    mp4 = _ready(recording, "mp4")
    transcoded = [f for f in mp4 if not f.get("isOriginal")]
    fitting = [f for f in transcoded if 0 < (f.get("height") or 0) <= MAX_VIDEO_HEIGHT]
    candidates = fitting or transcoded or mp4
    if not candidates:
        return None
    return min(candidates, key=lambda f: (-(f.get("height") or 0), f.get("bitrate") or 0, f.get("id") or ""))


def audio_rendition(recording: dict) -> Optional[dict]:
    """The MP3 rendition of the recording, when it has one."""
    mp3 = _ready(recording, "mp3")
    return min(mp3, key=lambda f: f.get("id") or "") if mp3 else None


def rendition_url(entry_id: str, rendition: dict) -> str:
    return RENDITION_URL.format(partner=KALTURA_PARTNER, entry=entry_id,
                                params=rendition["flavorParamsId"], ext=rendition["fileExt"])


def recording_record(recording: dict, session: str) -> Optional[dict]:
    """The media record of a meeting, ``None`` when its recording has no MP4 rendition."""
    video = recording["videoEntry"]
    rendition = video_rendition(recording)
    if rendition is None:
        return None
    start = datetime.datetime.fromtimestamp(int(video["createdAt"]), COPENHAGEN)
    seconds = (video.get("msDuration") or 0) / 1000 or float(video.get("duration") or 0)
    samling, number = parse_session_key(session)
    record = {
        "id": video["id"],
        "description": video.get("description"),
        "dateStart": start.isoformat(timespec="seconds"),
        "dateEnd": (start + datetime.timedelta(seconds=seconds)).isoformat(timespec="seconds"),
        "duration": round(seconds, 3),
        "video": rendition_url(video["id"], rendition),
        "videoHeight": rendition.get("height"),
        "sourcePage": WEBTV_PAGE.format(samling=samling, number=number),
    }
    audio = audio_rendition(recording)
    if audio is not None:
        record["audio"] = rendition_url(video["id"], audio)
    return record


def parse_recording(raw: dict, session: str) -> dict:
    """The media document of one meeting from the scraper's recording file."""
    record = recording_record(raw, session)
    if record is None:
        logger.warning(f"[{session}] the recording {raw['videoEntry'].get('id')} has no MP4 rendition")
    elif "audio" not in record:
        logger.info(f"[{session}] the recording has no MP3 rendition; alignment takes the audio from the MP4")
    return {
        "meta": {"session": session, "processing": {"parse_media": now_iso()}},
        "data": [record] if record else [],
    }


def parse_session(config, session: str) -> Path:
    raw = json.loads(config.raw_recording(session).read_text(encoding="utf-8"))
    doc = parse_recording(raw, session)
    out = config.file(session, "media", create=True)
    out.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info(f"[{session}] recording {raw['videoEntry'].get('id')}")
    return out


def parse_media(config, args) -> None:
    """Parse the recording file of every session in scope whose parsed file is missing or older."""
    for session in config.sessions():
        raw = config.raw_recording(session)
        out = config.file(session, "media")
        if not in_scope(args, session) or not raw.exists():
            continue
        if out.exists() and out.stat().st_mtime >= raw.stat().st_mtime and not getattr(args, "force", False):
            continue
        parse_session(config, session)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", type=Path)
    parser.add_argument("--session", action="append", default=[], help="session key, e.g. 20261-007 (repeatable); default: all")
    parser.add_argument("--force", action="store_true", help="parse again what is already parsed")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    setup_logging(args.debug)
    args.limit_to_period = False
    args.limit_session = "^(" + "|".join(re.escape(s) for s in args.session) + ")$" if args.session else ""
    parse_media(load_config(PARLIAMENT_ID, args.data_dir), args)


if __name__ == "__main__":
    main()
