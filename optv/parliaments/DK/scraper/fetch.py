"""Fetch the originals of DK: the transcript of a meeting and the Kaltura records of its recording.

Per meeting three files are written:

- ``original/proceedings/{session}-referat.xml``: the transcript XML from the Folketing's open data FTP server.
- ``original/proceedings/{session}-referat.json``: the transcript's line in the server's directory listing and its status (preliminary or final). The line tells a later run whether the file was replaced.
- ``original/media/{session}-kaltura.json``: the meeting's item in the podcast feed *Møder fra salen* and the Kaltura records of the recording that item refers to: the video entry with its creation time, which is the moment the recording starts, and its renditions.

Which meetings: the ones named with ``--session`` (repeatable), otherwise every meeting of the period that has a transcript. ``--limit-session`` confines either selection before anything is fetched for a meeting. Without both, a run fetches every meeting of the period that is missing or whose transcript was replaced.

Requests: one directory listing per samling, one file per transcript that is new or replaced, and for each recording still missing three Kaltura calls, plus one for the podcast feed and one for the Kaltura session per run. A meeting whose stored transcript is final and whose recording is stored is complete; named with ``--session`` it costs no request. ``--force`` fetches it again.

The Folketing revises a preliminary transcript several times before it is final. A meeting whose transcript was replaced by a different one is listed in ``cache/dk-transcript-upgrades.txt``; the workflow re-runs the listed meetings with rebuild semantics (``rebuild_queue``), because the publish guard refuses a changed text otherwise.

The podcast feed holds about the last two years. A meeting that is not in it gets no recording file and is not processed.

Run on its own: ``python -m optv.parliaments.DK.scraper.fetch <data_dir> --session 20261-007``.
"""

import argparse
import datetime
import email.utils
import json
import logging
import re
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Optional
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from optv.parliaments import load_manifest
from optv.shared.cli import load_config, setup_logging
from optv.shared.http import PoliteHTTP

from ..common import in_scope, parse_session_key, samlinger, session_key

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

FTP_ROOT = "ftp://oda.ft.dk/ODAXML/Referat/samling"
FEED = "https://mobiltv.ft.dk/feed/Salen"
KALTURA_API = "https://cdnapisec.kaltura.com/api_v3/service"
KALTURA_PARTNER = 2158211
# Meetings whose transcript was replaced by a different one, for the workflow's rebuild pass.
UPGRADES_FILE = "dk-transcript-upgrades.txt"

COPENHAGEN = ZoneInfo("Europe/Copenhagen")

PRELIMINARY = "preliminary"
FINAL = "final"

# Kaltura status of an entry or a rendition that is ready to be served.
_READY = 2

_TRANSCRIPT_FILE_RE = re.compile(r"(\d{5})_M(\d+)_helemoedet\.xml\s*$")
_MEETING_NUMBER_RE = re.compile(r"Møde (?:nr\. (\d+) i salen|i salen nr\. (\d+))", re.I)
_ENTRY_ID_RE = re.compile(r"/entryId/([^/]+)/")
_ITUNES = "{http://www.itunes.com/dtds/podcast-1.0.dtd}"

# What is kept of a Kaltura record: what identifies, times and describes the
# recording. The records also name the accounts that created them.
_ENTRY_FIELDS = ("id", "name", "description", "referenceId", "rootEntryId", "mediaType", "status",
                 "createdAt", "updatedAt", "duration", "msDuration", "categories", "tags",
                 "flavorParamsIds", "replacementStatus")
_FLAVOR_FIELDS = ("id", "flavorParamsId", "fileExt", "containerFormat", "videoCodecId", "width", "height",
                  "bitrate", "size", "isOriginal", "status", "tags")


class _Source:
    """One host, with its request spacing and a count of the requests sent."""

    def __init__(self, name: str, retry_count: int):
        self.name = name
        self.retry_count = retry_count
        self.requests = 0
        self._http = PoliteHTTP(polite_delay=1.0)

    def get(self, url: str, *, retry_count: Optional[int] = None) -> bytes:
        self.requests += 1
        logger.debug(f"GET {url}")
        return self._http.fetch(url, retry_count=retry_count or self.retry_count)

    def get_json(self, url: str):
        return json.loads(self.get(url).decode("utf-8-sig"))


# --------------------------------------------------------------------------- #
# Transcripts
# --------------------------------------------------------------------------- #

def parse_listing(listing: str) -> dict[str, str]:
    """The transcripts in a samling's directory listing: session key → the file's line, which changes when the file is replaced."""
    files = {}
    for line in listing.splitlines():
        m = _TRANSCRIPT_FILE_RE.search(line)
        if m:
            files[session_key(m.group(1), int(m.group(2)))] = " ".join(line.split())
    return files


def list_samling(source: _Source, samling: str) -> dict[str, str]:
    """The transcripts of a samling on the server, empty when it has no directory yet."""
    try:
        listing = source.get(f"{FTP_ROOT}/{samling}/", retry_count=min(source.retry_count, 3))
    except RuntimeError as e:
        logger.warning(f"samling {samling}: no directory listing ({e})")
        return {}
    return parse_listing(listing.decode("utf-8", errors="replace"))


def transcript_url(session: str) -> str:
    samling, number = parse_session_key(session)
    return f"{FTP_ROOT}/{samling}/{samling}_M{number}_helemoedet.xml"


def meeting_info(xml: bytes) -> dict:
    """What a transcript says about its meeting: samling, number, scheduled start and whether the text is preliminary or final."""
    root = ET.fromstring(xml)
    meta = root.find("MetaMeeting")
    if meta is None:
        raise ValueError("the transcript has no MetaMeeting element")
    return {
        "samling": (meta.findtext("ParliamentarySession") or "").strip(),
        "number": int((meta.findtext("MeetingNumber") or "0").strip()),
        "date": (meta.findtext("DateOfSitting") or "").strip(),
        # A preliminary transcript carries a mark on its root; proofreading removes it.
        "status": PRELIMINARY if root.get("edixistatus") else FINAL,
    }


def _stored_info(config, session: str) -> Optional[dict]:
    path = config.raw_transcript_info(session)
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _complete(config, session: str) -> bool:
    return config.raw_transcript(session).exists() and config.raw_recording(session).exists()


def queue_transcript_upgrade(config, session: str) -> None:
    """List a meeting whose transcript was replaced in the upgrade queue, once."""
    queue = config.dir("cache", create=True) / UPGRADES_FILE
    queued = set(queue.read_text().split()) if queue.exists() else set()
    if session not in queued:
        with queue.open("a") as f:
            f.write(f"{session}\n")


# --------------------------------------------------------------------------- #
# Recordings
# --------------------------------------------------------------------------- #

def feed_items(xml: bytes) -> list[dict]:
    """The items of the podcast feed: one per recording, with the meeting number its description names."""
    items = []
    for item in ET.fromstring(xml).iter("item"):
        title = (item.findtext("title") or "").strip()
        description = (item.findtext("description") or "").strip()
        heading = description.splitlines()[0].strip() if description else ""
        enclosure = item.find("enclosure")
        entry = _ENTRY_ID_RE.search(enclosure.get("url") or "") if enclosure is not None else None
        try:
            published = email.utils.parsedate_to_datetime(item.findtext("pubDate") or "")
        except (TypeError, ValueError):
            published = None
        if entry is None or published is None:
            continue
        number = _MEETING_NUMBER_RE.search(heading)
        items.append({
            "title": title,
            "heading": heading,
            "published": published.astimezone(COPENHAGEN).replace(tzinfo=None).isoformat(timespec="seconds"),
            "number": int(number.group(1) or number.group(2)) if number else None,
            "signLanguage": "tegnsprog" in f"{title} {heading}".lower(),
            "audioEntryId": entry.group(1),
            "duration": (item.findtext(f"{_ITUNES}duration") or "").strip(),
        })
    return items


def find_feed_item(items: list[dict], date: str, number: int) -> Optional[dict]:
    """The feed item of the meeting that starts at ``date`` (local time) with ``number``.

    The feed lists the recording with sign-language interpretation of some meetings as a second item; that one is not the meeting's recording. An item whose description names no meeting number is taken when it is the only one starting at the meeting's time.
    """
    plain = [i for i in items if not i["signLanguage"] and i["title"].lower().startswith("møde i salen")
             and i["published"][:10] == date[:10]]
    numbered = [i for i in plain if i["number"] == number]
    if numbered:
        return numbered[0]
    unnumbered = [i for i in plain if i["number"] is None and i["published"][:16] == date[:16]]
    return unnumbered[0] if len(unnumbered) == 1 else None


class Kaltura:
    """Calls to the Kaltura API with an anonymous widget session, opened on first use."""

    def __init__(self, source: _Source):
        self.source = source
        self._ks: Optional[str] = None

    def call(self, service: str, action: str, **params: str):
        if self._ks is None:
            session = self.source.get_json(
                f"{KALTURA_API}/session/action/startWidgetSession?widgetId=_{KALTURA_PARTNER}&format=1")
            self._ks = session["ks"]
        query = urlencode({**params, "ks": self._ks, "format": 1})
        result = self.source.get_json(f"{KALTURA_API}/{service}/action/{action}?{query}")
        if isinstance(result, dict) and result.get("objectType") == "KalturaAPIException":
            raise RuntimeError(f"Kaltura {service}.{action}: {result.get('code')} {result.get('message')}")
        return result


def _pick(record: dict, fields: tuple) -> dict:
    return {name: record[name] for name in fields if name in record}


def fetch_recording(kaltura: Kaltura, item: dict) -> dict:
    """The Kaltura records of the recording a feed item refers to.

    The item's audio is an entry of its own, cut for the podcast; its ``referenceId`` names the meeting's video entry.
    """
    audio = kaltura.call("baseEntry", "get", entryId=item["audioEntryId"])
    video_id = audio.get("referenceId")
    if not video_id:
        raise RuntimeError(f"audio entry {item['audioEntryId']} names no video entry")
    video = kaltura.call("baseEntry", "get", entryId=video_id)
    flavors = kaltura.call("flavorAsset", "list", **{"filter[entryIdEqual]": video_id})
    return {
        "feedItem": item,
        "audioEntry": _pick(audio, _ENTRY_FIELDS),
        "videoEntry": _pick(video, _ENTRY_FIELDS),
        "flavors": [_pick(f, _FLAVOR_FIELDS) for f in flavors.get("objects") or []],
    }


def recording_ready(recording: dict) -> bool:
    """Whether the video entry and at least one MP4 rendition of it can be served."""
    video = recording.get("videoEntry") or {}
    return video.get("status") == _READY and any(
        f.get("fileExt") == "mp4" and f.get("status") == _READY for f in recording.get("flavors") or [])


class _Feed:
    """The podcast feed, fetched once per run when a recording has to be looked up."""

    def __init__(self, source: _Source):
        self.source = source
        self._items: Optional[list[dict]] = None

    def items(self) -> list[dict]:
        if self._items is None:
            self._items = feed_items(self.source.get(FEED))
        return self._items


# --------------------------------------------------------------------------- #
# One meeting, one run
# --------------------------------------------------------------------------- #

def _write_json(path: Path, doc: dict) -> None:
    path.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")


def fetch_meeting(config, session: str, listing_line: str, ftp: _Source, feed: _Feed, kaltura: Kaltura,
                  *, force: bool = False) -> bool:
    """Fetch what is missing or replaced for one meeting. Returns whether anything was written."""
    for directory in ("proceedings", "media"):
        config.dir(directory, create=True)
    stored = _stored_info(config, session)
    transcript = config.raw_transcript(session)
    current = bool(stored) and stored.get("listing") == listing_line and transcript.exists()
    written = False

    info = stored
    if force or not current:
        xml = ftp.get(transcript_url(session))
        info = meeting_info(xml)
        if session_key(info["samling"], info["number"]) != session:
            logger.warning(f"[{session}] the transcript is of meeting {info['number']} of samling {info['samling']}, skipped")
            return False
        replaced = transcript.exists() and transcript.read_bytes() != xml
        if replaced or not transcript.exists():
            transcript.write_bytes(xml)
            written = True
        # Written last: it is the marker that the transcript on disk is this version.
        info = {"session": session, "listing": listing_line, **info}
        _write_json(config.raw_transcript_info(session), info)
        if written:
            logger.info(f"[{session}] fetched the {info['status']} transcript ({len(xml)} bytes)")
        if replaced:
            queue_transcript_upgrade(config, session)
            logger.info(f"[{session}] the transcript replaces an earlier version, queued in {UPGRADES_FILE} for a rebuild")

    if force or not config.raw_recording(session).exists():
        item = find_feed_item(feed.items(), info["date"], info["number"])
        if item is None:
            logger.warning(f"[{session}] no recording of the meeting of {info['date']} in the podcast feed")
            return written
        recording = fetch_recording(kaltura, item)
        if not recording_ready(recording):
            logger.info(f"[{session}] the recording {recording['videoEntry'].get('id')} is not ready yet, skipped")
            return written
        _write_json(config.raw_recording(session), {"session": session, **recording})
        logger.info(f"[{session}] recording {recording['videoEntry']['id']}, "
                    f"{len(recording['flavors'])} renditions")
        written = True
    return written


def _current_samling_year(today: datetime.date) -> int:
    """The year the running samling started in; a samling opens on the first Tuesday of October."""
    return today.year if today.month >= 10 else today.year - 1


def fetch_originals(config, args) -> None:
    if args.period is None:
        args.period = max(load_manifest(PARLIAMENT_ID)["periods"])
    retry_count = getattr(args, "retry_count", None) or 10
    force = bool(getattr(args, "force", False))
    ftp = _Source("open data FTP server", retry_count)
    feed_source = _Source("podcast feed", retry_count)
    kaltura_source = _Source("Kaltura API", retry_count)
    feed, kaltura = _Feed(feed_source), Kaltura(kaltura_source)

    def settled(session: str) -> bool:
        stored = _stored_info(config, session)
        return not force and bool(stored) and stored.get("status") == FINAL and _complete(config, session)

    named = list(getattr(args, "dk_session", None) or [])
    wanted: dict[str, list[str]] = {}          # samling -> session keys
    if named:
        for session in named:
            try:
                samling, _ = parse_session_key(session)
            except ValueError as e:
                logger.error(str(e))
                continue
            if not in_scope(args, session):
                logger.info(f"[{session}] outside period {args.period} or --limit-session, skipped")
            elif settled(session):
                logger.debug(f"[{session}] final transcript and recording already fetched")
            else:
                wanted.setdefault(samling, []).append(session)
    else:
        today = datetime.date.today()
        for samling in samlinger(args.period, _current_samling_year(today)):
            wanted[samling] = []

    written = total = 0
    for samling in sorted(wanted):
        listing = list_samling(ftp, samling)
        sessions = wanted[samling] or [s for s in sorted(listing) if in_scope(args, s) and not settled(s)]
        for session in sessions:
            if session not in listing:
                logger.warning(f"[{session}] the open data server lists no transcript of this meeting")
                continue
            total += 1
            written += fetch_meeting(config, session, listing[session], ftp, feed, kaltura, force=force)
    logger.info(f"DK fetch: {written} of {total} meeting(s) written; {ftp.requests} request(s) to the {ftp.name}, "
                f"{feed_source.requests} to the {feed_source.name}, {kaltura_source.requests} to the {kaltura_source.name}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", type=Path)
    parser.add_argument("--period", type=int, default=None)
    parser.add_argument("--session", dest="dk_session", action="append", default=[],
                        help="session key to fetch, e.g. 20261-007 (repeatable)")
    parser.add_argument("--limit-session", default="", help="regex of the session keys to fetch")
    parser.add_argument("--force", action="store_true", help="fetch again what is already there")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    setup_logging(args.debug)
    fetch_originals(load_config(PARLIAMENT_ID, args.data_dir), args)


if __name__ == "__main__":
    main()
