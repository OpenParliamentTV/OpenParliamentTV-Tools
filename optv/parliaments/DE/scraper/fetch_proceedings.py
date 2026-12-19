#! /usr/bin/env python3

# Fetch Proceedings for Bundestag
# It must be given an output directory (like examples/proceedings) and will fetch only missing files,
# plus the final version of a cached preliminary protocol once it is due (refresh_preliminary_protocols).

# Adapted from
# https://blog.oliverflasch.de/german-plenary-proceedings-as-a-nlp-testbed/

import logging
logger = logging.getLogger(__name__)

import argparse
from datetime import date, datetime
import json
import lxml.etree
import lxml.html
import os
from pathlib import Path
import re
import sys
import time
from typing import Optional
import urllib3
from zoneinfo import ZoneInfo

SERVER_ROOT = "https://www.bundestag.de"

BERLIN = ZoneInfo("Europe/Berlin")

# Sessions whose preliminary protocol was replaced by the final one, for the
# workflow's rebuild pass (``rebuild_queue``), in the cache directory.
UPGRADES_FILE = "de-proceedings-upgrades.txt"
# Memo of which cached protocols are preliminary and when each was last
# re-requested, in the cache directory. Losing it only costs one rescan.
PRELIMINARY_STATE_FILE = "de-proceedings-preliminary.json"
# A protocol still preliminary this many days after its final was due is
# reported as a warning on every check.
OVERDUE_WARNING_DAYS = 14
# A preliminary protocol is re-requested until this many days after its final
# was due, then no longer: a final that late is unlikely to come at all.
GIVE_UP_DAYS = 30

# A preliminary protocol names the day its final version comes out: "Der
# gesamte und damit endgültige Stenografische Bericht der 115. Sitzung wird am
# 15. Dezember 2026 veröffentlicht." The final protocol drops the sentence. It
# stands in different elements (the end of the last agenda item, the table of
# contents, an annex), "am" is sometimes missing and the session number was
# once wrong, so only the phrase is matched, anywhere in the file.
_PRELIMINARY_BYTES = "endgültige".encode("utf-8")
_PRELIMINARY_RE = re.compile(r"endgültige\s+Stenogra(?:f|ph)ische\s+Bericht")
_FINAL_DUE_RE = re.compile(
    r"endgültige\s+Stenogra(?:f|ph)ische\s+Bericht\s+der\s+\d+\.\s+Sitzung\s+wird\s+"
    r"(?:am\s+)?(\d{1,2})\.\s*(\w+)\s+(\d{4})")
_MONTHS = {name: number for number, name in enumerate(
    ("januar", "februar", "märz", "april", "mai", "juni", "juli", "august",
     "september", "oktober", "november", "dezember"), start=1)}
_SOURCE_PI_RE = re.compile(rb'<\?source url="([^"]+)"\?>')

AJAX_ID = {
    # Ajax ID Period 19
    19: "543410-543410",
    # Ajax ID Period 20
    20: "866354-866354",
    # Ajax ID Period 21
    21: "1058442-1058442"
}


class _ServerRefused(Exception):
    """bundestag.de answered something other than 200 — typically a 303 to its
    bot challenge (``/.enodia/challenge``), which a non-browser client cannot pass."""


def _get(http: urllib3.PoolManager, url: str) -> bytes:
    """GET ``url`` without following redirects; raise _ServerRefused unless 200.

    Following redirects would turn a bot challenge into a 200 HTML page that
    reads as an empty list, or gets stored as a protocol.
    """
    response = http.request("GET", url, redirect=False)
    if response.status != 200:
        location = response.headers.get("Location")
        raise _ServerRefused(f"HTTP {response.status} for {url}"
                             + (f" -> {location}" if location else ""))
    return response.data


def _protocol_links(page: bytes) -> "list[str]":
    """Protocol hrefs of one list page, in order, without duplicates.

    The page renders every entry twice (list view + table template), while the
    endpoint's ``offset`` counts entries — so the caller must advance by the
    de-duplicated count.
    """
    if not page.strip():
        return []
    parsed = lxml.html.fromstring(page)
    return list(dict.fromkeys(a.attrib["href"] for a in parsed.iter("a")
                              if "href" in a.attrib))


def _with_source_pi(data: bytes, url: str) -> bytes:
    """Insert ``<?source url="…"?>`` after the XML declaration (or first, if none).

    A simple text-based approach is more economical than parsing the whole
    XML. Some files start with the BOM b'\\xef\\xbb\\xbf', so the declaration
    is looked for in the first line rather than with startswith.
    """
    pi = f"""<?source url="{url}"?>\n""".encode('utf-8')
    newline = data.find(b"\n")
    first_line = data if newline < 0 else data[:newline + 1]
    if b'<?xml' in first_line:
        return first_line + pi + data[len(first_line):]
    return pi + data


def _is_protocol(xml_path: Path) -> bool:
    """True if ``xml_path`` is well-formed XML with a <dbtplenarprotokoll> root.

    Rejects what may arrive instead of a protocol — an HTML challenge or error
    page, a truncated body — none of which may be cached as a protocol, since
    cached files are never fetched again.
    """
    try:
        root = lxml.etree.parse(str(xml_path)).getroot()
    except Exception as e:
        logger.debug(f"{xml_path}: not well-formed XML ({e})")
        return False
    return str(root.tag).endswith('dbtplenarprotokoll')


def _verify_session_id(xml_path: Path, expected_id: str) -> bool:
    """True unless the XML's root wahlperiode/sitzung-nr definitely contradict
    expected_id (5-digit, period + 3-digit session). Returns True when the file
    isn't the native <dbtplenarprotokoll> format or the attributes are absent —
    we only HARD-reject a concrete mismatch, never an unverifiable file.

    Guards against the Bundestag occasionally serving the wrong protocol at the
    right URL (e.g. 21081.xml once contained sitzung-nr="80").
    """
    try:
        root = lxml.etree.parse(str(xml_path)).getroot()
    except Exception as e:
        logger.warning(f"{xml_path}: could not parse for session-id check ({e})")
        return True
    if not str(root.tag).endswith('dbtplenarprotokoll'):
        return True
    period = root.attrib.get('wahlperiode')
    session = root.attrib.get('sitzung-nr')
    if not period or not session or not session.isdigit():
        return True
    return period == expected_id[:-3] and int(session) == int(expected_id[-3:])


def final_due(xml_path: Path) -> Optional[date]:
    """None if ``xml_path`` is a final protocol, else the day its final version is due.

    A preliminary protocol whose announced day cannot be read gets
    ``date.min``, which the refresh never requests.
    """
    data = Path(xml_path).read_bytes()
    if _PRELIMINARY_BYTES not in data:
        return None
    # Soft hyphens sit inside the sentence in some protocols ("2019 ­veröffentlicht").
    text = data.decode("utf-8", errors="replace").replace("\u00ad", "")
    if not _PRELIMINARY_RE.search(text):
        return None
    match = _FINAL_DUE_RE.search(text)
    if match:
        day, month, year = match.groups()
        number = _MONTHS.get(month.lower())
        if number:
            try:
                return date(int(year), number, int(day))
            except ValueError:
                pass
    return date.min


def _source_url(xml_path: Path) -> Optional[str]:
    """The URL a cached protocol was fetched from (its ``<?source url="…"?>``)."""
    with open(xml_path, "rb") as f:
        match = _SOURCE_PI_RE.search(f.read(2048))
    return match.group(1).decode("utf-8") if match else None


def _download(http: urllib3.PoolManager, file_url: str, target: Path, session_id: str,
              require_final: bool = False) -> bool:
    """Fetch ``file_url`` into ``target`` via a ``.part`` file; True if stored.

    ``target`` only appears once the download is a well-formed protocol of
    ``session_id`` (and, with ``require_final``, no longer the preliminary
    one). Anything else is discarded and ``target`` stays as it was, so the
    next run retries it. Raises _ServerRefused on a non-200 answer.
    """
    data = _get(http, file_url)
    tmp = target.with_name(target.name + ".part")
    try:
        tmp.write_bytes(_with_source_pi(data, file_url))
        if not _is_protocol(tmp):
            logger.error(f"{file_url} is not a plenary protocol (challenge or error page?) "
                         f"- not storing {target.name}")
            return False
        if not _verify_session_id(tmp, session_id):
            logger.error(
                f"Session-id mismatch for {target}: filename expects {session_id} "
                f"but XML header disagrees — rejecting download from {file_url}"
            )
            return False
        if require_final and final_due(tmp) is not None:
            logger.info(f"{file_url} is still the preliminary protocol - keeping {target.name}")
            return False
        os.replace(tmp, target)
        return True
    finally:
        tmp.unlink(missing_ok=True)


def queue_protocol_upgrade(cache_dir, session: str) -> None:
    """List a session whose protocol was replaced in the rebuild queue, once."""
    Path(cache_dir).mkdir(parents=True, exist_ok=True)
    queue = Path(cache_dir) / UPGRADES_FILE
    queued = set(queue.read_text().split()) if queue.exists() else set()
    if session not in queued:
        with queue.open("a") as f:
            f.write(f"{session}\n")


def _load_state(state_file: Path) -> dict:
    try:
        state = json.loads(state_file.read_text())
    except (OSError, ValueError):
        return {}
    return state if isinstance(state, dict) else {}


def refresh_preliminary_protocols(proceedings_dir, cache_dir, period: int, *,
                                  today: Optional[date] = None,
                                  delay: float = 5.0) -> "list[str]":
    """Replace cached preliminary protocols of ``period`` by their final version once due.

    The Bundestag first publishes a preliminary protocol, which ends at some
    point in the evening and names the day the final one comes out, then
    replaces it in place under the same URL. The list walk of
    ``download_plenary_protocols`` never fetches a cached file again, so this
    re-requests a cached protocol only if it is preliminary, only from the day
    it names on until ``GIVE_UP_DAYS`` after it, at most once per day
    (Europe/Berlin) and only at the URL it was fetched from. It is replaced once the answer is a protocol of the same
    session that is no longer preliminary; the session is then listed in the
    rebuild queue (``UPGRADES_FILE``), because the publish guard refuses a
    changed text on an aligned session otherwise.

    Which files are preliminary is kept in ``PRELIMINARY_STATE_FILE`` by name,
    size and mtime, so unchanged files are not read on every run. Returns the
    replaced session ids. A non-200 answer ends the refresh with a warning.
    """
    proceedings_dir = Path(proceedings_dir)
    if not proceedings_dir.is_dir():
        return []
    cache_dir = Path(cache_dir)
    today = today or datetime.now(BERLIN).date()
    state_file = cache_dir / PRELIMINARY_STATE_FILE
    old_state = _load_state(state_file)
    name_re = re.compile(rf"^{period}\d{{3}}-proceedings\.xml$")

    current = {}
    for path in sorted(proceedings_dir.iterdir()):
        if not name_re.match(path.name):
            continue
        stat = path.stat()
        entry = old_state.get(path.name)
        if (not isinstance(entry, dict) or entry.get("size") != stat.st_size
                or entry.get("mtime_ns") != stat.st_mtime_ns):
            due = final_due(path)
            entry = {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns,
                     "due": due.isoformat() if due else None}
        current[path.name] = dict(entry)

    replaced = []
    http = None
    requested = False
    for name, entry in current.items():
        if not entry.get("due"):
            continue
        session_id = name[:5]
        due = date.fromisoformat(entry["due"])
        if due > today:
            logger.debug(f"{session_id}: preliminary protocol, final due {due}")
            continue
        if (today - due).days > GIVE_UP_DAYS:
            if not entry.get("given_up"):
                entry["given_up"] = True
                reason = ("without a readable day for its final" if due == date.min else
                          f"{(today - due).days} days after its final was due")
                logger.warning(f"{session_id}: protocol still preliminary {reason}; no longer "
                               f"checked - fetch the final protocol by hand if it appears")
            continue
        if entry.get("checked") == today.isoformat():
            continue
        entry["checked"] = today.isoformat()
        path = proceedings_dir / name
        url = _source_url(path)
        if not url:
            logger.warning(f"{session_id}: preliminary protocol without a recorded source URL "
                           f"- fetch the final protocol by hand")
            continue
        if requested and delay:
            time.sleep(delay)
        requested = True
        http = http or urllib3.PoolManager()
        logger.info(f"{session_id}: final protocol due since {due}, fetching {url}")
        try:
            stored = _download(http, url, path, session_id, require_final=True)
        except _ServerRefused as e:
            logger.warning(f"bundestag.de refused the request ({e}) - bot challenge? "
                           f"Skipping the rest of the preliminary protocol refresh")
            break
        if stored:
            stat = path.stat()
            current[name] = {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns, "due": None}
            queue_protocol_upgrade(cache_dir, session_id)
            replaced.append(session_id)
            logger.info(f"{session_id}: stored the final protocol, queued in "
                        f"{UPGRADES_FILE} for a rebuild")
        elif (today - due).days > OVERDUE_WARNING_DAYS:
            logger.warning(f"{session_id}: protocol still preliminary {(today - due).days} days "
                           f"after its final was due ({url})")

    # Entries of other periods stay; those of files gone from this period go.
    new_state = {name: entry for name, entry in old_state.items()
                 if not name_re.match(name)}
    new_state.update(current)
    if new_state != old_state:
        cache_dir.mkdir(parents=True, exist_ok=True)
        state_file.write_text(json.dumps(new_state, indent=2, sort_keys=True) + "\n")
    return replaced


def download_plenary_protocols(destination_dir: str, fullscan: bool = False, period: int = 20) -> "list[(str, str)]":
    """Download missing proceedings; return a list of (filename, url) for new files.

    The opendata list is mostly but not strictly newest-first: an entry the
    Bundestag touches after a newer protocol came out is listed above it (e.g.
    21108 "Teilprotokoll" before 21109). So every entry of a page is checked,
    and the next page is only requested while a page holds nothing cached yet
    (cold cache, or more than a page of new protocols) — one list request per
    run in steady state. ``fullscan`` walks all pages.

    The list walk never fetches a cached file again. A preliminary protocol,
    which the Bundestag later replaces in place under the same URL, is
    replaced by ``refresh_preliminary_protocols`` once its final version is due.

    A non-200 answer (bot challenge, outage) ends the run with a warning and
    the files fetched so far; it is never mistaken for the end of the list.
    """
    if not AJAX_ID.get(period):
        return []
    dest = Path(destination_dir)
    # Create directory if necessary
    if not dest.is_dir():
        dest.mkdir(parents=True)
    http = urllib3.PoolManager()
    created_files = []
    offset = 0
    try:
        while True:
            logger.debug(f"Fetching proceedings list with offset {offset}")
            hrefs = _protocol_links(_get(
                http, f"{SERVER_ROOT}/ajax/filterlist/de/services/opendata/{AJAX_ID[period]}"
                      f"?noFilterSet=true&offset={offset}"))
            if not hrefs:
                # Past the last page
                break
            page_had_cached = False
            for file_url in hrefs:
                basename = os.path.basename(file_url)
                # Get session id from filename.
                # The basename is either NNNNN-data.xml or NNNNN.xml (from 20138 on)
                ids = re.findall(r'^(\d+)', basename)
                if not ids:
                    raise ValueError(f"Invalid filename {basename} - cannot extract session id")
                session_id = ids[0]
                filename = dest / f"{session_id}-proceedings.xml"
                if filename.exists():
                    page_had_cached = True
                    continue
                logger.info(f"downloading URL {file_url}")
                if _download(http, file_url, filename, session_id):
                    created_files.append( (filename, file_url) )
            if page_had_cached and not fullscan:
                logger.info(f"Reached already cached proceedings at offset {offset}. Stopping.")
                break
            offset += len(hrefs)
    except _ServerRefused as e:
        logger.warning(f"bundestag.de refused the request ({e}) - bot challenge? "
                       f"Skipping the rest of this proceedings fetch")
    return created_files


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Fetch Bundestag RSS feed.")
    parser.add_argument("output_dir", metavar="output_dir", type=str, nargs='?',
                        help="Output directory")
    parser.add_argument("--period", type=int,
                        default=20,
                        help="Period to fetch (default: 20)")
    parser.add_argument("--debug", dest="debug", action="store_true",
                        default=False,
                        help="Display debug messages")
    parser.add_argument("--full-scan", dest="fullscan", action="store_true",
                        default=False,
                        help="Walk the whole list (else stop after the first page holding an already cached file)")
    parser.add_argument("--refresh-preliminary", action="store_true", default=False,
                        help="Instead of walking the list, fetch the final version of every cached "
                             "preliminary protocol of the period that is due, and queue the replaced "
                             "sessions for a rebuild")
    parser.add_argument("--cache-dir", type=str, default=None,
                        help="Cache directory for --refresh-preliminary (default: the data "
                             "directory's cache/, two levels above output_dir)")
    parser.add_argument("--delay", type=float, default=5.0,
                        help="Seconds between two protocol requests of --refresh-preliminary (default: 5)")
    args = parser.parse_args(argv)
    if args.output_dir is None:
        parser.print_help()
        sys.exit(1)
    loglevel = logging.INFO
    if args.debug:
        loglevel=logging.DEBUG
    logging.basicConfig(level=loglevel)
    if args.refresh_preliminary:
        cache_dir = (Path(args.cache_dir) if args.cache_dir
                     else Path(args.output_dir).resolve().parents[1] / "cache")
        replaced = refresh_preliminary_protocols(args.output_dir, cache_dir, args.period,
                                                 delay=args.delay)
        logger.info(f"Replaced {len(replaced)} preliminary protocol(s)"
                    + (f": {', '.join(replaced)}" if replaced else ""))
    else:
        download_plenary_protocols(args.output_dir, args.fullscan, args.period)


if __name__ == "__main__":
    main()
