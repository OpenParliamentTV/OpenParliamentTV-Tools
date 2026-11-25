"""Turn the statements of a PL sitting into ``original/proceedings/{session}-proceedings.json``.

The Sejm's record of a sitting day has two kinds of text. A statement (*wypowiedź*) is what one speaker says from the rostrum; the API lists it with its speaker and its start and end clock time and returns its text on its own. Everything the chair says is in statement 0, the course of the day: one long text with a link at each place a statement stands, and a link to the result of every vote the chair conducts. Statement 0 has no times of its own, but its text between two statements was spoken between the end of the one and the start of the other, and the API gives the clock time of every vote.

One speech of the output is a statement, or a passage of the chair:

- A statement is one speech, from its start to its end time. What the chair says after it, up to ``MIN_CHAIR_WORDS`` words (thanks, giving the floor), stays in that speech as text of the chair, and the speech ends that much later.
- A longer passage of the chair between two statements is a speech of its own, from the end of the statement before it to the start of the one after it. So is every passage in which the chair conducts a vote.
- A passage with votes is cut where the votes turn to another agenda item, and into parts of at most ``MAX_CHAIR_SECONDS``, each time after the result of a vote; the cut lies ``VOTE_RESULT_SECONDS`` after that vote's time.
- A break ends a passage. The record states breaks to the minute.

Statements handed in in writing (*niewygłoszone*) were not spoken and are left out. Notes of the record in parentheses (applause, interjections, the bell) are ``comment`` blocks.

Run on its own: ``python -m optv.parliaments.PL.parsers.proceedings2json <data_dir> --session 10068``.
"""

import argparse
import datetime
import json
import logging
import math
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from lxml import html as lxml_html

from optv.shared.agenda_types import CORE_VOTING, annotate_agenda_item, classify_pl
from optv.shared.cli import load_config, setup_logging
from optv.shared.meta import now_iso
from optv.shared.sentence_split import split_long_sentences

from ..common import WARSAW, in_scope, parse_session_key

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

API = "https://api.sejm.gov.pl/sejm"

# A passage of the chair with fewer words than this is no speech of its own.
MIN_CHAIR_WORDS = 30
# A passage of the chair shorter than this is no speech of its own either: the
# times around it are accurate to a few seconds only.
MIN_SPEECH_SECONDS = 15
# Nor is one with more words per second than this: the chair then began to
# speak before the time the list gives as the end of the statement before.
MAX_CHAIR_WORDS_PER_SECOND = 3.0
# A passage of the chair with votes is cut into parts of at most this length.
MAX_CHAIR_SECONDS = 900
# How long after a vote's time the chair has read out its result.
VOTE_RESULT_SECONDS = 8
# How much later a speech ends for words of the chair that follow it:
# CHAIR_LEAD_SECONDS plus CHAIR_SECONDS_PER_WORD for each word.
CHAIR_LEAD_SECONDS = 4.0
CHAIR_SECONDS_PER_WORD = 0.6
# The record states the start and end of a day and its breaks to the minute.
MINUTE = datetime.timedelta(minutes=1)
# A statement whose end time is unusable ends after its words at this rate,
# a slow speaker's, plus ESTIMATE_MARGIN_SECONDS.
ESTIMATE_WORDS_PER_SECOND = 1.6
ESTIMATE_MARGIN_SECONDS = 5.0
# An end time this long after the next statement began is unusable.
MAX_OVERLAP_SECONDS = 120

_WS_RE = re.compile(r"\s+")
_UPPER = "A-ZĄĆĘŁŃÓŚŹŻ"
_LOWER = "a-ząćęłńóśźż"
# A note of the record inside spoken text: "(Oklaski)", "(Poseł Jan Kowalski: Brawo!)".
# What a speaker reads out in parentheses starts in lower case: "(druki nr 12 i 34)".
_NOTE_RE = re.compile(rf"\((?!Dz\.\s?U\.|M\.\s?P\.)[{_UPPER}][{_LOWER}][^()]*\)")
_CHAIR_LINE_RE = re.compile(r"^(Marszałek Senior|Wicemarszałek|Marszałek)(?:\s+(.+?))?\s*:$")
# A line inside a statement that names who speaks next: "Poseł Jan Kowalski:",
# "Minister Finansów Anna Nowak:". A role, a name, a colon, and no sentence.
_SPEAKER_LINE_RE = re.compile(
    r"^(?:Poseł|Posłanka|Senator|Minister|Sekretarz|Podsekretarz|Prezes|Wiceprezes|Zastępca|Rzecznik|"
    r"Przedstawiciel|Prokurator|Pełnomocnik|Prezydent|Szef)\b[^.!?()]{2,200}:$")
# The heading of the statements that were handed in in writing.
_UNSPOKEN_HEADING = "Teksty wystąpień niewygłoszonych"
# "(Na posiedzeniu przewodniczą marszałek Sejmu Jan Kowalski oraz ...)"
_MARSHAL_RE = re.compile(rf"(?<![Ww]ice)marszałek Sejmu\s+((?:[{_UPPER}][\w'’-]+\s*)+)")
_BREAK_RE = re.compile(r"^\(Przerwa w posiedzeniu od godz\.\s*(\d+)(?:\s*min\s*(\d+))?"
                       r"\s*do godz\.\s*(\d+)(?:\s*min\s*(\d+))?\)")
_ITEM_NUMBER_RE = re.compile(r"^(\d+)\.\s*punkt porządku dziennego")
_ANNOUNCEMENT_RE = re.compile(r"rozpatrzenia punktu\s+(\d+)\.\s*porządku dziennego(?::\s*(.+))?")
_VOTE_ITEM_RE = re.compile(r"^Pkt\.?\s*(\d+)\.?\s+(.+)$", re.S)
_PRINTS_RE = re.compile(r"\s*\(druk(?:i)? nr [^()]*\)")

# Roles of the chair by the word the record puts before the name.
_CHAIR_ROLES = {
    "Marszałek": ("Marszałek Sejmu", "president"),
    "Wicemarszałek": ("Wicemarszałek Sejmu", "vice-president"),
    "Marszałek Senior": ("Marszałek Senior", "interim-president"),
}
ANONYMOUS_CHAIR = {"type": "memberOfParliament", "label": "Marszałek Sejmu", "role": "Marszałek Sejmu",
                   "context": "president"}

# The agenda item of what is said outside the numbered items.
OPENING_ITEM = {"officialTitle": "Otwarcie posiedzenia", "title": "Otwarcie posiedzenia"}
RESUMPTION_ITEM = {"officialTitle": "Wznowienie posiedzenia", "title": "Wznowienie posiedzenia"}
UNNUMBERED_ITEM = {"officialTitle": "Sprawy porządkowe", "title": "Sprawy porządkowe"}


def _clean(text: Optional[str]) -> str:
    return _WS_RE.sub(" ", (text or "").replace("\xa0", " ")).strip()


def _time(value: Optional[str]) -> Optional[datetime.datetime]:
    """A clock time of the API as a time in Poland; the API writes local times without a zone."""
    if not value:
        return None
    try:
        return datetime.datetime.fromisoformat(value).replace(tzinfo=WARSAW)
    except ValueError:
        return None


def _iso(moment: Optional[datetime.datetime]) -> Optional[str]:
    return moment.isoformat(timespec="seconds") if moment else None


def _words(text: str) -> int:
    return len(text.split())


# --------------------------------------------------------------------------- #
# People
# --------------------------------------------------------------------------- #

def _name_key(name: str) -> str:
    return _clean(name).casefold()


class Members:
    """The members of a term by id and by name, with their clubs."""

    def __init__(self, doc: Optional[dict], term: int):
        self.term = int(term)
        members = (doc or {}).get("members") or []
        self.by_id = {int(m["id"]): m for m in members if m.get("id") is not None}
        self.by_name: dict[str, dict] = {}
        for m in members:
            for name in (m.get("firstLastName"), f"{m.get('firstName', '')} {m.get('lastName', '')}"):
                if name and name.strip():
                    self.by_name.setdefault(_name_key(name), m)

    def person(self, name: str, role: str = "", member_id: int = 0) -> dict:
        """A Stage 2 person: a member by ``member_id`` or, for the chair, by name; anyone else is a guest."""
        member = self.by_id.get(int(member_id)) if member_id else self.by_name.get(_name_key(name))
        person = {"type": "memberOfParliament" if member or member_id else "guest", "label": _clean(name)}
        if role:
            person["role"] = role
        if member:
            if member.get("firstName"):
                person["firstname"] = member["firstName"]
            if member.get("lastName"):
                person["lastname"] = member["lastName"]
            club = member.get("club")
            # "niez." are the members outside the clubs.
            if club and not club.lower().startswith("niez"):
                person["faction"] = {"label": club}
            person["originPersonID"] = f"{self.term}/{member['id']}"
        elif member_id:
            person["originPersonID"] = f"{self.term}/{int(member_id)}"
        return person


    def from_line(self, line: str) -> dict:
        """A person from a speaker line ("Sekretarz Stanu w Ministerstwie Zdrowia Jan Kowalski"): the role, then the name. A member is found by the name the line ends with; of anyone else the last two words are taken as the name."""
        words = _clean(line).rstrip(":").split()
        for size in (4, 3, 2):
            name = " ".join(words[-size:])
            if len(words) > size and _name_key(name) in self.by_name:
                return self.person(name, " ".join(words[:-size]))
        return self.person(" ".join(words[-2:]), " ".join(words[:-2]))


def _person_key(person: dict) -> str:
    return person.get("originPersonID") or person["label"]


class Chairs:
    """Who is in the chair while a record is read: the Marshal's name as the record announces it, and the person speaking."""

    def __init__(self, members: Members):
        self.members = members
        self.marshal: Optional[str] = None
        self.current: dict = dict(ANONYMOUS_CHAIR)

    def note(self, comment: str) -> None:
        """Take the Marshal's name from a note on who presides."""
        m = _MARSHAL_RE.search(comment)
        if m:
            self.marshal = _clean(m.group(1))

    def person(self, text: str) -> Optional[dict]:
        """The chair a line like ``Wicemarszałek Jan Kowalski:`` names, ``None`` for any other line."""
        m = _CHAIR_LINE_RE.match(text)
        if not m:
            return None
        role, context = _CHAIR_ROLES[m.group(1)]
        name = _clean(m.group(2)) or (self.marshal if m.group(1) == "Marszałek" else None)
        if name:
            return {**self.members.person(name, role), "context": context}
        return {**ANONYMOUS_CHAIR, "role": role, "label": role, "context": context}

    def line(self, text: str) -> bool:
        """Set the speaking chair from such a line. Returns whether it is one."""
        person = self.person(text)
        if person is not None:
            self.current = person
        return person is not None


# --------------------------------------------------------------------------- #
# Text
# --------------------------------------------------------------------------- #

@dataclass
class Block:
    """One paragraph, or a part of one: words of a speaker, or a note of the record."""
    text: str
    speaker: Optional[dict] = None           # None for a note
    chair: bool = False

    @property
    def spoken(self) -> bool:
        return self.speaker is not None


def split_notes(paragraph: str) -> list[tuple[str, bool]]:
    """``(text, is_note)`` pieces of a paragraph: the record's notes in parentheses apart from what was said."""
    pieces: list[tuple[str, bool]] = []
    position = 0
    for m in _NOTE_RE.finditer(paragraph):
        said = paragraph[position:m.start()].strip()
        if said:
            pieces.append((said, False))
        pieces.append((m.group(0), True))
        position = m.end()
    said = paragraph[position:].strip()
    if said:
        pieces.append((said, False))
    return pieces


def paragraph_blocks(paragraph: str, speaker: dict, chair: bool = False) -> list[Block]:
    return [Block(text) if is_note else Block(text, speaker, chair)
            for text, is_note in split_notes(paragraph)]


def _blockquote(document: str):
    root = lxml_html.fromstring(document)
    found = root.xpath("//blockquote")
    return found[0] if found else root


def _css_class(el) -> str:
    return (el.get("class") or "").strip()


# --------------------------------------------------------------------------- #
# Statements
# --------------------------------------------------------------------------- #

@dataclass
class Statement:
    """One statement of the list with its text."""
    number: int
    start: Optional[datetime.datetime]
    end: Optional[datetime.datetime]
    speaker: dict
    item_number: Optional[int]
    item_title: str
    blocks: list[Block]
    end_estimated: bool = False

    @property
    def words(self) -> int:
        return sum(_words(b.text) for b in self.blocks if b.spoken)


def parse_statement(document: str, entry: dict, members: Members, chairs: Chairs) -> Statement:
    """A statement from its list entry and its HTML.

    The text can hold lines that name another speaker: the chair interrupting, a member answering from the floor, and the statement's own speaker taking up again.
    """
    item_number, item_title, heading, paragraphs = None, "", "", []
    for el in _blockquote(document):
        css, text = _css_class(el), _clean(el.text_content())
        if el.tag == "h2" and css == "punkt":
            m = _ITEM_NUMBER_RE.match(text)
            item_number = int(m.group(1)) if m else None
        elif el.tag == "p" and css == "punkt-tytul":
            item_title = text
        elif el.tag == "h2" and css == "mowca":
            heading = text.rstrip(":").strip()
        elif el.tag == "p" and not css and text:
            paragraphs.append(text)
    name = _clean(entry.get("name"))
    # The heading is the role and the name ("Poseł Sprawozdawca Jan Kowalski").
    role = heading[:-len(name)].strip() if name and heading.endswith(name) else _clean(entry.get("function"))
    speaker = members.person(name or heading, role, int(entry.get("memberID") or 0))

    blocks: list[Block] = []
    current, in_chair = speaker, False
    for paragraph in paragraphs:
        chair = chairs.person(paragraph)
        if chair is not None:
            current, in_chair = chair, True
        elif heading and paragraph.rstrip(":").strip() == heading:
            current, in_chair = speaker, False
        elif _SPEAKER_LINE_RE.match(paragraph) and _words(paragraph) <= 16:
            current, in_chair = {**members.from_line(paragraph), "context": "speaker"}, False
        else:
            blocks.extend(paragraph_blocks(paragraph, current, in_chair))
    start, end = _time(entry.get("startDateTime")), _time(entry.get("endDateTime"))
    return Statement(int(entry["num"]), start, end, speaker, item_number, item_title, blocks)


def repair_times(statements: list[Statement], day_end: datetime.datetime) -> None:
    """Give a statement an end time where the list's is unusable: before its start, or long after the next statement began. The end is then estimated from the statement's length. ``statements`` are those with a start time, in the order of the record."""
    for n, statement in enumerate(statements):
        following = statements[n + 1].start if n + 1 < len(statements) else day_end
        limit = following if following > statement.start else None
        usable = statement.end is not None and statement.end > statement.start and (
            limit is None or (statement.end - limit).total_seconds() <= MAX_OVERLAP_SECONDS)
        if usable:
            continue
        seconds = statement.words / ESTIMATE_WORDS_PER_SECOND + ESTIMATE_MARGIN_SECONDS
        statement.end = statement.start + datetime.timedelta(seconds=seconds)
        if limit is not None:
            statement.end = min(statement.end, limit)
        statement.end_estimated = True


# --------------------------------------------------------------------------- #
# The record of the chair
# --------------------------------------------------------------------------- #

@dataclass
class Token:
    """One element of statement 0."""
    kind: str                                   # "text", "note", "anchor", "vote", "break" or "statement"
    text: str = ""
    chair: Optional[dict] = None                # who says a "text"
    number: int = 0                             # the statement of an "anchor", the vote of a "vote"
    start: Optional[datetime.datetime] = None   # of a "break"
    end: Optional[datetime.datetime] = None
    statement: Optional["Statement"] = None     # a statement the list gives no times


def _clock(date: datetime.date, hour: str, minute: Optional[str]) -> datetime.datetime:
    return datetime.datetime.combine(date, datetime.time(int(hour) % 24, int(minute or 0)), tzinfo=WARSAW)


def chair_tokens(document: str, date: datetime.date, chairs: Chairs) -> list[Token]:
    """Statement 0 as a sequence: what the chair says, the record's notes, the places of the statements, the votes and the breaks."""
    tokens: list[Token] = []
    unspoken = False                     # inside the list of statements handed in in writing
    for el in _blockquote(document):
        if el.tag != "p":
            continue
        css, text = _css_class(el), _clean(el.text_content())
        if css == "marsz":
            if text.rstrip(":").strip() == _UNSPOKEN_HEADING:
                unspoken = True
            elif chairs.line(text):
                unspoken = False
            else:
                logger.warning(f"{date}: unknown speaker line in the chair's record: {text!r}")
        elif css == "mowca-link":
            link = el.find("a")
            number = (link.get("name") or "") if link is not None else ""
            if number.isdigit():
                tokens.append(Token("anchor", number=int(number)))
        elif unspoken or not text or css == "punkt-tytul":
            continue
        elif css == "wyniki_glosowan":
            link = el.find("a")
            m = re.search(r"/votings/\d+/(\d+)", (link.get("href") or "") if link is not None else "")
            if m:
                tokens.append(Token("vote", number=int(m.group(1))))
        elif css:
            logger.warning(f"{date}: unknown paragraph class {css!r} in the chair's record")
        elif text.startswith("(") and text.endswith(")") and not _NOTE_RE.sub("", text).strip():
            chairs.note(text)
            m = _BREAK_RE.match(text)
            if m:
                start, end = _clock(date, m.group(1), m.group(2)), _clock(date, m.group(3), m.group(4))
                if end < start:              # a break over midnight
                    end += datetime.timedelta(days=1)
                tokens.append(Token("break", text, start=start, end=end))
            else:
                tokens.append(Token("note", text))
        else:
            tokens.append(Token("text", text, chair=chairs.current))
    return tokens


@dataclass
class Passage:
    """What the chair says in one stretch of time: between two statements, or a part of that."""
    start: datetime.datetime
    end: datetime.datetime
    tokens: list[Token] = field(default_factory=list)
    after: Optional[int] = None                 # the statement it follows directly
    before: Optional[int] = None                # the statement it leads to directly
    anchor: Optional[int] = None                # the statement before it in the record
    part: int = 1                               # its place among the passages after that statement

    @property
    def seconds(self) -> float:
        return (self.end - self.start).total_seconds()

    @property
    def words(self) -> int:
        return sum(_words(b.text) for b in self.blocks() if b.spoken)

    @property
    def untimed(self) -> list[int]:
        return [t.statement.number for t in self.tokens if t.kind == "statement"]

    @property
    def votes(self) -> list[int]:
        return [t.number for t in self.tokens if t.kind == "vote"]

    def blocks(self) -> list[Block]:
        blocks: list[Block] = []
        for t in self.tokens:
            if t.kind == "text":
                blocks.extend(paragraph_blocks(t.text, t.chair, chair=True))
            elif t.kind in ("note", "break"):
                blocks.append(Block(t.text))
            elif t.kind == "statement":
                blocks.extend(Block(b.text, {**b.speaker, "context": b.speaker.get("context", "speaker")}
                                    if b.spoken else None, b.chair) for b in t.statement.blocks)
        return blocks


def _vote_item(vote: Optional[dict]) -> Optional[int]:
    """The number of the agenda item a vote's title names (``Pkt. 12 Sprawozdanie ...``)."""
    m = _VOTE_ITEM_RE.match((vote or {}).get("title") or "")
    return int(m.group(1)) if m else None


def _closes_vote(tokens: list[Token], index: int) -> int:
    """The index after what belongs to the vote at ``index``: its result link and the chair's finding ("Sejm poprawkę odrzucił.")."""
    after = index + 1
    while after < len(tokens) and tokens[after].kind == "note":
        after += 1
    if after < len(tokens) and tokens[after].kind == "text" and tokens[after].text.startswith("Sejm "):
        return after + 1
    return index + 1


def cut_at_votes(passage: Passage, votes: dict[int, dict], *, max_seconds: float = MAX_CHAIR_SECONDS,
                 result_seconds: float = VOTE_RESULT_SECONDS) -> list[Passage]:
    """Cut a passage after votes: where the votes turn to another agenda item, where the chair turns to another item after the last vote, and where a part would grow longer than ``max_seconds``.

    A cut lies ``result_seconds`` after the vote's time: the time is that of the result, which the chair then reads out.
    """
    tokens = passage.tokens
    # (index after the vote's finding, time of the cut, item of the vote), in order.
    points = []
    for i, t in enumerate(tokens):
        if t.kind != "vote":
            continue
        moment = _time((votes.get(t.number) or {}).get("date"))
        if moment is None:
            continue
        moment += datetime.timedelta(seconds=result_seconds)
        if passage.start < moment < passage.end:
            points.append((_closes_vote(tokens, i), moment, _vote_item(votes.get(t.number))))
    points = [p for n, p in enumerate(points) if n == 0 or p[1] > points[n - 1][1]]
    if not points:
        return [passage]

    cuts: list[int] = []                 # indexes into points
    for n, (index, _, item) in enumerate(points):
        last = n == len(points) - 1
        if not last and points[n + 1][2] != item:
            cuts.append(n)
        elif last and any(t.kind == "text" and _ANNOUNCEMENT_RE.search(t.text) for t in tokens[index:]):
            cuts.append(n)

    def bounds(chosen: list[int]) -> list[datetime.datetime]:
        return [passage.start, *(points[n][1] for n in chosen), passage.end]

    # Parts that are still too long: cut at the vote nearest to each equal share.
    changed = True
    while changed:
        changed = False
        edges = bounds(cuts)
        for a, b in zip(edges, edges[1:]):
            length = (b - a).total_seconds()
            if length <= max_seconds:
                continue
            inside = [n for n, p in enumerate(points) if a < p[1] < b and n not in cuts]
            if not inside:
                continue
            wanted = math.ceil(length / max_seconds)
            target = a + (b - a) / wanted
            cuts = sorted([*cuts, min(inside, key=lambda n: abs((points[n][1] - target).total_seconds()))])
            changed = True
            break

    parts: list[Passage] = []
    edges = [(0, passage.start), *((points[n][0], points[n][1]) for n in cuts), (len(tokens), passage.end)]
    for (i, start), (j, end) in zip(edges, edges[1:]):
        parts.append(Passage(start, end, tokens[i:j]))
    parts[0].after, parts[-1].before = passage.after, passage.before
    return parts


def cut_at_breaks(passage: Passage, votes: Optional[dict[int, dict]] = None, *,
                  result_seconds: float = VOTE_RESULT_SECONDS) -> list[Passage]:
    """Cut a passage at its breaks. The part before a break ends within the minute the record names, the part after it starts in the minute it names.

    The record's times of a break are not always right. A vote before a break has a time of its own, and the break cannot begin before that vote's result was read out.
    """
    votes = votes or {}
    parts: list[Passage] = []
    current = Passage(passage.start, passage.end, [], after=passage.after)
    floor = passage.start                # nothing that follows in the record happened before this
    for t in passage.tokens:
        current.tokens.append(t)
        if t.kind == "vote":
            moment = _time((votes.get(t.number) or {}).get("date"))
            if moment is not None:
                floor = max(floor, min(passage.end, moment + datetime.timedelta(seconds=result_seconds)))
        elif t.kind == "break":
            # The record gives a break's times without a date; past midnight they are the next day's.
            late = datetime.timedelta(days=1) if passage.start - t.start > datetime.timedelta(hours=12) else datetime.timedelta(0)
            current.end = min(passage.end, max(floor, t.start + late + MINUTE))
            parts.append(current)
            floor = min(passage.end, max(current.end, t.end + late))
            current = Passage(floor, passage.end, [])
    current.before = passage.before
    parts.append(current)
    return parts


# --------------------------------------------------------------------------- #
# Speeches
# --------------------------------------------------------------------------- #

@dataclass
class Speech:
    """What goes into one Stage 2 speech: a statement with the chair's words around it, or a passage of the chair."""
    start: datetime.datetime
    end: datetime.datetime
    date: str
    statement: Optional[Statement] = None
    passage: Optional[Passage] = None
    leading: list[Block] = field(default_factory=list)      # words of the chair before a statement
    trailing: list[Block] = field(default_factory=list)     # words of the chair after a statement
    item_number: Optional[int] = None
    opens_day: bool = False


def _chair_seconds(words: int) -> float:
    return CHAIR_LEAD_SECONDS + CHAIR_SECONDS_PER_WORD * words


def _own_speech(passage: Passage) -> bool:
    """Whether a passage of the chair is a speech of its own."""
    if not any(t.kind in ("text", "statement") for t in passage.tokens):
        return False
    if passage.seconds < MIN_SPEECH_SECONDS or passage.words > passage.seconds * MAX_CHAIR_WORDS_PER_SECOND:
        return False
    return bool(passage.votes) or passage.words >= MIN_CHAIR_WORDS


def day_speeches(day: dict, votes: dict[int, dict], members: Members, chairs: Chairs) -> list[Speech]:
    """The speeches of one sitting day, in order."""
    date = day["date"]
    entries = {int(s["num"]): s for s in day["list"].get("statements") or []}
    record = entries.get(0) or {}
    day_start = _time(record.get("startDateTime"))
    day_end = _time(record.get("endDateTime"))
    if "0" not in day.get("statements", {}) or day_start is None:
        raise ValueError(f"{date}: the day has no record of the chair (statement 0)")
    day_end = day_end or day_start

    # The chair's record comes first: it names who presides.
    tokens = chair_tokens(day["statements"]["0"], datetime.date.fromisoformat(date), chairs)

    statements: dict[int, Statement] = {}
    for number, entry in entries.items():
        document = day["statements"].get(str(number))
        if number == 0 or entry.get("unspoken") or document is None:
            continue
        statements[number] = parse_statement(document, entry, members, chairs)
    placed = [statements[t.number] for t in tokens if t.kind == "anchor" and t.number in statements]
    missing = sorted(set(statements) - {s.number for s in placed})
    if missing:
        logger.warning(f"{date}: {len(missing)} statement(s) have no place in the chair's record, left out: {missing}")
    timed = [s for s in placed if s.start is not None]
    repair_times(timed, day_end)
    estimated = [s.number for s in timed if s.end_estimated]
    untimed = [s.number for s in placed if s.start is None]
    if estimated or untimed:
        logger.info(f"{date}: end time estimated for statement(s) {estimated}; no times for {untimed}")

    # The record divided at the statements. A statement without times stays in
    # the chair's passage it stands in.
    sequence: list = []                  # Statement and Passage, in the order of the record
    pending: list[Token] = []
    previous: Optional[Statement] = None

    def close_passage(until: datetime.datetime, before: Optional[int]) -> None:
        nonlocal pending
        start = previous.end if previous is not None else day_start
        if pending:
            sequence.append(Passage(start, max(start, until), pending,
                                    after=previous.number if previous is not None else None, before=before))
        pending = []

    for token in tokens:
        if token.kind != "anchor":
            pending.append(token)
            continue
        statement = statements.get(token.number)
        if statement is None:
            continue
        if statement.start is None:
            pending.append(Token("statement", number=statement.number, statement=statement))
            continue
        close_passage(statement.start, statement.number)
        sequence.append(statement)
        previous = statement
    close_passage(max(day_end, previous.end) if previous is not None else day_end, None)

    speeches: list[Speech] = []
    for unit in sequence:
        if isinstance(unit, Statement):
            speeches.append(Speech(unit.start, unit.end, date, statement=unit, item_number=unit.item_number))
            continue
        number = 0
        for piece in cut_at_breaks(unit, votes):
            for n, part in enumerate(cut_at_votes(piece, votes)):
                number += 1
                part.part, part.anchor = number, unit.after
                last = speeches[-1] if speeches else None
                if _own_speech(part):
                    speeches.append(Speech(part.start, part.end, date, passage=part))
                elif n > 0 and last is not None and last.passage is not None:
                    # A few words after the last vote of a passage stay with it.
                    last.passage.tokens.extend(part.tokens)
                    last.passage.before = part.before
                    last.end = last.passage.end = max(last.end, part.end)
                elif part.after is not None and last is not None and last.statement is not None:
                    # Thanks and giving the floor: they follow the statement at once.
                    last.trailing.extend(part.blocks())
                    if part.words:
                        reach = last.end + datetime.timedelta(seconds=_chair_seconds(part.words))
                        last.end = max(last.end, min(part.end, reach))
                elif part.seconds <= 0 and last is not None:
                    # No time of its own between two breaks: its words stay with what came before.
                    if last.passage is not None:
                        last.passage.tokens.extend(part.tokens)
                        last.passage.before = part.before
                    else:
                        last.trailing.extend(part.blocks())
                else:
                    # After a break or at the start of a day: decided below.
                    speeches.append(Speech(part.start, part.end, date, passage=part))

    # A short passage after a break leads to the statement that follows it and
    # joins it; one that leads nowhere and says nothing is dropped.
    joined: list[Speech] = []
    for speech in speeches:
        before = joined[-1] if joined else None
        if (speech.statement is not None and before is not None and before.passage is not None
                and before.passage.before == speech.statement.number and not _own_speech(before.passage)):
            joined.pop()
            speech.leading = before.passage.blocks()
            if before.passage.words:
                lead = datetime.timedelta(seconds=_chair_seconds(before.passage.words))
                speech.start = min(speech.start, max(before.start, speech.start - lead))
        joined.append(speech)
    joined = [s for s in joined if s.statement is not None or s.passage.words]
    for speech in joined:
        # A statement's own times may have moved with the chair's words around it.
        speech.end = max(speech.end, speech.start)
    if joined:
        joined[0].opens_day = True
    return joined


# --------------------------------------------------------------------------- #
# Agenda
# --------------------------------------------------------------------------- #

def short_title(title: str) -> str:
    """A title without its list of prints and its closing full stop."""
    return _PRINTS_RE.sub("", title).strip().rstrip(".").strip()


class Agenda:
    """The agenda items of a sitting by number, with their titles as the statements, the votes and the chair give them."""

    def __init__(self):
        self.titles: dict[int, str] = {}

    def learn(self, number: Optional[int], title: str) -> None:
        if number is not None and title and number not in self.titles:
            self.titles[number] = _clean(title)

    def item(self, number: int, *, voting: bool = False) -> dict:
        title = self.titles.get(number) or f"Punkt {number}. porządku dziennego"
        item = {"officialTitle": title, "title": short_title(title), "id": str(number)}
        native, core = classify_pl(title)
        if voting:
            native, core = "PL-glosowanie", CORE_VOTING
        annotate_agenda_item(item, native, core)
        return item

    @staticmethod
    def unnumbered(template: dict, title: str = "") -> dict:
        item = dict(template)
        if title:
            item["officialTitle"] = title
            item["title"] = short_title(title)
        native, core = classify_pl(item["officialTitle"])
        annotate_agenda_item(item, native, core)
        return item


def assign_agenda(speeches: list[Speech], votes: dict[int, dict], agenda: Agenda, *, first_day: bool) -> list[dict]:
    """The agenda item of every speech of a day.

    A statement names its item. A passage of the chair with votes belongs to the item its votes name, any other to the item the chair announces in it, or else to the item of the speech before it.
    """
    items: list[dict] = []
    current: Optional[dict] = None
    for speech in speeches:
        if speech.statement is not None:
            statement = speech.statement
            if statement.item_number is not None:
                current = agenda.item(statement.item_number)
            elif statement.item_title:
                current = agenda.unnumbered(UNNUMBERED_ITEM, statement.item_title)
            elif current is None:
                current = agenda.unnumbered(UNNUMBERED_ITEM)
            items.append(current)
            continue
        passage = speech.passage
        voted = [number for number in (_vote_item(votes.get(v)) for v in passage.votes) if number is not None]
        announced = [int(m.group(1)) for t in passage.tokens if t.kind == "text"
                     for m in _ANNOUNCEMENT_RE.finditer(t.text)]
        if voted:
            item = agenda.item(voted[0], voting=True)
        elif speech.opens_day:
            item = agenda.unnumbered(OPENING_ITEM if first_day else RESUMPTION_ITEM)
        elif passage.votes:
            item = {**(current or agenda.unnumbered(UNNUMBERED_ITEM))}
            item["type"], item["nativeType"] = CORE_VOTING, "PL-glosowanie"
        elif announced:
            item = agenda.item(announced[0])
        else:
            item = current or agenda.unnumbered(UNNUMBERED_ITEM)
        items.append(item)
        # What follows a vote or an announcement stands under the item last named.
        if announced:
            current = agenda.item(announced[-1])
        elif voted:
            current = agenda.item(voted[-1])
    return items


# --------------------------------------------------------------------------- #
# Stage 2 shape
# --------------------------------------------------------------------------- #

def _sentencize(nlp, paragraphs: list[str]) -> list[list[str]]:
    result = []
    for doc in nlp.pipe(paragraphs):
        sentences = [s.text.strip() for s in doc.sents if s.text.strip()]
        result.append(split_long_sentences(sentences) or [doc.text.strip()])
    return result


def speech_record(speech: Speech, item: dict, index: int, nlp, *, session: str, term: int, sitting: int) -> dict:
    """One speech in the shape the merger completes: people, text blocks, times and the ids it is joined by."""
    statement, passage = speech.statement, speech.passage
    if statement is not None:
        main = {**statement.speaker, "context": "main-speaker"}
        blocks = [*speech.leading, *statement.blocks, *speech.trailing]
        origin = f"{speech.date}/{statement.number}"
    else:
        blocks = passage.blocks()
        main = next((b.speaker for b in blocks if b.spoken), dict(ANONYMOUS_CHAIR))
        place = f"#{passage.anchor:03d}" if passage.anchor is not None else ""
        origin = f"{speech.date}/0{place}" + (f"-{passage.part}" if passage.part > 1 else "")
    main_key = _person_key(main)

    people: dict[str, dict] = {main_key: main}
    spoken = iter(_sentencize(nlp, [b.text for b in blocks if b.spoken]))
    body: list[dict] = []
    for block in blocks:
        if block.spoken:
            key = _person_key(block.speaker)
            if key not in people:
                people[key] = {**block.speaker, "context": block.speaker.get("context", "speaker")}
            status = people[key]["context"]
            body.append({"type": "speech", "speaker": block.speaker["label"], "speakerstatus": status,
                         "sentences": [{"text": s} for s in next(spoken)]})
        else:
            # A note stays one sentence: the aligner gives it the time between its neighbours.
            body.append({"type": "comment", "speaker": None, "speakerstatus": None,
                         "sentences": [{"text": block.text}]})

    debug: dict = {"kind": "statement" if statement is not None else "chair"}
    if statement is not None:
        debug["statement"] = statement.number
        if statement.end_estimated:
            debug["endEstimated"] = True
    else:
        if passage.untimed:
            debug["untimedStatements"] = passage.untimed
        if passage.votes:
            debug["votes"] = [passage.votes[0], passage.votes[-1]]
        if passage.part > 1:
            debug["part"] = passage.part
    path = f"term{term}/proceedings/{sitting}/{speech.date}/transcripts"
    return {
        "speechIndex": index,
        "originTextID": origin,
        "sourceURI": f"{API}/{path}/{statement.number}" if statement is not None else f"{API}/{path}/0{place}",
        "date": speech.date,
        "agendaItem": dict(item),
        "dateStart": _iso(speech.start),
        "dateEnd": _iso(speech.end),
        "people": list(people.values()),
        "textBody": body,
        "debug": debug,
    }


def load_nlp(spacy_model: str):
    """The sentence splitter: the Polish model without the parts sentence boundaries do not need."""
    import spacy
    logger.info(f"Loading spaCy model {spacy_model}")
    return spacy.load(spacy_model, exclude=["ner", "lemmatizer"])


def parse_sitting(sitting_doc: dict, days: list[dict], members_doc: Optional[dict], session: str, nlp) -> dict:
    """The proceedings document of one sitting from its record, its votes and the files of its days."""
    term, sitting = parse_session_key(session)
    members = Members(members_doc, term)
    votes = {int(v["votingNumber"]): v for v in sitting_doc.get("votings") or [] if v.get("votingNumber") is not None}
    record = sitting_doc.get("sitting") or {}

    chairs = Chairs(members)
    by_day = [day_speeches(day, votes, members, chairs) for day in sorted(days, key=lambda d: d["date"])]

    # The titles of the agenda items: as the statements head them, else as the
    # chair announces them, else as the votes name them.
    agenda = Agenda()
    every = [speech for speeches in by_day for speech in speeches]
    for speech in every:
        if speech.statement is not None:
            agenda.learn(speech.statement.item_number, speech.statement.item_title)
    for speech in every:
        for token in (speech.passage.tokens if speech.passage is not None else []):
            for m in _ANNOUNCEMENT_RE.finditer(token.text if token.kind == "text" else ""):
                agenda.learn(int(m.group(1)), m.group(2) or "")
    for vote in votes.values():
        m = _VOTE_ITEM_RE.match(vote.get("title") or "")
        if m:
            agenda.learn(int(m.group(1)), m.group(2))

    records: list[dict] = []
    for n, speeches in enumerate(by_day):
        items = assign_agenda(speeches, votes, agenda, first_day=n == 0)
        for speech, item in zip(speeches, items):
            records.append(speech_record(speech, item, len(records) + 1, nlp,
                                         session=session, term=term, sitting=sitting))

    statements = sum(1 for r in records if r["debug"]["kind"] == "statement")
    logger.info(f"[{session}] {len(days)} day(s): {statements} statements, "
                f"{len(records) - statements} passages of the chair, {len(votes)} votes")
    return {
        "meta": {
            "session": session,
            "sourceLabel": f"{sitting}. posiedzenie Sejmu {term}. kadencji",
            "sourceURI": f"{API}/term{term}/proceedings/{sitting}",
            "title": record.get("title"),
            "dates": sorted(record.get("dates") or [d["date"] for d in days]),
            "dateStart": records[0]["dateStart"] if records else None,
            "dateEnd": records[-1]["dateEnd"] if records else None,
            "processing": {"parse_proceedings": now_iso()},
        },
        "data": records,
    }


def _raw_days(config, session: str, sitting_doc: dict) -> list[Path]:
    return [config.raw_day(session, date) for date in sorted((sitting_doc.get("sitting") or {}).get("dates") or [])]


def parse_session(config, session: str, nlp) -> Path:
    term, _ = parse_session_key(session)
    sitting_doc = json.loads(config.raw_sitting(session).read_text(encoding="utf-8"))
    days = [json.loads(path.read_text(encoding="utf-8")) for path in _raw_days(config, session, sitting_doc)]
    members_file = config.raw_members(term)
    members_doc = json.loads(members_file.read_text(encoding="utf-8")) if members_file.exists() else None
    if members_doc is None:
        logger.warning(f"[{session}] no member list for term {term}: speakers carry no club")
    doc = parse_sitting(sitting_doc, days, members_doc, session, nlp)
    out = config.file(session, "proceedings", create=True)
    out.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    return out


def parse_proceedings(config, args) -> None:
    """Parse every session in scope whose parsed file is missing or older than one of its raw files."""
    nlp = None
    for session in config.sessions():
        raw = config.raw_sitting(session)
        out = config.file(session, "proceedings")
        if not in_scope(args, session) or not raw.exists():
            continue
        term, _ = parse_session_key(session)
        sources = [raw, config.raw_members(term), *_raw_days(config, session, json.loads(raw.read_text(encoding="utf-8")))]
        newest = max(path.stat().st_mtime for path in sources if path.exists())
        if out.exists() and out.stat().st_mtime >= newest and not getattr(args, "force", False):
            continue
        if nlp is None:
            from optv.parliaments import get_locale
            nlp = load_nlp(get_locale(PARLIAMENT_ID)["spacy_model"])
        parse_session(config, session, nlp)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", type=Path)
    parser.add_argument("--session", action="append", default=[], help="session key, e.g. 10068 (repeatable); default: all")
    parser.add_argument("--force", action="store_true", help="parse again what is already parsed")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    setup_logging(args.debug)
    args.limit_to_period = False
    args.limit_session = "^(" + "|".join(re.escape(s) for s in args.session) + ")$" if args.session else ""
    parse_proceedings(load_config(PARLIAMENT_ID, args.data_dir), args)


if __name__ == "__main__":
    main()
