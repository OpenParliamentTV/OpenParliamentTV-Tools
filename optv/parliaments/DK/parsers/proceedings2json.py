"""Turn the transcript XML of a DK meeting into ``original/proceedings/{session}-proceedings.json``.

The transcript nests agenda items (``DagsordenPunkt``), in the question time the single questions (``DagsordenUnderpunkt``), and floor turns (``Tale``). A turn names its speaker and holds its text in one or more segments (``TaleSegment``) with start and end clock times. The turns of a meeting follow each other without a gap, so together they cover the meeting from its opening to its end.

One speech of the output is one floor turn, with these adjustments:

- A turn shorter than ``MIN_SPEECH_SECONDS`` is no speech of its own. It joins the speech before it, or the one after it when nothing precedes it in its agenda item. Most such turns are the chair giving the floor ("Ministeren.", "Værsgo."), so a speech usually ends with the chair's words after it.
- A break and the end of the meeting are turns without a speaker in the transcript. They are no speeches; a break ends the joining of short turns.

The transcript prints the heading of an agenda item between the turns. The chair announces the item in those words at the start of the turn that follows, so the heading's opening formula and its title lines (in bold) are text of whoever is in the chair there, one sentence per line.

Text nobody speaks is kept as ``comment`` blocks: the rest of a heading (who moved the item, and when), the wording of a question as submitted, written announcements, the note of a break. So is a paragraph that is an editorial note in square brackets. A speech whose own turn has no spoken text (not written yet, or only such a note) carries no text at all.

The transcript breaks its lines at every full stop, also after an abbreviation, so a paragraph's lines are joined and split into sentences again.

Run on its own: ``python -m optv.parliaments.DK.parsers.proceedings2json <data_dir> --session 20261-007``.
"""

import argparse
import datetime
import json
import logging
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from optv.shared.agenda_types import annotate_agenda_item, classify_dk
from optv.shared.cli import load_config, setup_logging
from optv.shared.meta import now_iso
from optv.shared.sentence_split import split_long_sentences

from ..common import in_scope, parse_session_key, samling_label
from ..scraper.fetch import COPENHAGEN, meeting_info

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

# A turn below this length joins a neighbouring speech.
MIN_SPEECH_SECONDS = 15
# Short turns join a speech only while it stays below this length, which lies
# under the aligner's default limit of 2400 s.
MAX_SPEECH_SECONDS = 1800
# Turns further apart than this are not joined: the time between them is not theirs.
GAP_SECONDS = 30

# The Folketing's HTML copy of a meeting's transcript.
TRANSCRIPT_PAGE = "https://www.ft.dk/forhandlinger/{samling}/{samling}M{number:03d}_{date}_{time}.htm"

# ``OratorRole`` of the turns that mark a break and the end of the meeting.
ROLE_BREAK = "Pause"
ROLE_END = "MødeSlut"
ROLE_CHAIR = "formand"
ROLE_MINISTER = "minister"

# The title of the agenda item the transcript files the chair's announcements under ("Punkt 0").
ANNOUNCEMENTS = "Meddelelser fra formanden"

_WS_RE = re.compile(r"\s+")
_NOTE_RE = re.compile(r"^\[.*\]$")
_ITEM_NUMBER_RE = re.compile(r"^\d+\)\s*")


# --------------------------------------------------------------------------- #
# XML access
# --------------------------------------------------------------------------- #

def _clean(text: str) -> str:
    return _WS_RE.sub(" ", text).strip()


def _paragraph(el) -> str:
    """The text of a paragraph (``Exitus``) or heading (``Rubrica``): its lines joined with spaces, the runs of a line as they are."""
    lines = ("".join(char.text or "" for char in line.iter("Char")) for line in el.iter("Linea"))
    return _clean(" ".join(lines))


def _paragraphs(container) -> list[str]:
    """Every paragraph and heading below ``container``, in order."""
    if container is None:
        return []
    return [p for p in (_paragraph(el) for el in container.iter() if el.tag in ("Exitus", "Rubrica")) if p]


def _opens_bold(exitus) -> bool:
    first = next(iter(exitus.iter("Char")), None)
    return first is not None and first.get("formaChar") == "Bold"


def _bold_paragraphs(container) -> list[str]:
    """The paragraphs directly in ``container`` that open with bold type: the lines of an agenda item's title."""
    return [_paragraph(exitus) for exitus in (container.findall("Exitus") if container is not None else [])
            if _opens_bold(exitus) and _paragraph(exitus)]


def _heading_paragraphs(punkt_tekst) -> list[tuple[str, bool]]:
    """The paragraphs of an agenda item's heading in order, each with whether the chair says it: the opening formula (``PreTekst``) and the title lines in bold."""
    result: list[tuple[str, bool]] = []
    for child in punkt_tekst if punkt_tekst is not None else []:
        if child.tag == "PreTekst":
            result.extend((p, True) for p in _paragraphs(child))
        elif child.tag == "Exitus":
            if _paragraph(child):
                result.append((_paragraph(child), _opens_bold(child)))
        else:
            result.extend((p, False) for p in _paragraphs(child))
    return result


def _time(value: Optional[str]) -> Optional[datetime.datetime]:
    """A clock time of the transcript as a time in Denmark. The transcript writes local times without a zone."""
    if not value or not value.strip():
        return None
    try:
        return datetime.datetime.fromisoformat(value.strip()).replace(tzinfo=COPENHAGEN)
    except ValueError:
        return None


def _iso(moment: Optional[datetime.datetime]) -> Optional[str]:
    return moment.isoformat(timespec="seconds") if moment else None


# --------------------------------------------------------------------------- #
# Speakers
# --------------------------------------------------------------------------- #

def chair_context(title: str) -> str:
    """The Stage 2 context of whoever is in the chair, from the title the transcript gives them ("Formanden", "Fjerde næstformand", "Den fg. formand")."""
    lowered = title.lower()
    if "aldersformand" in lowered:
        return "interim-president"
    if "næstformand" in lowered or "fg." in lowered or "fungerende" in lowered:
        return "vice-president"
    return "president"


def person_from(tale) -> Optional[dict]:
    """A Stage 2 person from a turn's speaker, ``None`` for a turn nobody speaks."""
    meta = tale.find("Taler/MetaSpeakerMP")
    if meta is None:
        return None
    role = _clean(meta.findtext("OratorRole") or "")
    first = _clean(meta.findtext("OratorFirstName") or "")
    last = _clean(meta.findtext("OratorLastName") or "")
    if role in (ROLE_BREAK, ROLE_END) or not (first or last):
        return None
    person = {"type": "memberOfParliament", "label": f"{first} {last}".strip()}
    if first:
        person["firstname"] = first
    if last:
        person["lastname"] = last
    # "Udenrigsministeren (Lars Løkke Rasmussen)", "Den fg. formand (Mikkel Dencker)", "Formanden".
    title = _clean(_paragraph(tale.find("Taler/TalerTitel")).split("(")[0]) if tale.find("Taler/TalerTitel") is not None else ""
    if role in (ROLE_CHAIR, ROLE_MINISTER) and title:
        person["role"] = title
    group = _clean(meta.findtext("GroupNameShort") or "")
    if group:
        person["faction"] = {"label": group}
    if meta.get("tingdokID"):
        person["originPersonID"] = meta.get("tingdokID")
    return person


# --------------------------------------------------------------------------- #
# Turns
# --------------------------------------------------------------------------- #

@dataclass
class Block:
    """Consecutive paragraphs of one kind: what a speaker says, or record text."""
    kind: str                                   # "speech" or "comment"
    paragraphs: list[str]
    speaker: Optional[dict] = None
    context: Optional[str] = None               # the chair's context, when the speaker is in the chair
    heading: bool = False                       # the heading of an agenda item or of a question

    @property
    def spoken(self) -> bool:
        return self.kind == "speech" and self.speaker is not None


@dataclass
class Turn:
    """One floor turn of the transcript."""
    start: datetime.datetime
    end: datetime.datetime
    speaker: dict
    context: Optional[str]                      # set when the speaker is in the chair
    agenda: dict
    blocks: list[Block] = field(default_factory=list)
    speech_type: str = ""                       # the transcript's kind of speech ("Ordfører")
    case: dict = field(default_factory=dict)

    @property
    def seconds(self) -> float:
        return (self.end - self.start).total_seconds()

    @property
    def has_spoken_text(self) -> bool:
        return any(b.spoken for b in self.blocks)


BREAK = object()


def _text_blocks(tale, speaker: Optional[dict], context: Optional[str]) -> list[Block]:
    """The text of a turn as blocks: the speaker's paragraphs, and the editorial notes among them as record text."""
    blocks: list[Block] = []
    for segment in tale.findall("TaleSegment"):
        for group in segment.findall("TekstGruppe"):
            for exitus in group.findall("Exitus"):
                paragraph = _paragraph(exitus)
                if not paragraph:
                    continue
                kind = "comment" if speaker is None or _NOTE_RE.match(paragraph) else "speech"
                if blocks and blocks[-1].kind == kind:
                    blocks[-1].paragraphs.append(paragraph)
                elif kind == "speech":
                    blocks.append(Block("speech", [paragraph], speaker, context))
                else:
                    blocks.append(Block("comment", [paragraph]))
    return blocks


def _turn_times(tale) -> tuple[Optional[datetime.datetime], Optional[datetime.datetime]]:
    segments = tale.findall("TaleSegment")
    if not segments:
        return None, None
    start = _time(segments[0].findtext("MetaSpeechSegment/StartDateTime"))
    end = _time(segments[-1].findtext("MetaSpeechSegment/EndDateTime"))
    return start, end


# --------------------------------------------------------------------------- #
# Agenda
# --------------------------------------------------------------------------- #

def _case(meta) -> dict:
    """The case an agenda item is about, as the transcript names it: type, number and stage (``L``, ``6``, ``BEH1``)."""
    case = {}
    for key, name in (("type", "FTCaseType"), ("number", "FTCaseNumber"), ("stage", "FTCaseStage")):
        value = _clean(meta.findtext(name) or "") if meta is not None else ""
        if value:
            case[key] = value
    return case


def agenda_item(punkt) -> tuple[dict, dict]:
    """The agenda item of a ``DagsordenPunkt`` and its case."""
    meta = punkt.find("MetaFTAgendaItem")
    number = _clean(meta.findtext("ItemNo") or "") if meta is not None else ""
    title = _clean(meta.findtext("ShortTitle") or "") if meta is not None else ""
    case = _case(meta)
    if number in ("", "0"):
        # The chair's announcements at the opening and at the end of a meeting.
        headings = [_paragraph(r) for r in punkt.findall("Aktivitet/Rubrica")]
        title = next((h for h in headings if h), ANNOUNCEMENTS)
    official = " ".join(_bold_paragraphs(punkt.find("PunktTekst")))
    official = _ITEM_NUMBER_RE.sub("", official) or title
    item = {"officialTitle": official, "title": title, "id": number or "0"}
    annotate_agenda_item(item, *classify_dk(case.get("type"), title))
    return item, case


def sub_agenda_item(sub, parent: dict) -> tuple[dict, dict]:
    """The agenda item of a ``DagsordenUnderpunkt`` (one question of the question time) and its case."""
    meta = sub.find("MetaFTAgendaSubItem")
    number = _clean(meta.findtext("SubItemNo") or "") if meta is not None else ""
    title = _clean(meta.findtext("ShortTitle") or "") if meta is not None else ""
    title = title or parent["title"]
    case = _case(meta)
    item = {"officialTitle": title, "title": title, "id": f"{parent['id']}.{number}" if number else parent["id"]}
    native, core = classify_dk(case.get("type"), title)
    annotate_agenda_item(item, native or parent.get("nativeType"), core if native else parent["type"])
    return item, case


# --------------------------------------------------------------------------- #
# From the transcript to turns
# --------------------------------------------------------------------------- #

def _tale_items(tale, agenda: dict, case: dict) -> list:
    """What a ``Tale`` contributes to the sequence: a turn, or for a turn nobody speaks its text as record text (and ``BREAK`` for a break)."""
    meta = tale.find("Taler/MetaSpeakerMP")
    role = _clean(meta.findtext("OratorRole") or "") if meta is not None else ""
    speaker = person_from(tale)
    start, end = _turn_times(tale)
    if speaker is None:
        items: list = list(_text_blocks(tale, None, None))
        if role == ROLE_BREAK:
            items.append(BREAK)
        return items
    if start is None:
        logger.warning(f"a turn of {speaker['label']} has no start time, skipped")
        return []
    title = _paragraph(tale.find("Taler/TalerTitel")) if tale.find("Taler/TalerTitel") is not None else ""
    context = chair_context(title) if role == ROLE_CHAIR else None
    turn = Turn(start, end or start, speaker, context, agenda, _text_blocks(tale, speaker, context),
                speech_type=_clean(_paragraph(tale.find("TaleType"))) if tale.find("TaleType") is not None else "",
                case=case)
    return [turn]


def _chair_of(tale) -> tuple[Optional[dict], Optional[str]]:
    """The speaker of a turn and their context when they are in the chair, else ``(None, None)``."""
    if tale is None:
        return None, None
    meta = tale.find("Taler/MetaSpeakerMP")
    speaker = person_from(tale)
    if speaker is None or meta is None or _clean(meta.findtext("OratorRole") or "") != ROLE_CHAIR:
        return None, None
    title = tale.find("Taler/TalerTitel")
    return speaker, chair_context(_paragraph(title) if title is not None else "")


def heading_blocks(punkt) -> list[Block]:
    """The heading of an agenda item as blocks: what the chair says of it when the item's first turn is the chair's, the rest as record text."""
    chair, context = _chair_of(next(punkt.iter("Tale"), None))
    blocks: list[Block] = []
    for paragraph, said in _heading_paragraphs(punkt.find("PunktTekst")):
        kind = "speech" if said and chair is not None else "comment"
        if blocks and blocks[-1].kind == kind:
            blocks[-1].paragraphs.append(paragraph)
        elif kind == "speech":
            blocks.append(Block("speech", [paragraph], chair, context, heading=True))
        else:
            blocks.append(Block("comment", [paragraph], heading=True))
    return blocks


def meeting_sequences(root) -> tuple[list[list], Optional[datetime.datetime]]:
    """Per agenda item of the transcript its turns in order, with the record text between them (``Block``) and the breaks (``BREAK``); and the time the meeting ended."""
    sequences: list[list] = []
    ended: Optional[datetime.datetime] = None
    for punkt in root.findall("DagsordenPunkt"):
        agenda, case = agenda_item(punkt)
        sequence: list = list(heading_blocks(punkt))
        for activity in punkt.findall("Aktivitet"):
            for child in activity:
                if child.tag == "Tale":
                    sequence.extend(_tale_items(child, agenda, case))
                elif child.tag == "DagsordenUnderpunkt":
                    sub_agenda, sub_case = sub_agenda_item(child, agenda)
                    sub_heading = _paragraphs(child.find("PunktTekst"))
                    if sub_heading:
                        sequence.append(Block("comment", sub_heading, heading=True))
                    for tale in child.findall("Tale"):
                        sequence.extend(_tale_items(tale, sub_agenda, sub_case))
        for tale in punkt.iter("Tale"):
            meta = tale.find("Taler/MetaSpeakerMP")
            if meta is not None and _clean(meta.findtext("OratorRole") or "") == ROLE_END:
                ended = _turn_times(tale)[0] or ended
        sequences.append(sequence)
    return sequences, ended


def close_open_turns(sequences: list[list], ended: Optional[datetime.datetime]) -> None:
    """Give a turn without an end time the start of the turn after it, the last one the end of the meeting."""
    turns = [item for sequence in sequences for item in sequence if isinstance(item, Turn)]
    for turn, following in zip(turns, [*turns[1:], None]):
        if turn.end <= turn.start:
            limit = following.start if following is not None else ended
            if limit is not None and limit > turn.start:
                turn.end = limit


# --------------------------------------------------------------------------- #
# From turns to speeches
# --------------------------------------------------------------------------- #

@dataclass
class Speech:
    """Turns that go into one Stage 2 speech; ``lead`` is the turn that gives it its speaker."""
    lead: Turn
    turns: list[Turn]
    comments_before: list[Block] = field(default_factory=list)

    @property
    def start(self) -> datetime.datetime:
        return self.turns[0].start

    @property
    def end(self) -> datetime.datetime:
        return max(t.end for t in self.turns)

    def blocks(self) -> list[Block]:
        return [*self.comments_before, *(b for t in self.turns for b in t.blocks)]


def group_turns(sequence: list, *, min_seconds: float = MIN_SPEECH_SECONDS,
                max_seconds: float = MAX_SPEECH_SECONDS, gap_seconds: float = GAP_SECONDS) -> list[Speech]:
    """The speeches of one agenda item of the transcript.

    A turn of at least ``min_seconds`` starts a speech. Shorter turns join the speech before them; where none precedes, they wait for the next one and open it. A break, a pause longer than ``gap_seconds`` and a change of agenda item (from one question of the question time to the next) end the joining.
    """
    speeches: list[Speech] = []
    current: Optional[Speech] = None
    waiting: list[Turn] = []             # short turns with no speech before them
    headings: list[Block] = []           # record text for the speech that comes next

    def start_speech(lead: Turn, turns: list[Turn]) -> Speech:
        nonlocal headings
        speech = Speech(lead, turns, headings)
        headings = []
        speeches.append(speech)
        return speech

    def flush_waiting() -> None:
        nonlocal waiting
        if waiting:
            start_speech(max(waiting, key=lambda t: t.seconds), waiting)
            waiting = []

    for item in sequence:
        if item is BREAK:
            flush_waiting()
            current = None
            continue
        if isinstance(item, Block):
            if item.heading or current is None:
                if waiting and not item.heading:
                    waiting[-1].blocks.append(item)
                else:
                    headings.append(item)
            else:
                current.turns[-1].blocks.append(item)
            continue
        turn: Turn = item
        last = waiting[-1] if waiting else (current.turns[-1] if current else None)
        if last is not None and (turn.agenda["id"] != last.agenda["id"]
                                 or (turn.start - last.end).total_seconds() > gap_seconds):
            flush_waiting()
            current = None
        if turn.seconds >= min_seconds:
            current = start_speech(turn, [*waiting, turn])
            waiting = []
        elif current is not None and (turn.end - current.start).total_seconds() <= max_seconds:
            current.turns.append(turn)
        else:
            current = None
            waiting.append(turn)
    flush_waiting()
    if headings and speeches:
        # Record text after the last turn (the note that the meeting is closed).
        speeches[-1].turns[-1].blocks.extend(headings)
    return speeches


# --------------------------------------------------------------------------- #
# Stage 2 shape
# --------------------------------------------------------------------------- #

def _sentencize(nlp, paragraphs: list[str]) -> list[list[str]]:
    result = []
    for doc in nlp.pipe(paragraphs):
        sentences = [s.text.strip() for s in doc.sents if s.text.strip()]
        result.append(split_long_sentences(sentences) or [doc.text.strip()])
    return result


def _split_blocks(nlp, blocks: list[Block]) -> list[list[list[str]]]:
    """The sentences of every paragraph of every block, split in one pass over the model. A paragraph of record text and a line of a heading stay one sentence."""
    spoken = [p for b in blocks if b.spoken and not b.heading for p in b.paragraphs]
    sentences = iter(_sentencize(nlp, spoken))
    return [[next(sentences) if b.spoken and not b.heading else [p] for p in b.paragraphs] for b in blocks]


def _person_key(person: dict) -> str:
    return person.get("originPersonID") or person["label"]


def speech_record(speech: Speech, index: int, nlp) -> dict:
    """One speech in the shape the merger completes: people, text blocks and times."""
    lead = speech.lead
    main_key = _person_key(lead.speaker)
    main_status = lead.context or "main-speaker"

    people: dict[str, dict] = {main_key: {**lead.speaker, "context": main_status}}
    body: list[dict] = []
    # Without spoken text of its own turn a speech has no text: what the chair
    # says after it would otherwise stand for the whole clip.
    blocks = speech.blocks() if lead.has_spoken_text else []
    for block, sentences in zip(blocks, _split_blocks(nlp, blocks)):
        if not block.spoken:
            speaker_label, status = None, None
        else:
            key = _person_key(block.speaker)
            if key == main_key:
                status = main_status
            else:
                status = block.context or "speaker"
                people.setdefault(key, {**block.speaker, "context": status})
            speaker_label = block.speaker["label"]
        for paragraph_sentences in sentences:
            body.append({
                "type": "speech" if block.spoken else "comment",
                "speaker": speaker_label,
                "speakerstatus": status,
                "sentences": [{"text": s} for s in paragraph_sentences],
            })

    debug: dict = {"turns": len(speech.turns)}
    if lead.speech_type:
        debug["speechType"] = lead.speech_type
    if lead.case:
        debug["case"] = dict(lead.case)
    if not lead.has_spoken_text:
        debug["textPending"] = True
    return {
        "speechIndex": index,
        "agendaItem": dict(lead.agenda),
        "dateStart": _iso(speech.start),
        "dateEnd": _iso(speech.end),
        "people": list(people.values()),
        "textBody": body,
        "debug": debug,
    }


def load_nlp(spacy_model: str):
    """The sentence splitter: the Danish model without the parts sentence boundaries do not need."""
    import spacy
    logger.info(f"Loading spaCy model {spacy_model}")
    return spacy.load(spacy_model, exclude=["ner", "lemmatizer"])


def transcript_page(info: dict) -> Optional[str]:
    """The address of the Folketing's HTML copy of the transcript, from the meeting's scheduled start."""
    scheduled = info.get("date") or ""
    if len(scheduled) < 16:
        return None
    return TRANSCRIPT_PAGE.format(samling=info["samling"], number=info["number"],
                                  date=scheduled[:10], time=scheduled[11:16].replace(":", ""))


def parse_transcript(xml: bytes, session: str, nlp) -> dict:
    """The proceedings document of one meeting from its transcript XML."""
    root = ET.fromstring(xml)
    info = meeting_info(xml)
    sequences, ended = meeting_sequences(root)
    close_open_turns(sequences, ended)

    speeches: list[Speech] = []
    turns = 0
    for sequence in sequences:
        turns += sum(1 for item in sequence if isinstance(item, Turn))
        speeches.extend(group_turns(sequence))
    records = [speech_record(s, i, nlp) for i, s in enumerate(speeches, start=1)]

    samling, number = parse_session_key(session)
    start = datetime.datetime.fromisoformat(records[0]["dateStart"]) if records else _time(info.get("date"))
    end = ended or (datetime.datetime.fromisoformat(records[-1]["dateEnd"]) if records else None)
    without_text = sum(1 for r in records if not r["textBody"])
    logger.info(f"[{session}] {turns} turns in the transcript, {len(records)} speeches"
                + (f", {without_text} without text" if without_text else ""))
    return {
        "meta": {
            "session": session,
            "sourceLabel": f"Folketinget {samling_label(samling)}, {number}. møde",
            "sourceURI": transcript_page(info),
            "transcript": {"status": info["status"], "scheduled": _iso(_time(info.get("date")))},
            "dateStart": _iso(start),
            "dateEnd": _iso(end),
            "processing": {"parse_proceedings": now_iso()},
        },
        "data": records,
    }


def parse_session(config, session: str, nlp) -> Path:
    doc = parse_transcript(config.raw_transcript(session).read_bytes(), session, nlp)
    out = config.file(session, "proceedings", create=True)
    out.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    return out


def parse_proceedings(config, args) -> None:
    """Parse the transcript of every session in scope whose parsed file is missing or older than the transcript."""
    nlp = None
    for session in config.sessions():
        raw = config.raw_transcript(session)
        out = config.file(session, "proceedings")
        if not in_scope(args, session) or not raw.exists():
            continue
        if out.exists() and out.stat().st_mtime >= raw.stat().st_mtime and not getattr(args, "force", False):
            continue
        if nlp is None:
            from optv.parliaments import get_locale
            nlp = load_nlp(get_locale(PARLIAMENT_ID)["spacy_model"])
        parse_session(config, session, nlp)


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
    parse_proceedings(load_config(PARLIAMENT_ID, args.data_dir), args)


if __name__ == "__main__":
    main()
