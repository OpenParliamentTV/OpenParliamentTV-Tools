# Folketinget (DK)

This directory implements the Open Parliament TV pipeline for the meetings in the chamber of the Danish parliament (Folketinget). Committee meetings and consultations are not covered. Repo-wide context is in [docs/ADDING-A-PARLIAMENT.md](../../../docs/ADDING-A-PARLIAMENT.md); how this parliament's data shape fits the cross-parliament model is in [DATA-STRUCTURES.md](https://github.com/OpenParliamentTV/OpenParliamentTV-Architecture/blob/main/DATA-STRUCTURES.md).

## Data model

Two streams per meeting. The transcript is the spine: every speech, its text and its start and end clock times come from it. The media side is one recording per meeting.

- **Proceedings (the spine).** [`scraper/fetch.py`](scraper/fetch.py) reads the transcript XML of a meeting from the Folketing's open data FTP server (`ftp://oda.ft.dk/ODAXML/Referat/samling/{samling}/{samling}_M{number}_helemoedet.xml`). [`parsers/proceedings2json.py`](parsers/proceedings2json.py) turns it into speeches.
- **Media.** The same scraper finds the meeting in the podcast feed *Møder fra salen* (`mobiltv.ft.dk/feed/Salen`) and reads the Kaltura records the feed item leads to: the item's audio entry names the meeting's video entry, and that entry lists its renditions. [`parsers/media2json.py`](parsers/media2json.py) keeps one record per meeting: the moment the recording starts (the video entry's creation time), its length, the MP4 rendition the speeches are addressed in (the largest transcoded one up to 720 lines) and its MP3 rendition.

On disk: `original/proceedings/{session}-referat.xml`, `original/proceedings/{session}-referat.json` (the transcript's line in the server's directory listing and its status), `original/media/{session}-kaltura.json`; the parsed files are `{session}-proceedings.json` and `{session}-media.json`.

**Session keys and periods** ([`common.py`](common.py)). The Folketing numbers its meetings within a *samling*, the parliamentary year from October to October; a year with a general election has two. A samling has a five-digit code (`20261` for 2026-27, `20252` for the second samling of 2025-26), and a session key is `{samling}-{number:03d}`, e.g. `20261-007`. The Folketing does not number its terms; `--period` is the year a Folketing was elected (`2026`). A newly elected Folketing opens a samling of its own, so the term of a session is read from `TERM_FIRST_SAMLING`, which needs a new entry when a newly elected Folketing first meets. `session.number` is `(samling year - year of the term's first samling) * 1000 + number`.

**What a speech is.** The transcript records floor turns (`Tale`), each with its speaker and its start and end clock times; the turns follow each other without a gap. One speech is one floor turn, with these adjustments:

- A turn shorter than 15 seconds joins the speech before it, or the one after it when nothing precedes it in its agenda item. Most such turns are the chair giving the floor ("Ministeren.", "Værsgo."), so a speech usually ends with the chair's words after it. A break, a pause of more than 30 seconds and a change of agenda item (in the question time: the next question) end the joining.
- A break and the end of the meeting are turns without a speaker in the transcript; they are no speeches.
- The transcript prints an agenda item's heading between the turns, and the chair announces the item in those words at the start of the turn that follows. The heading's opening formula and title lines are therefore text of whoever is in the chair there, one sentence per line.

`debug.turns` says how many turns a speech holds, `debug.speechType` is the transcript's kind of speech (`Ordfører`), `debug.case` the case of the agenda item (`L`, `6`, `BEH1`). Text nobody speaks (who moved an item and when, a question as submitted, written announcements, the note of a break) is kept as `comment` blocks of one sentence each, and so is a paragraph that is an editorial note in square brackets. A speech whose own turn has no spoken text carries no text (`debug.textPending`): its transcription is not written yet.

The transcript breaks its lines at every full stop, also after abbreviations, so the parser joins a paragraph's lines and splits sentences with the spaCy model.

**Speakers.** A speaker carries the transcript's person id (`people[].originPersonID`), the party group as the Folketing abbreviates it, and for the chair and ministers the title the transcript gives them as `role`. Whoever presides is `president` ("Formanden") or `vice-president` (a deputy or an acting chair).

## Merge strategy

[`merger/merge_session.py`](merger/merge_session.py) joins by clock time; nothing is matched by content. A speech's place in the recording is its clock times minus the moment the recording starts. `media.videoFileURI` is the MP4 rendition with that range as media fragment (`#t=start,end`), `media.audioFileURI` the same range of the MP3 rendition, and `additionalInformation.startOffset`/`endOffset` repeat it. The range ends 1.5 seconds after the speech's end time, because the transcript's times tend to lie before the event (see Known limitations).

`media.sourcePage` is the meeting's page on the Folketing's web TV with the speech's start time as fragment (`#speech-130644`). That page has no address for a single speech that could be built from the transcript; the fragment only keeps the address unique per speech. `textContents[].sourceURI` is the Folketing's HTML copy of the transcript. `media.originMediaID` is the Kaltura video entry, shared by every speech of the meeting; the transcript has no id per speech.

A meeting whose clock times do not lie inside its recording is not merged: every range rests on the recording's start time.

## Running

```bash
# Named meetings: download, parse, merge, link speakers, align.
./optv/parliaments/DK/workflow.py --period=2026 <data_dir> \
    --session 20261-007 --session 20261-010 --limit-session '^(20261-007|20261-010)$' \
    --download-original --merge-speeches --link-entities --align-sentences

# Every meeting of the period that is missing or whose transcript was replaced.
./optv/parliaments/DK/workflow.py --period=2026 <data_dir> --download-original --merge-speeches
```

`--session <key>` (repeatable) names the meetings to download; without it the scraper lists the period's samlinger, one request each, and takes every meeting that has a transcript. `--limit-session <regex>` confines the download and every later stage. A download costs one directory listing per samling, one request per transcript that is new or replaced, and three Kaltura calls per recording still missing, plus one request for the feed and one for the Kaltura session. A meeting whose stored transcript is final and whose recording is stored costs none.

Build the list of speakers and factions once, and again when the Folketing's membership changes: `python -m optv.parliaments.DK.scraper.build_entity_dump <data_dir>` writes `metadata/entities.json` from Wikidata.

The Folketing revises a preliminary transcript until it is final. A meeting whose transcript was replaced by a different one is queued in `cache/dk-transcript-upgrades.txt`, and the workflow re-runs it with rebuild semantics on a run that merges. `meta.reportStatus` says whether a published meeting rests on the preliminary or the final transcript.

Aligning a meeting fetches its MP3 rendition once, with one request (about 60 MB per hour), and cuts the speeches from it.

## Access notes

- The open data FTP server is anonymous and part of the Folketing's documented open data. Its terms ask that use does not burden the service out of proportion.
- The podcast feed answers plain requests. The Kaltura calls (an anonymous widget session, the records of an entry and of its renditions) are Kaltura's public API; the Folketing does not document this use.
- The pages on `www.ft.dk` (the web TV page, the HTML transcript) answer automated requests with a Cloudflare challenge. The pipeline requests none of them; they are only linked.
- Terms of use: the manifest's `media.license` and `proceedings.license` name the Folketing's pages. The recordings may be shown but not altered, each use is to be accompanied by the licence and to name the source, and a speaker keeps the exclusive right to publish collections of their own contributions. The open data terms oblige a user of the transcripts to tell their own users whether a transcript is preliminary or final.

## Known limitations

- **Not validated.** No comparison of the published text with what is said in the recordings has been made beyond the spot checks named here, and alignment quality is unknown. Not ready for platform integration.
- **Scope.** The meetings in the chamber of the period 2026. A meeting gets a recording only while it is in the podcast feed, which holds about the last two years; without one it is not processed. The recording with sign-language interpretation that some meetings have as well is not used.
- **Every time range rests on the recording's start time.** It is taken from the creation time of the Kaltura video entry. In one meeting compared, that time equals the start time the Folketing's own player counts from to within a second. An entry whose creation time is not the start of its recording would shift every speech of the meeting, and nothing in the data shows it.
- **Speech boundaries are approximate.** In the one meeting measured, a speaker's first word comes a median 1.3 seconds after the transcript's start time (between 0.5 seconds before and 3.5 after), and the last word ends a median 0.7 seconds after the end time (up to 2 seconds). A clip therefore starts with the end of the turn before it and, with its 1.5 seconds of tail, often ends with the first syllables of the next one.
- **The chair's words are printed more fully than they are said.** The chair reads announcements (the bills introduced that day) in shortened form and an agenda item's heading in freer words. Sentence times in those speeches are not reliable.
- **A meeting's text changes after publication.** Transcripts are published preliminary and revised without notice until they are final. Showing readers which of the two a text is, as the open data terms ask, is not done anywhere yet.
- **Speeches in Greenlandic or Faroese.** While the transcript only notes that the transcription is in preparation, such a speech is published without text. How the finished transcription of such a speech comes out is untested.
- **Votes are not speeches of their own.** The chair conducts a vote within the turns of the agenda item; `agendaItem.type` does not mark them.
- **Period and session numbers do not fit the platform's slots.** `electoralPeriod.number` is a year, and `session.number` has four digits from a term's second samling on.
- **Speakers are linked by name.** A speaker the transcript names differently from Wikidata stays unlinked until Wikidata lists that name as an alias; a member whose Wikidata item has no membership statement is not in the list at all. Ministers carry no party group in the transcript, and members outside the groups (`UFG`) have no faction entity.
- **Untested paths.** A meeting that runs past midnight; a recording without an MP3 rendition, whose audio is then taken from the MP4 by transferring the whole video file.
- **No entity extraction.** The entity-fishing service in use does not support Danish, so `ner` is not among the supported stages.
