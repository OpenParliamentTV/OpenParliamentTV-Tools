# Sejm RP (PL)

This directory implements the Open Parliament TV pipeline for the sittings of the Sejm, the lower house of the Polish parliament. The Senate is not covered. Repo-wide context is in [docs/ADDING-A-PARLIAMENT.md](../../../docs/ADDING-A-PARLIAMENT.md); how this parliament's data shape fits the cross-parliament model is in [DATA-STRUCTURES.md](https://github.com/OpenParliamentTV/OpenParliamentTV-Architecture/blob/main/DATA-STRUCTURES.md).

## Data model

Everything comes from the Sejm API (`api.sejm.gov.pl`). The record of the sitting is the spine: every speech, its text and its start and end clock times come from it. The transmissions add the video.

- **Proceedings (the spine).** [`scraper/fetch.py`](scraper/fetch.py) reads, per sitting day, the list of statements (*wypowiedzi*) and the text of every statement that was spoken, one request each, and per sitting its record and its votes with the time of each. [`parsers/proceedings2json.py`](parsers/proceedings2json.py) turns them into speeches.
- **Media.** The same scraper reads the transmissions of each sitting day and keeps those from the plenary hall. A transmission has a stream address (HLS) and a page on the Sejm's site. [`parsers/media2json.py`](parsers/media2json.py) keeps the transmissions whose title names the sitting: the API files other events in the plenary hall under the same type, and two sittings can meet on one date.
- **Members.** The list of the term's members with their clubs, for the speakers' factions and ids.

On disk: `original/proceedings/{session}-{date}-transcripts.json` (one per sitting day: the list and the statement texts as the HTML the API returns), `original/proceedings/{session}-sitting.json` (record and votes), `original/proceedings/term{N}-members.json`, `original/media/{session}-videos.json`; the parsed files are `{session}-proceedings.json` and `{session}-media.json`.

**Session keys and periods** ([`common.py`](common.py)). A session is one sitting (*posiedzenie*) with all its days, mostly two to four. The Sejm numbers its sittings through a term (*kadencja*): a session key is the term and the three-digit sitting number, e.g. `10068`, `--period` is the term, and `session.number` is the sitting number. The API's clock times carry no zone; they are times in Poland and are written with their UTC offset.

**What a speech is.** The record of a sitting day has two kinds of text. A statement is what one speaker says from the rostrum; the list gives its speaker and its start and end time, and its text is a document of its own. Everything the chair says is in statement 0, the course of the day: one text with a link at the place of each statement and a link to the result of each vote. Statement 0 has no times of its own, but what stands between two statements was said between the end of the one and the start of the other, and every vote has a clock time.

- A statement is one speech, from its start to its end time. Lines inside it that name another speaker (the chair interrupting, an answer from the floor) change the speaker of the text that follows.
- What the chair says after a statement stays in that speech when it is short: fewer than 30 words, or more words than three a second for the time until the next statement. The speech then ends 4 seconds and 0.6 seconds per word later, at most where the next statement starts.
- A longer passage of the chair is a speech of its own, from the end of the statement before it to the start of the one after it. So is every passage in which the chair conducts a vote.
- A passage with votes is cut after the result of a vote: where the votes turn to another agenda item, where the chair turns to another item after the last vote, and so that no part is longer than 15 minutes. A cut lies 8 seconds after the vote's time (`debug.votes` names the first and last vote of a part, `debug.part` its place).
- A break ends a passage. The record names breaks to the minute, so the part before a break ends within the minute after the one it names and the part after it starts in the minute it names. The record's break times are not always right; a break never begins before the result of the vote that precedes it was read out. A few words after a break open the statement that follows.
- A statement whose end time in the list is unusable (before its start, or long after the next statement began) ends where its length suggests, at 1.6 words a second (`debug.endEstimated`). A statement without any times stays in the chair's passage it stands in (`debug.untimedStatements`).

Statements handed in in writing (*wystąpienia niewygłoszone*) were not spoken and are left out. Notes of the record in parentheses (applause, interjections, the bell, who presides) are `comment` blocks of one sentence each; what a speaker reads out in parentheses (`(druki nr 12 i 34)`) stays in the sentence.

**Agenda items.** A statement names its item by number and title. A passage of the chair with votes belongs to the item its votes name and has the type `voting`; any other passage belongs to the item the chair announces in it, else to the item of the speech before it. `agendaItem.id` is the item's number in the sitting's agenda. What is said outside the numbered items carries no id: the statements at the end of a day under their own heading (`Oświadczenia`), the passage that opens the sitting (`Otwarcie posiedzenia`) or a later day (`Wznowienie posiedzenia`), and formal motions (`Sprawy porządkowe`); the last three titles are this parser's.

## Merge strategy

[`merger/merge_session.py`](merger/merge_session.py) joins by sitting day and clock time; nothing is matched by content. `media.videoFileURI` is the stream address of the day's transmission with the speech's start and end as `start` and `stop`, in milliseconds since 1970, which the stream server cuts out. `media.sourcePage` is the transmission's page on the Sejm's site; the page has no address for a speech, so the speech's start time is appended as a fragment to keep the address unique. `media.originMediaID` is the transmission's id, shared by the speeches of a day.

`textContents[].sourceURI` is the address of the statement's text in the API, `textContents[].originTextID` the day and the statement number (`2026-11-05/17`); a passage of the chair is addressed in statement 0 at the statement it follows (`2026-11-05/0#017`, with `-2`, `-3` for further parts). There is no joint id.

What can be wrong is a time of the list. A speech with more text than could be spoken in its time range (over 25 characters a second), a statement with a long range and almost no text, and a statement whose end time was estimated are marked with `debug.confidence` 0.5 and a `debug.confidenceReason`.

## Running

```bash
# Named sittings: download, parse, merge, link speakers, align.
./optv/parliaments/PL/workflow.py --period=10 <data_dir> \
    --session 10049 --session 10068 --limit-session '^(10049|10068)$' \
    --download-original --merge-speeches --link-entities --align-sentences
```

`--session <key>` (repeatable) names the sittings to download. Without it the scraper lists the term's sittings and takes every one that has ended, confined by `--limit-session <regex>`, which also confines every later stage. A sitting costs one request per spoken statement, 150 to 400 a sitting day, spaced 1.5 seconds apart; a download without `--session` or `--limit-session` therefore fetches the whole term, about 200 sitting days and tens of thousands of requests. A sitting that is stored completely is skipped without a request, and an interrupted day continues with the statements it lacks.

Build the list of speakers and factions once, and again when the Sejm's membership changes: `python -m optv.parliaments.PL.scraper.build_entity_dump <data_dir>` writes `metadata/entities.json` from Wikidata (two queries) and the stored member list. Wikidata does not record the Sejm's member ids, so the builder joins the list's members to Wikidata's by name and date of birth and gives each person the member's id; a speaker who is a member is then linked by id.

## Access notes

- The API is documented (`api.sejm.gov.pl`, with an OpenAPI specification) and needs no registration. Now and then it leaves a request unanswered; the scraper gives up on a request after 20 seconds and asks again.
- The pages of `sejm.gov.pl`, the transmission pages among them, turn automated requests away. Nothing here reads them.
- The stream address and its `start` and `stop` parameters are what the API itself returns for a whole transmission; that other values cut out a part is not documented. The address answers with redirects to a playlist of four video renditions. The align stage fetches the sound alone (`index-f1-a1.m3u8`, a name of the server's naming scheme that the playlist does not list) and falls back to the smallest rendition; segments are two seconds long, 1,800 an hour of speech.

## Known limitations

- **Not validated.** No comparison of the published text with what is said in the recording has been made, and alignment quality is unknown. Not ready for platform integration.
- **Scope.** The Sejm's sittings of the 10th term. A sitting of several days is one session, which makes sessions large: 20 to 50 hours of recording and several hundred speeches.
- **The chair's passages are timed by their neighbours.** A passage of the chair runs from the end of one statement to the start of the next, however little of that time the chair speaks, and the list's times are accurate to a few seconds only. The first passage of a day starts at the full minute the record names.
- **The cut after a vote is an estimate.** That the API's time of a vote is the moment its result is known, and that the chair needs 8 seconds to read it out, is an assumption that has not been checked against the recording.
- **Votes are not speeches of their own.** A passage of votes on one agenda item is one speech of the chair, up to 15 minutes long.
- **Long statements are not cut.** A statement longer than the aligner's limit of 40 minutes gets no sentence times (`debug.alignSkip`).
- **Clubs are today's.** The member list gives the club a member belongs to now, not the one at the time of the speech.
- **Speakers outside the Sejm are linked by name, and few of them are.** Members are linked by the Sejm's member id; a member whose Wikidata item has no membership statement is not in the entity list. Ministers and secretaries of state who are no members depend on Wikidata recording their office, which it does for few, so most undersecretaries of state stay unlinked.
- **One circle has no faction link.** The club list in `build_entity_dump.py` has no Wikidata item for the circle Demokracja Bezpośrednia; a new club or circle needs an entry there.
- **The link to the Sejm's site opens the day's transmission, not the speech.**
- **A later correction of the record is not noticed.** A sitting that is stored is not asked for again without `--force`.
- **No entity extraction.** The entity-fishing service in use has no Polish knowledge base loaded, so `ner` is not among the supported stages.
