"""Reads a Content Hub ticket for the Content Checker (read only, never writes).

An editor pastes a ticket link. This file finds:
- the ticket's subjects (from the "Subjects" relation to WK Subject Database,
  whose pages have a "Subject ID" number),
- for each subject, the draft versions editors wrote in the ticket's tables:
    * meanings and readings: one column per version ("NEW", "NEW 2 (Adam …)"),
    * mnemonics / explanations / hints: one row per version
      ("NEW", "NEW 2", "NEW 3 (Adam …) L mnemonic"), or the AI snapshot's
      "NEW Meaning mnemonic" rows,
    * context sentences: rows "NEW 1", "NEW 2"… are separate NEW sentences;
      "CURRENT" rows are kept unless they say "remove",
    * collocations: the "Patterns of Use | Common Word Combinations |
      Translation" table.
Every column or row name that is not the current content (CURRENT, Meanings,
Messages, Notes…) is a draft version: "NEW", "NEW 2", "#2", "Draft 2", "Option A"…
("#2" is read as "NEW 2"; other names stay as written.)

Colored code in Notion becomes WK markup (pink = kanji, blue = radical,
purple = vocabulary, gray/none = reading), and Japanese text becomes <ja>…</ja>,
so the Content Checker can show and check it like WaniKani text.

Tickets with several subjects: tables are given to the subject whose
"Subject: …" line or snapshot toggle ("Vocabulary 冷える as of …") they are under.
"""

import re
import time

import notion_plan

TAG_BY_COLOR = {"blue": "radical", "pink": "kanji", "purple": "vocabulary"}
MEANING_KINDS = ["primary", "alternative", "allowed", "warned", "blocked"]
JAPANESE = re.compile(r"[぀-ヿ㐀-鿿ｦ-ﾟ々〆〜ー]+(?:[、。！？「」『』・぀-ヿ㐀-鿿々〆〜ー]*[぀-ヿ㐀-鿿々〆〜ー])?")
FIELD_WORDS = [
    ("meaning_hint", ("meaning hint",)),
    ("reading_hint", ("reading hint",)),
    ("meaning_mnemonic", ("meaning explanation", "meaning mnemonic")),
    ("reading_mnemonic", ("reading explanation", "reading mnemonic")),
]
MAX_BLOCKS = 1500


class TicketError(Exception):
    pass


def page_id_from(text):
    """The page id from a Notion link ("…?p=<id>" wins over the database id) or a bare id."""
    text = (text or "").strip()
    match = re.search(r"[?&]p=([0-9a-f]{32})", text) or re.search(r"([0-9a-f]{32})(?:[?#]|$)", text.replace("-", ""))
    if not match:
        match = re.search(r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", text)
    if not match:
        raise TicketError("That doesn't look like a Notion ticket link.")
    return match.group(1).replace("-", "")


_last_call = [0.0]


def _call(method, path, body=None):
    """One Notion request. Keeps to about 3 requests a second (Notion's limit, and the same key
    is used by the Content Ticket Helper), and waits as long as Notion asks when it answers 429."""
    token = notion_plan.getenv("NOTION_TOKEN")
    if not token:
        raise TicketError("Notion is not connected (NOTION_TOKEN is not set).")
    for attempt in range(5):
        wait = 0.34 - (time.time() - _last_call[0])
        if wait > 0:
            time.sleep(wait)
        _last_call[0] = time.time()
        response = notion_plan.requests.request(
            method, f"https://api.notion.com/v1/{path}", json=body, timeout=30,
            headers={"Authorization": f"Bearer {token}", "Notion-Version": notion_plan.NOTION_VERSION,
                     "Content-Type": "application/json"})
        if response.status_code == 429 and attempt < 4:
            time.sleep(min(float(response.headers.get("Retry-After") or 2), 20))
            continue
        if response.status_code != 200:
            if response.status_code == 429:
                raise TicketError("Notion is busy right now. Please try again in a minute.")
            raise TicketError(f"Notion answered {response.status_code}: {response.text[:200]}")
        return response.json()
    raise TicketError("Notion is busy right now. Please try again in a minute.")


def _children(block_id, counter):
    out, cursor = [], None
    while True:
        path = f"blocks/{block_id}/children?page_size=100" + (f"&start_cursor={cursor}" if cursor else "")
        data = _call("GET", path)
        out += data.get("results", [])
        counter[0] += len(data.get("results", []))
        if counter[0] > MAX_BLOCKS:
            raise TicketError("This ticket is too long to read.")
        if not data.get("has_more"):
            return out
        cursor = data.get("next_cursor")


# ---------- rich text → plain text / WK markup ----------

def plain(rich):
    return "".join(piece.get("plain_text", "") for piece in rich or [])


def markup(rich):
    """Notion rich text → WK markup: colored code becomes <kanji>…</kanji> etc.,
    other Japanese text becomes <ja>…</ja>."""
    out = []
    for piece in rich or []:
        text = piece.get("plain_text", "")
        notes = piece.get("annotations", {})
        if notes.get("code") and text.strip():
            color = (notes.get("color") or "default").replace("_background", "")
            tag = TAG_BY_COLOR.get(color, "reading")
            out.append(f"<{tag}>{text}</{tag}>")
        else:
            out.append(JAPANESE.sub(lambda m: f"<ja>{m.group(0)}</ja>", text))
    return "".join(out).replace("’", "'").replace("‘", "'").replace("“", '"').replace("”", '"').strip()


# ---------- versions ----------

# Column / row names that are NOT a draft version (the current content, or extra info).
NOT_A_VERSION = re.compile(
    r"^(current|currently|now|old|before|wk|wanikani|on wk|live|meanings?|messages?|readings?|kind|type|"
    r"notes?|comments?|memo|jp|eng|en|ja|japanese|english|translation|status|level|source|reason)$", re.I)


FIELD_NAME = re.compile(r"^(?:(?:meaning|reading)s?\s*)?(?:mnemonic|hint|explanation)s?\b|^(?:meanings?|messages?|readings?)\b", re.I)


def _clean_note(text):
    note = re.sub(r"(\d{4}-\d{2}-\d{2})T[\d:.+\-]+", r"\1", text or "")   # date mentions: day only
    note = re.sub(r"[()（）]", " ", note)
    return " ".join(note.split()).strip(" -–:：·")


def version_of(label, any_name=True):
    """The draft version a column or row name stands for, as (name, note); None if it is the current content.

    "NEW" / "NEW 1" → "NEW";  "NEW 2", "#2", "新 2", "NEW ２" → "NEW 2";  "NEW B" → "NEW B".
    Field words after NEW are ignored, so "NEW Mnemonic 2 (Adam) - FINAL" and "NEW Hint 2 - FINAL"
    are both version "NEW 2". A NEW without a number keeps its description in the name, so
    "NEW Mnemonic - cactus prototype" and "NEW Mnemonic - cactus V2" stay two versions.
    With any_name, every other name that isn't the current content ("Draft 2", "Option A") is a
    version too, named as written; brackets become the note."""
    text = " ".join((label or "").split()).translate(str.maketrans("０１２３４５６７８９", "0123456789"))
    if not text:
        return None
    match = re.match(r"^(?:NEW|新)(?![a-z])(.*)$", text, re.I) or re.match(r"^#\s*(?=\d)(.*)$", text)
    if match:
        rest = match.group(1).strip()
        rest = FIELD_NAME.sub("", rest).strip()
        number = re.match(r"^(\d+|[A-Z])\b(.*)$", rest)
        if number:
            n, rest = number.group(1), number.group(2).strip()
            key = "NEW" if n == "1" else f"NEW {n}"
        else:
            key = "NEW"
        brackets = " ".join(re.findall(r"[(（](.*?)[)）]", rest))
        outside = re.sub(r"[(（].*?[)）]", " ", rest)
        outside = " ".join(outside.split()).strip(" -–:：·")
        if key == "NEW" and outside and not number:
            key = f"NEW – {outside[:40]}"     # "NEW – cactus prototype"
            outside = ""
        return key, _clean_note(f"{brackets} {outside}")
    if not any_name:
        return None
    head = re.sub(r"[(（].*?[)）]", "", text).strip(" :：-–→")
    first = re.split(r"[\s:：→]", head)[0] if head else ""
    if not head or NOT_A_VERSION.match(head) or NOT_A_VERSION.match(first) or first.lower() in ("current", "old"):
        return None
    return head[:40], _clean_note(" ".join(re.findall(r"[(（](.*?)[)）]", text)))


# ---------- parsing ----------

def _split_items(text):
    """"To Grow Cold, To Get Chilly\\nTo Cool Down" → items; lines starting with • are messages."""
    items = []
    for line in (text or "").split("\n"):
        stripped = line.strip()
        if not stripped:
            continue
        if stripped[0] in "•-–*" and items:
            message = stripped.lstrip("•-–* ").strip()
            items[-1]["message"] = (items[-1].get("message", "") + " " + message).strip()
            continue
        for part in stripped.split(","):
            part = part.strip()
            if part:
                items.append({"text": part})
    return items


def _kind(label):
    word = (label or "").strip().lower().split(" ")[0] if label else ""
    return word if word in MEANING_KINDS else None


def _field_for(label, context=""):
    """meaning_mnemonic / meaning_hint / reading_mnemonic / reading_hint from a row name and the
    text above the table ("Meaning Mnemonic & Hint:" + row "NEW Hint" → meaning_hint)."""
    label_l, context_l = (label or "").lower(), (context or "").lower()
    part = next((p for p in ("meaning", "reading") if p in label_l), None) or \
        next((p for p in ("meaning", "reading") if p in context_l), None)
    if not part:
        return None
    if "hint" in label_l:
        kind = "hint"
    elif "mnemonic" in label_l or "explanation" in label_l:
        kind = "mnemonic"
    elif "hint" in context_l and not ("mnemonic" in context_l or "explanation" in context_l):
        kind = "hint"
    elif "mnemonic" in context_l or "explanation" in context_l:
        kind = "mnemonic"
    else:
        return None
    return f"{part}_{kind}"


class _Subject:
    def __init__(self, summary):
        self.summary = summary
        self.meanings = {}     # version → {"note", "items": [{kind, text, message}]}
        self.readings = {}
        self.fields = {}       # field key → {version → {"note", "text"}}
        self.sentences = []    # rows {ja, en, label}
        self.sentence_rows = False
        self.collocations = []  # rows {pattern, ja, en}
        self.final_sentences = None     # from the 📦 Final Draft section (wins over the drafts)
        self.final_collocations = None

    def result(self):
        def ordered(versions):
            return [{"version": v, **data} for v, data in versions.items()]   # in table order
        return {
            **self.summary,
            "meanings": ordered(self.meanings),
            "readings": ordered(self.readings),
            "fields": {key: ordered(versions) for key, versions in self.fields.items()},
            "sentences": self.final_sentences if self.final_sentences is not None else (self.sentences if self.sentence_rows else None),
            "sentences_from": FINAL if self.final_sentences is not None else "NEW rows",
            "collocations": self.final_collocations if self.final_collocations is not None else (self.collocations or None),
            "collocations_from": FINAL if self.final_collocations is not None else "drafts",
        }


FINAL = "📦 Final Draft"


def _read_final_table(cells, header, context, subject):
    """Tables in the "📦 Final Draft" section (made by Prep Transfer): one final version."""
    first = header[0].lower()
    lower = [h.lower() for h in header]
    if first == "kind":
        is_reading = "reading" in context.lower() or any("reading" in h for h in lower[1:2])
        value_col = 1
        message_col = next((i for i, h in enumerate(lower) if h.startswith("message")), None)
        type_col = next((i for i, h in enumerate(lower) if h == "type"), None)
        items = []
        for row in cells[1:]:
            kind = _kind(plain(row[0]))
            if not kind:
                continue
            message = plain(row[message_col]).strip() if message_col is not None and message_col < len(row) else ""
            for item in _split_items(plain(row[value_col]) if value_col < len(row) else ""):
                item["kind"] = kind
                if message:
                    item["message"] = message
                if type_col is not None and type_col < len(row):
                    item["type"] = plain(row[type_col]).strip()
                items.append(item)
        if items:
            (subject.readings if is_reading else subject.meanings)[FINAL] = {"note": "", "items": items}
    elif first == "field":
        for row in cells[1:]:
            field = _field_for(plain(row[0]), "")
            text = markup(row[1]) if len(row) > 1 else ""
            if field and text:
                subject.fields.setdefault(field, {})[FINAL] = {"note": "", "text": text}
    elif first.startswith("pattern"):
        rows, pattern = [], ""
        for row in cells[1:]:
            values = [plain(c).strip() for c in row]
            pattern = values[0] or pattern
            if len(values) > 2 and values[1]:
                rows.append({"pattern": pattern.replace("{{subject}}", "{Subject}"), "ja": values[1], "en": values[2]})
        subject.final_collocations = rows
    elif "japanese" in lower and "english" in lower:
        ja, en = lower.index("japanese"), lower.index("english")
        subject.final_sentences = [
            {"ja": plain(row[ja]).strip(), "en": plain(row[en]).strip(), "label": FINAL, "new": True}
            for row in cells[1:] if len(row) > max(ja, en) and plain(row[ja]).strip()]


def _read_table(rows, context, in_snapshot, subject, old_drafts=False, in_final=False):
    cells = [[cell for cell in row["table_row"]["cells"]] for row in rows]
    if not cells:
        return
    header = [plain(c).strip() for c in cells[0]]
    if in_final:
        return _read_final_table(cells, header, context, subject)
    labels = [plain(r[0]).strip() if r else "" for r in cells]
    lower_header = " ".join(header).lower()
    kinds = [_kind(label) for label in labels]
    context_lower = context.lower()
    # Names other than NEW / #2 only count as versions in tables that also have the current
    # content ("CURRENT" column or row, or the snapshot's "Meanings" column).
    any_name = not in_snapshot and any(re.match(r"^\s*current", x, re.I) for x in header + labels)
    any_name_cols = any_name or (not in_snapshot and any(h.lower() == "meanings" for h in header))

    # Meanings / readings: rows by kind, a column per version.
    if sum(1 for k in kinds if k) >= 2:
        is_reading = ("reading" in context_lower and "meaning" not in lower_header) or "reading" in lower_header.replace("readings", "reading") and "meaning" not in lower_header
        target = subject.readings if is_reading else subject.meanings
        last_key = None
        filled = {}             # this table's versions (a later table replaces an earlier one)
        for col, title in enumerate(header):
            if col == 0:
                continue
            is_message_col = bool(re.search(r"message", title, re.I))
            if is_message_col:
                key = last_key          # "NEW Messages" / "Messages" belong to the column on their left
                if not key:
                    continue
                entry = filled[key]
            else:
                found = version_of(title, any_name=any_name_cols)
                last_key = found[0] if found else None
                if not found:
                    continue
                key, note = found
                if old_drafts:
                    note = (note + " · old draft").strip(" ·")
                entry = filled[key] = {"note": note, "items": []}
            for row, kind in zip(cells[1:], kinds[1:]):
                if not kind or col >= len(row):
                    continue
                text = plain(row[col])
                if is_message_col:
                    # Snapshot tables: "NEW Messages" belongs to the meanings in the same row.
                    for item in [i for i in entry["items"] if i["kind"] == kind and not i.get("message")]:
                        item["message"] = text.strip()
                    continue
                for item in _split_items(text):
                    item["kind"] = kind
                    if is_reading:
                        match = re.search(r"[(（](.*?)[)）]", item["text"])
                        if match:
                            item["type"] = match.group(1)
                            item["text"] = re.sub(r"[(（].*?[)）]", "", item["text"]).strip()
                    entry["items"].append(item)
        for key, entry in filled.items():
            if entry["items"]:
                target[key] = entry
        return

    # Collocations: "Patterns of Use | Common Word Combinations | Translation".
    if old_drafts and ("pattern" in lower_header or "jp" in lower_header.split() or "japanese" in lower_header):
        return   # old drafts of sentences / collocations: the newer table has them
    if not in_snapshot and "pattern" in lower_header and ("combination" in lower_header or "collocation" in lower_header):
        pattern = ""
        for row in cells[1:]:
            values = [plain(c).strip() for c in row]
            if len(values) < 3:
                continue
            pattern = values[0] or pattern
            if values[1]:
                subject.collocations.append({"pattern": pattern, "ja": values[1], "en": values[2]})
        return

    # Context sentences: JP / ENG columns.
    has_ja = any(h.lower() in ("jp", "japanese", "ja", "日本語") for h in header)
    has_en = any(h.lower() in ("eng", "english", "en", "英語") for h in header)
    if has_ja and has_en and ("sentence" in context_lower or any(l.lower().startswith(("new", "current", "sentence")) for l in labels[1:])):
        ja_col = next(i for i, h in enumerate(header) if h.lower() in ("jp", "japanese", "ja", "日本語"))
        en_col = next(i for i, h in enumerate(header) if h.lower() in ("eng", "english", "en", "英語"))
        for row, label in zip(cells[1:], labels[1:]):
            ja = plain(row[ja_col]).strip() if ja_col < len(row) else ""
            en = plain(row[en_col]).strip() if en_col < len(row) else ""
            if not ja:
                continue
            is_new = version_of(label, any_name=any_name) is not None
            if in_snapshot and not is_new:
                continue          # the snapshot's own rows are the current sentences
            if "remove" in label.lower() or "delete" in label.lower():
                subject.sentence_rows = True
                continue
            subject.sentence_rows = True
            subject.sentences.append({"ja": ja, "en": en, "label": label, "new": is_new})
        return

    # Mnemonics / explanations / hints: a row per version.
    for row, label in zip(cells, labels):
        found = version_of(label, any_name=any_name)
        if not found or len(row) < 2:
            continue
        key, note = found
        if not re.match(r"^(NEW|新|#)", label.strip(), re.I) and FIELD_NAME.match(label.strip()):
            continue   # a row named only "Meaning mnemonic" etc. is the current text
        field = _field_for(label, context)
        if not field:
            continue
        if old_drafts:
            note = (note + " · old draft").strip(" ·")
        text = markup(row[1])
        if text and not re.fullmatch(r"(<\w+>)?\s*no change[^<]*(</\w+>)?", text, re.I):
            subject.fields.setdefault(field, {})[key] = {"note": note, "text": text}


SKIP_TOGGLE = re.compile(r"^(🤖|mac\b|kanjipedia|jisho|weblio|goo\b|eijiro|英辞郎|twc|tsukuba|level check|google|ngram|dictionar)", re.I)


def _subject_in(text, subjects):
    """The subject whose characters are in the text (longest match wins)."""
    found = [s for s in subjects if s.summary.get("characters") and s.summary["characters"] in text]
    return max(found, key=lambda s: len(s.summary["characters"])) if found else None


def _subject_for(text, subjects):
    """The subject a heading-like text is about ("Subject: Kanji 画 (7) - Admin",
    "Vocabulary 冷える as of …"). The longest match wins, so "煮物" isn't taken for "煮"."""
    lower = text.lower().strip()
    if not (lower.startswith("subject") or " as of" in text or "transferred" in lower or "📦" in text):
        return None
    return _subject_in(text, subjects)


def read_ticket(link, store, summary_of):
    page_id = page_id_from(link)
    page = _call("GET", f"pages/{page_id}")
    props = page.get("properties", {})
    title = next((plain(p["title"]) for p in props.values() if p.get("type") == "title"), "")

    subjects = []
    for rel in (props.get("Subjects", {}) or {}).get("relation", []):
        subject_page = _call("GET", f"pages/{rel['id']}")
        subject_id = (subject_page.get("properties", {}).get("Subject ID") or {}).get("number")
        record = store.get(int(subject_id)) if subject_id else None
        if record:
            subjects.append(_Subject(summary_of(record)))
    if not subjects:
        raise TicketError("This ticket has no subjects in its \"Subjects\" links yet.")

    counter = [0]
    final_section = [False]

    def walk(block_id, context, subject, in_snapshot, root=False, old_drafts=False, in_final=False):
        try:
            blocks = _children(block_id, counter)
        except TicketError:
            if root:
                raise
            return  # e.g. a synced block from a page the key can't see: skip it
        last_text = context
        for block in blocks:
            kind = block["type"]
            body = block.get(kind, {})
            if kind == "table":
                rows = _children(block["id"], counter)
                target = subject or (subjects[0] if len(subjects) == 1 else None)
                if target:
                    _read_table(rows, last_text, in_snapshot, target, old_drafts, in_final)
                continue
            text = plain(body.get("rich_text", []))
            if kind.startswith("heading") or kind == "divider" or "ticket prep" in text.lower():
                # The "📦 Final Draft" section (Prep Transfer) runs until the next heading or divider.
                final_section[0] = "final draft" in text.lower() or "transfer (final)" in text.lower()
            if kind == "toggle" and SKIP_TOGGLE.match(text.strip()):
                continue        # dictionary look-ups, 🤖 notes, related tickets: no drafts in there
            if text.strip():
                last_text = text
            if final_section[0] and kind == "callout":
                # Only the tables inside a Final Draft subject box are the final version.
                callout_subject = _subject_in(text, subjects)
                if callout_subject:
                    walk(block["id"], "", callout_subject, False, in_final=True)
                    continue
            child_subject = _subject_for(text, subjects) or subject
            snapshot = in_snapshot or (kind == "toggle" and " as of" in text)
            if child_subject is not subject and (kind == "paragraph" or kind.startswith("heading")):
                subject = child_subject   # "Subject: X" line: the following blocks are about X
            if block.get("has_children") and kind not in ("child_page", "child_database", "link_to_page"):
                is_old = kind == "toggle" and text.strip().lower().startswith("old")
                # An "Old drafts" toggle keeps the text above it ("Meaning Mnemonic & Hint:") as context.
                child_context = context if is_old else (text if text.strip() else last_text)
                walk(block["id"], child_context, child_subject, snapshot, old_drafts=old_drafts or is_old, in_final=in_final)

    walk(page_id, "", None, False, root=True)
    return {
        "title": title,
        "url": page.get("url", ""),
        "subjects": [s.result() for s in subjects],
    }
