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


def _call(method, path, body=None):
    try:
        return notion_plan._call(method, path, body)
    except notion_plan.NotionPlanError as error:
        raise TicketError(str(error)) from error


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


def version_of(label, any_name=True):
    """The draft version a column or row name stands for, as (name, note); None if it is the current content.
    "NEW" and "NEW 1" are both "NEW", "#2" and "新 2" are "NEW 2". With any_name, every other name
    that isn't the current content (e.g. "Draft 2", "Option A", "Adam's edit") is a version too,
    named as written; the part in brackets becomes the note."""
    text = " ".join((label or "").split())
    if not text:
        return None
    match = re.match(r"^(?:NEW|新)\s*(\d+)?\b(.*)$", text, re.I) or re.match(r"^#\s*(\d+)\b(.*)$", text)
    if match:
        number = match.group(1)
        key = "NEW" if not number or number == "1" else f"NEW {number}"
        rest = re.sub(r"^(meanings?|messages?|readings?)\b", "", match.group(2).strip(), flags=re.I).strip()
    else:
        if not any_name:
            return None
        head = re.sub(r"[(（].*?[)）]", "", text).strip(" :：-–→")
        first = re.split(r"[\s:：→]", head)[0] if head else ""
        if not head or NOT_A_VERSION.match(head) or NOT_A_VERSION.match(first) or first.lower() == "current":
            return None
        key = head[:40]
        rest = " ".join(re.findall(r"[(（](.*?)[)）]", text))
    note = re.sub(r"[()（）]", " ", rest)
    note = re.sub(r"(\d{4}-\d{2}-\d{2})T[\d:.+\-]+", r"\1", note)   # date mentions: day only
    note = " ".join(note.split())
    return key, note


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


def _field_for(text):
    lower = (text or "").lower()
    for key, words in FIELD_WORDS:
        if any(word in lower for word in words):
            return key
    return None


class _Subject:
    def __init__(self, summary):
        self.summary = summary
        self.meanings = {}     # version → {"note", "items": [{kind, text, message}]}
        self.readings = {}
        self.fields = {}       # field key → {version → {"note", "text"}}
        self.sentences = []    # rows {ja, en, label}
        self.sentence_rows = False
        self.collocations = []  # rows {pattern, ja, en}

    def result(self):
        def ordered(versions):
            return [{"version": v, **data} for v, data in versions.items()]   # in table order
        return {
            **self.summary,
            "meanings": ordered(self.meanings),
            "readings": ordered(self.readings),
            "fields": {key: ordered(versions) for key, versions in self.fields.items()},
            "sentences": self.sentences if self.sentence_rows else None,
            "collocations": self.collocations or None,
        }


def _read_table(rows, context, in_snapshot, subject):
    cells = [[cell for cell in row["table_row"]["cells"]] for row in rows]
    if not cells:
        return
    header = [plain(c).strip() for c in cells[0]]
    labels = [plain(r[0]).strip() if r else "" for r in cells]
    lower_header = " ".join(header).lower()
    kinds = [_kind(label) for label in labels]
    context_lower = context.lower()

    # Meanings / readings: rows by kind, a column per version.
    if sum(1 for k in kinds if k) >= 2:
        is_reading = ("reading" in context_lower and "meaning" not in lower_header) or "reading" in lower_header.replace("readings", "reading") and "meaning" not in lower_header
        target = subject.readings if is_reading else subject.meanings
        last_key = None
        for col, title in enumerate(header):
            if col == 0:
                continue
            is_message_col = bool(re.search(r"message", title, re.I))
            if is_message_col:
                key = last_key          # "NEW Messages" / "Messages" belong to the column on their left
                if not key:
                    continue
                entry = target[key]
            else:
                found = version_of(title)
                last_key = found[0] if found else None
                if not found:
                    continue
                key, note = found
                entry = target.setdefault(key, {"note": note, "items": []})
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
        return

    # Collocations: "Patterns of Use | Common Word Combinations | Translation".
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
            is_new = version_of(label, any_name=not in_snapshot) is not None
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
        found = version_of(label, any_name=not in_snapshot)
        if not found or len(row) < 2:
            continue
        key, note = found
        if not re.match(r"^(NEW|新|#)", label.strip(), re.I) and _field_for(label):
            continue   # a row named only "Meaning mnemonic" etc. is the current text
        field = _field_for(label) or _field_for(context)
        if not field:
            continue
        # "NEW Meaning mnemonic" (snapshot) → the note is the field name, not useful.
        if _field_for(note):
            note = ""
        text = markup(row[1])
        if text:
            subject.fields.setdefault(field, {})[key] = {"note": note, "text": text}


def _subject_for(text, subjects):
    """The subject a heading-like text is about ("Subject: 冷える (32)", "Vocabulary 冷える as of …")."""
    for s in subjects:
        chars = s.summary.get("characters")
        if chars and chars in text and (text.lower().startswith("subject") or " as of" in text or "transferred" in text.lower() or "📦" in text):
            return s
    return None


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

    def walk(block_id, context, subject, in_snapshot, root=False):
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
                    _read_table(rows, last_text, in_snapshot, target)
                continue
            text = plain(body.get("rich_text", []))
            if text.strip():
                last_text = text
            child_subject = _subject_for(text, subjects) or subject
            snapshot = in_snapshot or (kind == "toggle" and " as of" in text)
            if child_subject is not subject and kind in ("paragraph", "heading_1", "heading_2", "heading_3"):
                subject = child_subject   # "Subject: X" line: the following blocks are about X
            if block.get("has_children") and kind not in ("child_page", "child_database", "link_to_page"):
                walk(block["id"], text if text.strip() else last_text, child_subject, snapshot)

    walk(page_id, "", None, False, root=True)
    return {
        "title": title,
        "url": page.get("url", ""),
        "subjects": [s.result() for s in subjects],
    }
