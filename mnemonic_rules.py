"""Rule checks for mnemonics, hints and explanations (no AI).

The rules come from "[Guideline] Mnemonics, Hints & Explanations" and
"[WaniKani] General Style Guidelines" in Notion (read 2026-12-24).

check_field(store, record, key, markup, meanings, readings) returns rows for
the results box: {"kind": "ok" | "warn" | "note", "title", "detail", "spans"}.
"spans" are the [start, end] positions of the flagged parts in the markup.
    warn = please look (the guideline says to do it another way)
    note = good to know (often fine)
Titles and details are plain text; the page escapes them.

- meanings: the meaning list to check against (current WaniKani, or a version
  from a ticket): [{"kind", "text"}]
- readings: ticket readings, or None for the current WaniKani readings

Decisions by the editors:
- An "allowed" meaning can be mentioned, but shouldn't be highlighted (2026-12-24).
- No highlights in hints: a warning (2026-12-24).
- No vocabulary highlights in kanji mnemonics, no kanji or vocabulary highlights in
  radical mnemonics, no reading highlights in meaning mnemonics (2026-12-24).
- The same word highlighted twice is a warning, but a radical or kanji that is
  in the item twice can be highlighted twice ("from dirt to dirt" for 鮭).
- Japanese uses the wave dash 〜 (U+301C), not ～ (U+FF5E) or ~.
"""

import re

import style_rules

FIELDS = ("meaning_mnemonic", "meaning_hint", "reading_mnemonic", "reading_hint")
VISIBLE = ("primary", "alternative")
OWN_TAG = {"radical": "radical", "kanji": "kanji", "vocabulary": "vocabulary", "kana_vocabulary": "vocabulary"}

_TAG = re.compile(r"<(radical|kanji|vocabulary|reading)>(.*?)</\1>", re.S)
_KANA_OR_KANJI = re.compile(r"[\u3040-\u30ff\u3400-\u9fff々]")
# ～ is always wrong. ~ is fine in English ("Whee~"), but not next to Japanese.
_JA = r"[\u3005\u3040-\u30ff\u3400-\u9fff]"
_BAD_TILDE = re.compile(rf"～|(?<={_JA})~|~(?={_JA})")
_ARTICLE = re.compile(r"^(?:to|the|a|an) ")


def _norm(text):
    """"To Lift Something" and "lift something" are the same meaning."""
    text = re.sub(r"[‘’“”\"'.,!?;:()]", "", re.sub(r"<[^>]+>", "", text or "")).lower()
    text = re.sub(r"\s+", " ", text).strip()
    return _ARTICLE.sub("", text)


def _key(text):
    """Like _norm, and "drops" = "drop"."""
    text = _norm(text)
    return text[:-1] if len(text) > 3 and text.endswith("s") else text


def _similar(text, names):
    """Another form of a name: "clothing" / "clothes", "dried" / "dry"."""
    return any(text[:4] == name[:4] or text in name.split() or name in text.split() for name in names if name)


def _row(kind, title, detail="", marks=(), spans=()):
    """marks: the highlights this is about. spans: other positions in the text."""
    spans = [[m.inner_start, m.inner_end] for m in marks] + [list(x) for x in spans]
    return {"kind": kind, "title": title, "detail": detail, "spans": spans}


def _list(texts):
    return ", ".join(f"“{t}”" for t in dict.fromkeys(texts))


class _Highlight:
    __slots__ = ("start", "end", "tag", "text", "inner_start", "inner_end")

    def __init__(self, match):
        self.start, self.end, self.tag = match.start(), match.end(), match.group(1)
        self.inner_start, self.inner_end = match.span(2)
        self.text = re.sub(r"<[^>]+>", "", match.group(2)).strip()


def _meanings_of(record):
    return record.payload.get("data", {}).get("meanings") or []


def check_field(store, record, key, markup, meanings, readings=None):
    text = markup or ""
    is_hint = key.endswith("_hint")
    if not text.strip():
        return [] if is_hint else [_row("warn", "This text is empty")]

    # <ja> only marks the language, so it is not needed here.
    text, origin = style_rules.strip_tags(text, r"</?ja>")
    marks = [_Highlight(m) for m in _TAG.finditer(text)]
    rows = []

    if is_hint:
        if marks:
            rows.append(_row("warn", f"Highlight in a hint: {_list(m.text for m in marks)}",
                             "Hints have no highlights. Remove the highlight, and keep the word.", marks))
    elif key == "meaning_mnemonic":
        rows += _meaning_rows(store, record, text, marks, meanings)
    else:
        rows += _reading_rows(record, text, marks, meanings, readings)

    if not is_hint:
        rows += _wrong_tag_rows(record, key, marks)
        rows += _twice_rows(record, marks)
    rows += _style_rows(text)
    for row in rows:
        row["spans"] = style_rules.move_spans(row["spans"], origin)
    return rows or [_row("ok", "No problems found by the rule checks")]


# --- Highlights that don't belong in this kind of text ----------------------


def _wrong_tag_rows(record, key, marks):
    """Decided 2026-12-24. Vocabulary explanations can have a reading highlight:
    kana words and okurigana get their keyword there (<reading>girl</reading> (がる))."""
    wrong = {"radical": ["kanji", "vocabulary"], "kanji": ["vocabulary"]}.get(record.subject_type, [])
    if key == "meaning_mnemonic" and record.subject_type in ("radical", "kanji"):
        wrong = wrong + ["reading"]
    where = f"{record.subject_type} {'reading' if key == 'reading_mnemonic' else 'meaning'} mnemonic"
    rows = []
    for tag in wrong:
        found = [m for m in marks if m.tag == tag]
        if found:
            rows.append(_row("warn", f"{tag.capitalize()} highlight in a {where}: {_list(m.text for m in found)}",
                             "Remove the highlight, or change it to the right type.", found))
    return rows


# --- Highlighted meanings ---------------------------------------------------


def _own_meaning_rows(record, marks, meanings, primary_required=True):
    """The item's own meaning: visible, and the primary one is highlighted."""
    own_tag = OWN_TAG[record.subject_type]
    own = [m for m in marks if m.tag == own_tag]
    marked = [m.text for m in own]

    def of(texts):
        return [m for m in own if m.text in texts]

    visible = {_key(m["text"]) for m in meanings if m["kind"] in VISIBLE}
    other = {_key(m["text"]): m["kind"] for m in meanings if m["kind"] not in VISIBLE}
    rows, allowed, unknown = [], [], []
    for text in dict.fromkeys(marked):
        name = _key(text)
        if name in visible:
            continue
        kind = other.get(name)
        if kind == "allowed":
            allowed.append(text)
        elif kind:
            rows.append(_row("warn", f"“{text}” is highlighted, but it is a {kind} meaning", "", of([text])))
        else:
            unknown.append(text)
    if allowed:
        rows.append(_row("warn", f"Allowed meaning highlighted: {_list(allowed)}",
                         "You can mention an allowed meaning, but remove the highlight. Only visible meanings are highlighted.", of(allowed)))
    different = [t for t in unknown if _similar(_key(t), visible)]
    strange = [t for t in unknown if t not in different]
    if strange:
        extra = " Radical names inside a radical mnemonic are not highlighted." if record.subject_type == "radical" else ""
        rows.append(_row("warn", f"Highlighted, but not a meaning of this item: {_list(strange)}", extra.strip(), of(strange)))
    if different:
        rows.append(_row("note", f"Highlighted in a different form: {_list(different)}",
                         "Visible meanings: " + ", ".join(m["text"] for m in meanings if m["kind"] in VISIBLE), of(different)))

    primary = next((m["text"] for m in meanings if m["kind"] == "primary"), None)
    found = [_key(t) for t in marked]
    if primary and primary_required and _key(primary) not in found and not any(_similar(_key(t), {_key(primary)}) for t in different):
        rows.append(_row("warn", f"The primary meaning “{primary}” is not highlighted"))
    return rows


def _meaning_rows(store, record, text, marks, meanings):
    own_tag = OWN_TAG[record.subject_type]
    components = [c for c in (store.get(i) for i in record.payload["data"].get("components") or []) if c]
    visible = {_key(m["text"]) for m in meanings if m["kind"] in VISIBLE}

    # "The kanji and the word are exactly the same." needs no highlights.
    same_as_kanji = (
        record.subject_type == "vocabulary" and len(components) == 1 and not any(m.tag == own_tag for m in marks)
        and any(_key(m["text"]) in visible for m in _meanings_of(components[0]) if m["kind"] in VISIBLE)
    )
    rows = _own_meaning_rows(record, marks, meanings, primary_required=not same_as_kanji)
    own = [m for m in marks if m.tag == own_tag]

    if record.subject_type in ("kanji", "vocabulary"):
        rows += _component_rows(record, marks, own, components)

    if own and not same_as_kanji:
        found = {_key(m.text) for m in own}
        missing = [m["text"] for m in meanings if m["kind"] == "alternative" and _key(m["text"]) not in found]
        if missing:
            rows.append(_row("note", f"Alternative meaning not highlighted: {_list(missing)}",
                             "Usually all visible meanings are mentioned."))
    if record.subject_type in ("vocabulary", "kana_vocabulary"):
        rows += _kana_after_keyword_rows(text, marks)  # okurigana or kana-only words
    return rows


def _component_rows(record, marks, own, components):
    """Radicals in a kanji mnemonic, or kanji in a vocabulary explanation."""
    is_kanji = record.subject_type == "kanji"
    tag, word = ("radical", "radical") if is_kanji else ("kanji", "kanji")
    marked = [m for m in marks if m.tag == tag]
    if not components:
        return []
    rows, order, missing, used = [], [], [], set()
    for component in components:
        names = {_key(m["text"]) for m in _meanings_of(component) if m["kind"] in VISIBLE}
        hit = next((m for m in marked if _key(m.text) in names), None) or \
            next((m for m in marked if m.start not in used and _similar(_key(m.text), names)), None)
        if hit:
            order.append((hit.start, component))
            used |= {m.start for m in marked if _key(m.text) == _key(hit.text) or _key(m.text) in names}
        else:
            missing.append(component)

    def label(component):
        names = [m["text"] for m in _meanings_of(component) if m["kind"] in VISIBLE]
        return f"{component.characters or ''} {' / '.join(names)}".strip()

    # One component: the text often just says "the same as the radical / kanji".
    if missing and len(components) > 1:
        rows.append(_row("warn" if is_kanji else "note", f"Not highlighted: {', '.join(label(c) for c in missing)}",
                         f"All {word} components should be highlighted, with a visible {'name' if is_kanji else 'meaning'}."))
    allowed, strange = [], []
    for m in marked:
        if m.start in used:
            continue
        kinds = {x["kind"] for c in components for x in _meanings_of(c) if _key(x["text"]) == _key(m.text)}
        (allowed if "allowed" in kinds else strange).append(m)
    if allowed:
        rows.append(_row("warn", f"Allowed {word} {'name' if is_kanji else 'meaning'} highlighted: {_list(m.text for m in allowed)}",
                         "You can mention it, but remove the highlight, or use a visible one.", allowed))
    if strange:
        rows.append(_row("warn" if is_kanji else "note", f"Highlighted, but not a {word} in this item: {_list(m.text for m in strange)}",
                         f"The {word} data is the current WaniKani data.", strange))
    if [s for s, _ in order] != sorted(s for s, _ in order):
        rows.append(_row("warn" if is_kanji else "note", f"The {'radicals' if is_kanji else 'kanji'} are in a different order",
                         "Order in this item: " + " → ".join(label(c) for c in components) +
                         (". A different order is fine if it makes the mnemonic clearly better." if is_kanji else ""),
                         [m for m in marked if m.start in {start for start, _ in order}]))
    if len(components) > 1 and own and order and own[0].start < max(s for s, _ in order):
        rows.append(_row("warn" if is_kanji else "note", f"The meaning is highlighted before all the {'radicals' if is_kanji else 'kanji'}",
                         f"The order should be: {'radicals' if is_kanji else 'kanji meanings'}, then the item's meaning.", own[:1]))
    return rows


# --- Readings ---------------------------------------------------------------


def _reading_rows(record, text, marks, meanings, readings):
    own_tag = OWN_TAG[record.subject_type]
    keywords = [m for m in marks if m.tag == "reading"]
    own = [m for m in marks if m.tag == own_tag]
    is_kanji = record.subject_type == "kanji"
    rows = []

    if not keywords:
        if is_kanji:
            rows.append(_row("warn", "No reading keyword is highlighted"))
        else:
            # "You should be able to read this on your own." needs no highlights.
            rows += _own_meaning_rows(record, marks, meanings, primary_required=False)
            return rows
    rows += _own_meaning_rows(record, marks, meanings, primary_required=False)
    if not own:
        rows.append(_row("warn", f"The {'kanji' if is_kanji else 'vocabulary'} meaning is not highlighted",
                         "The learner goes from the meaning to the reading, so highlight the meaning first."))
    elif keywords and keywords[0].start < own[0].start:
        rows.append(_row("warn", "The reading keyword comes before the meaning",
                         "The order should be: meaning, then keyword.", keywords[:1]))
    if is_kanji and keywords:
        def primary_of(items):
            return [r["text"] for r in items or [] if r.get("kind") == "primary" and r.get("text")]

        from_ticket = primary_of(readings)
        primary = from_ticket or primary_of(record.payload["data"].get("readings"))
        plain = re.sub(r"<[^>]+>", "", text)
        if primary and not any(_hiragana(p) in _hiragana(plain) for p in primary):
            rows.append(_row("warn", f"The primary reading {'・'.join(primary)} is not in the text",
                             "Checked against the ticket's readings." if from_ticket else "Checked against the current WaniKani readings."))
    rows += _kana_after_keyword_rows(text, marks)
    quoted = [m for m in keywords if re.match(r"[\"'“‘]", m.text) or re.search(r"[\"”]$", m.text)]
    if quoted:
        rows.append(_row("warn", f"Quotation marks inside the highlight: {_list(m.text for m in quoted)}", "Put them outside the highlight.", quoted))
    # "two Ra"s (つら) is one keyword. "cool beans" (くび) needs two highlights: the "l" isn't part of the sound.
    split = [m for a, b in zip(keywords, keywords[1:]) for m in (a, b) if re.fullmatch(r"[\s,、]+", re.sub(r"</?ja>", "", text[a.end:b.start]))]
    if split:
        rows.append(_row("note", f"Highlights next to each other: {_list(m.text for m in split)}",
                         "If this is one keyword of several words, use one highlight for all of it, with the spaces and commas.", split))
    opening = re.search(r"((?:here's|here’s|here is) (?:a|the) mnemonic[^\n.:!]*[.:!])[ \t]*\n?(?!\n)\S", text, re.I)
    if opening:
        rows.append(_row("note", "Add an empty line before the mnemonic", "After “here's a mnemonic to help you”.", spans=[opening.span(1)]))
    return rows


def _hiragana(text):
    return "".join(chr(ord(c) - 0x60) if "ァ" <= c <= "ヶ" else c for c in text)


def _kana_after_keyword_rows(text, marks):
    """An English keyword is followed by the reading: <reading>car</reading> (か)."""
    keywords = [m for m in marks if m.tag == "reading"]
    if not keywords:
        return []
    rows = []
    plain, origin = style_rules.strip_tags(text)
    wide = [m.span() for m in re.finditer(r"（[^）]*）", plain)]
    if wide:
        rows.append(_row("warn", "Full-width brackets （ ）", "Use half-width brackets: (か).",
                         spans=style_rules.move_spans(wide, origin)))
    # Two keywords can share one bracket ("two" + "Ras" (つら)), so look after the last one too.
    waiting = []
    for i, m in enumerate(keywords):
        if _KANA_OR_KANJI.search(m.text):
            continue
        waiting.append(m)
        end = keywords[i + 1].start if i + 1 < len(keywords) else len(text)
        after = re.sub(r"<[^>]+>", "", text[m.end:end])
        if re.search(r"[(（][^()（）]*[\u3040-\u30ff][^()（）]*[)）]", after):
            waiting = []
    if waiting:
        rows.append(_row("note", f"No reading in brackets after the keyword: {_list(m.text for m in waiting)}",
                         "An English keyword is usually followed by the reading. For example: car (か).", waiting))
    return rows


# --- Japanese that isn't taught yet ------------------------------------------


def untaught(store, record, found, not_on_wk):
    """Japanese the learner doesn't know yet when this item is taught.

    For everything except context sentences (decided 2026-12-24): flag words
    from a later level, later in the lesson order of the same level, or not
    taught on WaniKani at all. Kana words that aren't on WaniKani are fine.
    lesson_position is one list per level for radicals, kanji and vocabulary.

    found: WaniKani records in the text. not_on_wk: other words in the text.
    Returns {"id", "characters", "reason", "level"}; reason is "level", "order",
    "not_on_wk" or "kana" (a kana word that isn't on WaniKani: only a note).
    Not listed: the item, its components, and their readings, like (か).
    """
    data = record.payload["data"]
    family = [record] + [c for c in (store.get(i) for i in data.get("components") or []) if c]
    own = {r.characters for r in family if r.characters}
    readings = [_hiragana(x["text"]) for r in family for x in r.payload["data"].get("readings") or [] if x.get("text")]

    def is_own(characters):
        if characters in own:
            return True
        return not re.search(r"[\u3400-\u9fff]", characters) and any(_hiragana(characters) in x for x in readings)

    position = data.get("lesson_position")
    rows = []
    for item in found:
        if item.subject_id == record.subject_id or is_own(item.characters or ""):
            continue
        other = item.payload["data"].get("lesson_position")
        if item.level > record.level:
            reason = "level"
        elif item.level == record.level and None not in (other, position) and other > position:
            reason = "order"
        else:
            continue
        rows.append({"id": item.subject_id, "characters": item.characters, "reason": reason, "level": item.level})
    listed = {item.characters for item in found}  # 新 is taught as a kanji, not as a word
    for word in dict.fromkeys(not_on_wk):
        if word not in listed and not is_own(word):
            has_kanji = re.search(r"[\u3400-\u9fff]", word)
            rows.append({"id": None, "characters": word, "reason": "not_on_wk" if has_kanji else "kana", "level": None})
    return rows


# --- All texts ----------------------------------------------------------------


def _twice_rows(record, marks):
    component = {"kanji": "radical", "vocabulary": "kanji"}.get(record.subject_type)
    seen, twice, parts = set(), [], []
    for m in marks:
        name = (m.tag, _norm(m.text))
        if name in seen:
            (parts if m.tag == component else twice).append(m)
        seen.add(name)
    rows = []
    if twice:
        rows.append(_row("warn", f"Highlighted more than once: {_list(m.text for m in twice)}", "Highlight only the first one in each text.", twice))
    # The WaniKani data lists each component once, so for kanji we can't see if
    # a radical is there twice. For vocabulary the characters show it (人人, 人々).
    characters = record.characters or ""
    repeated = component == "kanji" and ("々" in characters or any(
        characters.count(c) > 1 for c in re.findall(r"[\u3400-\u9fff]", characters)))
    if parts and not repeated:
        rows.append(_row("note", f"{component.capitalize()} highlighted more than once: {_list(m.text for m in parts)}",
                         f"This is fine if the item has this {component} twice. If not, highlight only the first one.", parts))
    return rows


def _style_rows(text):
    """The General Style Guidelines (style_rules.py), and the wave dash."""
    rows = style_rules.english(text)
    plain, origin = style_rules.strip_tags(text)
    tildes = [m.span() for m in _BAD_TILDE.finditer(plain)]
    if tildes:
        rows.append(_row("warn", "Wrong wavy tilde (～ or ~)", "In Japanese, WaniKani uses the wave dash 〜.",
                         spans=style_rules.move_spans(tildes, origin)))
        rows[-1]["fix"] = "tilde"
    return rows
