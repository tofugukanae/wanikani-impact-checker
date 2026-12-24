"""Rule checks for context sentences and collocations (no AI).

The rules come from "[Guideline] Context Sentences", "[Guideline] Common Word
Combinations" and "[Guideline] Item Meanings" in Notion (read 2026-12-24).

check_rows(record, kind, rows, tokenize, uses_later_words) gets all rows of the
draft at once, because some rules compare rows with each other:
    kind: "sentences" or "collocations"
    rows: [{"ja", "en", "pattern"}]
    tokenize: text → Sudachi tokens (surface, base_verb, pos, begin, end)
    uses_later_words: Japanese text → True if it has words taught after the item
It returns one list per row: {"kind", "title", "detail", "field", "spans"}, like
in style_rules.py. "field" is "ja", "en" or "pattern".

Not checked here (they need an editor or AI): how natural a translation is,
articles, which patterns are common, "Something" for transitive verbs, words
written partly in kana, singular or plural.
"""

import re

VISIBLE = ("primary", "alternative")
_KANA_END = re.compile(r"[。．.!！?？\s]+$")
_ABBREVIATION_END = re.compile(r"(?:\betc\.|\b[A-Za-z]\.(?:[A-Za-z]\.)+|\.\.\.|…)$")


def _is_sentence(english):
    """"Where are you now?", but not "to go to the U.S." or "shoes (in an entryway, etc.)"."""
    text = re.sub(r"\s*\([^()]*\)\s*$", "", english).strip()
    if re.search(r"[\"”]$", text) and not re.match(r"[\"“]", text):
        return False  # the time it takes to say "Ah!"
    text = text.rstrip("\"'” ")
    return bool(re.search(r"[.!?]$", text)) and not _ABBREVIATION_END.search(text)


# --- Is a WaniKani meaning used in the translation? --------------------------

_IRREGULAR = {}
for _line in """be is am are was were been being|go goes went gone going|do does did done|have has had having|see saw seen
take took taken taking|come came coming|get got gotten getting|make made making|give gave given giving|say said
eat ate eaten|drink drank drunk|write wrote written writing|read|speak spoke spoken|break broke broken|choose chose chosen
rise rose risen|fall fell fallen|fly flew flown flies|throw threw thrown|know knew known|grow grew grown|draw drew drawn
begin began begun beginning|swim swam swum swimming|sing sang sung|ring rang rung|run ran running|sit sat sitting
stand stood|understand understood|hold held|find found|lose lost losing|leave left leaving|feel felt|keep kept|sleep slept
meet met|send sent|spend spent|lend lent|build built|buy bought|bring brought|think thought|teach taught|catch caught
fight fought|sell sold|tell told|pay paid|lie lay lain lying lies lied|die died dying dies|wear wore worn|tear tore torn
bear bore born borne|swear swore sworn|steal stole stolen|freeze froze frozen|wake woke woken|drive drove driven|ride rode ridden
hide hid hidden|bite bit bitten|shake shook shaken|forget forgot forgotten forgetting|win won winning|dig dug digging|hang hung
stick stuck|strike struck|shoot shot|shine shone|light lit|lead led|feed fed|bleed bled|blow blew blown|become became
child children|person people|man men|woman women|foot feet|tooth teeth|mouse mice|life lives|wife wives|knife knives|leaf leaves
half halves|self selves|good better best|bad worse worst|far further farther|deal dealt|mean meant|dream dreamt|burn burnt
learn learnt|bend bent|sink sank sunk|spread|spin spun|sweep swept|weep wept|wind wound|seek sought|prove proven|show shown
sew sewn|mow mown|undo undid undone|overcome overcame|forgive forgave forgiven|withdraw withdrew withdrawn|grind ground""".replace("\n", "|").split("|"):
    _forms = _line.split()
    _IRREGULAR.update({f: _forms[0] for f in _forms})
_SMALL_WORDS = set("a an the to something someone somebody somewhere one's one oneself of be and or".split())


def _stem(word):
    if word not in _IRREGULAR and len(word) > 3 and word.endswith("s") and not word.endswith("ss"):
        word = word[:-1]  # flowers → flower, before "er" is removed
    word = _IRREGULAR.get(word, word)
    for end in ("iness", "ness", "ingly", "ing", "edly", "ied", "ies", "ed", "es", "ily", "ly", "er", "est", "s", "y", "e"):
        if word.endswith(end) and len(word) - len(end) >= 3:
            word = word[: -len(end)]
            break
    word = re.sub(r"[eyi]$", "", word) if len(word) > 3 else word
    return word[:-1] if len(word) > 3 and word[-1] == word[-2] else word


def _words(text):
    text = re.sub(r"[’']s\b", "", text.lower())
    return re.findall(r"[a-z0-9]+", text.replace("’", "'").replace("'", ""))


def _uses(meaning, stems):
    words = _words(re.sub(r"\([^)]*\)", "", meaning))
    important = [w for w in words if w not in _SMALL_WORDS] or words
    def found(stem):  # diplomacy / diplomatic
        return stem in stems or (len(stem) >= 6 and any(s[:6] == stem[:6] for s in stems))

    return bool(important) and all(found(_stem(w)) for w in important)


def _meaning_rows(meanings, english):
    stems = {_stem(w) for w in _words(english)}
    if not stems or any(_uses(m["text"], stems) for m in meanings if m["kind"] in VISIBLE):
        return []
    # An allowed or warned meaning is fine too: the guideline lets editors keep such a
    # translation if the meaning is on one of these lists.
    if any(_uses(m["text"], stems) for m in meanings if m["kind"] in ("allowed", "warned")):
        return []
    visible = ", ".join(m["text"] for m in meanings if m["kind"] in VISIBLE)
    return [_row("note", "No WaniKani meaning found in the translation",
                 f"Visible meanings: {visible}. If they don't sound natural here, think about adding the meaning to the item.", "en")]


def _row(kind, title, detail, field, spans=()):
    return {"kind": kind, "title": title, "detail": detail, "field": field, "spans": [list(s) for s in spans]}


def _plain(japanese):
    return _KANA_END.sub("", japanese or "").strip()


def check_rows(record, kind, rows, tokenize, uses_later_words, meanings=None):
    data = record.payload["data"]
    meanings = meanings or data.get("meanings") or []
    if kind == "sentences":
        return _sentences(record, data, meanings, rows, tokenize, uses_later_words)
    return _collocations(record, data, meanings, rows, tokenize)


# --- Context sentences ------------------------------------------------------


def _simple_form(record, japanese, tokenize):
    """選ぶ or 選びます, but not 選んで or 選べない."""
    word = (record.characters or "").strip("〜")
    if not word:
        return True
    for m in re.finditer(re.escape(word), japanese):
        if japanese[: m.start()][-1:] not in ("お", "ご"):
            return True
    parts = record.payload["data"].get("parts_of_speech") or []
    if not any("verb" in p and p != "adverb" and p != "verbal noun" for p in parts):
        return False
    tokens = tokenize(japanese)
    for t, following in zip(tokens, tokens[1:]):
        if t.pos[0] == "動詞" and following.dictionary_form == "ます" and (t.dictionary_form == word or word.endswith(t.dictionary_form)):
            return True
    return False


def _sentences(record, data, meanings, rows, tokenize, uses_later_words):
    collocations = {_plain(c.get("japanese")) for p in data.get("patterns_of_use") or [] for c in p.get("collocations") or []}
    later = [bool((r.get("ja") or "").strip()) and uses_later_words(r["ja"]) for r in rows]
    out = []
    for i, r in enumerate(rows):
        ja, en, found = r.get("ja") or "", r.get("en") or "", []
        if ja.strip():
            if i == 0 and not _simple_form(record, ja, tokenize):
                found.append(_row("note", f"The first sentence doesn't use {record.characters} in its simplest form",
                                  "Try to use the word as it is, or with ます. Other forms are fine in later sentences.", "ja"))
            if later[i] and any((x.get("ja") or "").strip() and not later[j] for j, x in enumerate(rows) if j > i):
                found.append(_row("warn", "Move this sentence down",
                                  "It has words that aren't taught yet, but a sentence after it doesn't.", "ja"))
            if _plain(ja) in collocations:
                found.append(_row("warn", "The same as a collocation of this item", "Change one of them.", "ja", [(0, len(ja))]))
            if not en.strip():
                found.append(_row("warn", "The translation is empty", "", "en"))
            else:
                found += _meaning_rows(meanings, en)
        out.append(found)
    return out


# --- Collocations -----------------------------------------------------------

_MONTH = r"(?:January|February|March|April|May|June|July|August|September|October|November|December)"
_ORDINAL_WORD = r"(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|\w+teenth|twentieth|thirtieth|(?:twenty|thirty)-\w+)"
_PERSON = re.compile(r"私|わたし|僕|ぼく|ボク|俺|おれ|オレ|自分|我|うち|あなた|君|きみ|キミ|お前|おまえ|てめえ|貴|[おご御][一-鿿ぁ-ん]|さん|さま|様|ちゃん|ください|下さい|なさい|ましょう|[？?！!。]")


_NEVER_A_NAME = set("A An The To In On At Under Over By With From For Of Not No Be Is Are It This That These Those Can Can't Do Don't "
                     "One's Someone Something Someone's What Where When Who Why How Which My Your His Her Their Our If So Very".split())


def _find(pattern, text, flags=0):
    return [m.span() for m in re.finditer(pattern, text, flags)]


def _shown(spans, text):
    return ", ".join(f"“{text[a:b].strip()}”" for a, b in dict.fromkeys(map(tuple, spans)))


def _translation_rows(ja, en, tokenize):
    rows = []

    def add(spans, title, detail, kind="warn"):
        if spans:
            rows.append(_row(kind, title.replace("{}", _shown(spans, en)), detail, "en", spans))

    # The parentheses at the end (extra information) aren't part of the translations.
    main = re.sub(r"\s*\([^()]*\)\s*$", "", en)
    add(_find(r"[^\s<]*(?<!<)/\S*", main), "“/” in the translation", "Write the most useful translation. If two are really needed, use a comma.")
    add(_find(r"\d{1,3}(?:,\d{3})+", main), "Comma in a number: {}", "The comma separates translations, so write 1000 yen.")
    parts = [p.strip() for p in re.split(r"(?<!\d),|,(?!\d)", re.sub(r"\s*\([^()]*\)", "", main)) if p.strip()]
    if len(parts) > 2:
        add([(0, len(main))], f"{len(parts)} translations", "Use only the most useful one, or two at most. Don't use commas inside a translation.")
    if len(parts) == 2:
        bare = [re.sub(r"^(?:a|an|the) ", "", p.lower()) for p in parts]
        if bare[0] != bare[1] and [_stem(w) for w in _words(bare[0])] == [_stem(w) for w in _words(bare[1])]:
            add([(0, len(main))], "Singular and plural of the same translation", "Keep only one: the more common one.")
    add(_find(r"\([^()]*\)(?=\s*[^\s,])", main), "Parentheses inside a translation: {}", "They are only for extra information at the end of a translation.")

    first = re.match(r"[\"'“”(]*([A-Za-z][\w'’.-]*)", en)
    complete = _is_sentence(en)
    if first and complete and first.group(1)[0].islower() and first.group(1) != "to":
        add([first.span(1)], "A complete sentence starts with a capital letter", "If it isn't a complete sentence, remove the punctuation at the end.")
    if complete and re.match(r"to\b", en, re.I):
        end = len(en.rstrip())
        add([(end - 1, end)], "Punctuation at the end", "Only complete sentences have it.")

    # Names have a capital letter too, so only words that are never names.
    if first and not complete and first.group(1) in _NEVER_A_NAME:
        add([first.span(1)], "Starts with a capital letter: {}", "Only complete sentences and names do. A complete sentence also has . ! or ? at the end.", "note")

    tokens = [t for t in tokenize(_plain(ja)) if t.pos[0] not in ("補助記号", "空白")]
    if tokens and not complete:
        last = tokens[-1]
        subject = any(t.pos[0] == "助詞" and t.surface in ("が", "は", "も", "って") for t in tokens)
        progressive = len(tokens) > 1 and last.surface in ("いる", "ある") and tokens[-2].surface in ("て", "で") and tokens[-2].pos[1] == "接続助詞"
        dictionary = not progressive and last.pos[0] == "動詞" and last.pos[5].startswith("終止形") and last.surface == last.dictionary_form
        noun = last.pos[0] == "名詞" and last.pos[2] == "サ変可能"
        missing = [p for p in parts if not re.match(r"[\"'“]?(?:to|can|could|cannot|can't|able|just|not|won't|will|there)\b", p, re.I)]
        if dictionary and not subject and missing:
            add([(en.index(p), en.index(p) + len(p)) for p in missing if p in en], "Verb without “to”: {}", "Dictionary-form verbs are usually “to …”.", "note")
        if noun and len(tokens) > 1 and re.match(r"to\b", en):
            add([(0, 2)], "A verbal noun with “to”", "Without する, use an -ing form: “organizing one's feelings”.")
    if not re.search(r"出来|でき", ja):
        add(_find(r"\b(?:to be )?able to\b", main), "{} for a potential verb", "For potential forms, use “can” if it sounds natural: “can become a national treasure”.", "note")
    if re.search(r"(?:が|は|も)(?:ある|いる|あります|います)$", _plain(ja)):
        add(_find(r"\bexists?\b", main), "{} for ある or いる", "Use “there's a …”, or “to be …” for a description.")
    if not _PERSON.search(ja):
        add(_find(r"\b(?:my|your|myself|yourself)\b", main, re.I), "{} in the translation", "If the Japanese doesn't say whose, use “one's” or “oneself” if it sounds natural.", "note")
    add(_find(r"(?<![\w-])(?:\d+ ?(?:mm|cm|km|kg|mg|ml|kilos?)|\d*(?:mill|min|sec|approx|dept|govt)\.)(?!\w)", main), "Abbreviation: {}", "Write the whole word: sixteen millimeters.")
    # Numbers up to one hundred are words here, also for money, measurements and percent.
    hidden = re.sub(rf"\d+(?::\d\d)? ?[ap]\.m\.|{_MONTH} \d+|\d+:\d\d|\d[\d,.]{{3,}}", lambda m: "*" * len(m.group(0)), main)
    add(_find(r"(?<![\w.,*-])[$¥€]?(?:\d{1,2}|100)(?![\d.,*:]\d|\w|-)%?", hidden), "Number in digits: {}",
        "In collocations, spell out numbers up to one hundred, also for money, measurements and percent.")
    add(_find(rf"\b{_MONTH} (?:the )?{_ORDINAL_WORD}\b|\b(?:\d{{1,2}}(?:st|nd|rd|th)?) {_MONTH}\b|\b{_MONTH} \d{{1,2}}(?:st|nd|rd|th)\b", main), "Date: {}", "Write it like this: January 5.")
    return rows


def _collocations(record, data, meanings, rows, tokenize):
    sentences = {_plain(s.get("japanese")) for s in data.get("sentences") or []}
    subject = record.characters or ""
    out = []
    for r in rows:
        ja, en, pattern, found = r.get("ja") or "", r.get("en") or "", r.get("pattern") or "", []
        if ja.strip():
            if _plain(ja) in sentences:
                found.append(_row("warn", "The same as a context sentence of this item", "Change one of them.", "ja", [(0, len(ja))]))
            if not en.strip():
                found.append(_row("warn", "The translation is empty", "", "en"))
            else:
                found += _translation_rows(ja, en, tokenize)
                found += _meaning_rows(meanings, re.sub(r"\([^()]*\)\s*$", "", en))
        if "〜" in subject and pattern.strip() and pattern.strip() != subject:
            found.append(_row("warn", f"The pattern should be only {subject}", "The item already has 〜, so it would be shown twice.", "pattern", [(0, len(pattern))]))
        out.append(found)
    return out
