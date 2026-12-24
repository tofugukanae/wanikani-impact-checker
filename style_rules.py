"""Checks from the "[WaniKani] General Style Guidelines" page in Notion (read 2026-12-24).

english(text)  → rows for English text (mnemonics, hints, translations)
japanese(text) → rows for Japanese text (sentences, collocations)

Rows are {"kind", "title", "detail", "spans"}, like in mnemonic_rules.py.
"spans" are the [start, end] positions of the flagged parts in the given text:
    warn = the guideline says to write it another way
    note = the guideline depends on the meaning, so an editor decides
Not checked, because a rule can't judge it: serial commas, semicolon use,
gender pronouns for a person, exclamation marks, names, capitalization.
"""

import re

_JA = r"\u3005\u3040-\u30ff\u3400-\u9fff"


def strip_tags(text, pattern=r"<[^>]+>"):
    """The text without tags, and where each character was in the given text."""
    plain, origin, last = [], [], 0
    for tag in re.finditer(pattern, text):
        plain.append(text[last:tag.start()])
        origin.extend(range(last, tag.start()))
        last = tag.end()
    plain.append(text[last:])
    origin.extend(range(last, len(text)))
    return "".join(plain), origin


def move_spans(spans, origin):
    """Spans in a stripped text → spans in the text it was made from."""
    return [[origin[a], origin[b - 1] + 1] for a, b in spans if a < b]


def _show(matches):
    return ", ".join(f"“{x}”" for x in dict.fromkeys(m.group(0).strip() for m in matches))


# (pattern, use this instead). Case matters.
_WORDS = [(re.compile(p), use) for p, use in (
    (r"\b(?:Wanikani|wanikani|Wani Kani)\b", "WaniKani"),
    (r"\b(?:tofugu|TofuGu)\b(?!\.com)", "Tofugu"),
    (r"\b[Ee]-mails?\b", "email"),
    (r"\b[Ll]oan-words?\b", "loanword"),
    (r"\b[Oo]clock\b", "o'clock"),
    (r"(?<!^)(?<![.!?\"] )\bInternet\b", "internet"),
    (r"\b[Pp]en-?names?\b", "pen name"),
    (r"\b[Ff]lash cards?\b", "flashcard"),
    (r"\b[Cc]ellphones?\b", "cell phone"),
    (r"\b(?:WiFi|wifi|Wifi|wi-fi)\b", "Wi-Fi"),
    (r"\b(?:T-shirts?|[Tt]ee-?shirts?)\b", "t-shirt"),
    (r"\b[Gg]rey(?:ish)?\b", "gray"),
    (r"\basap\b", "ASAP"),
    (r"\b[Oo]nyomi\b", "on'yomi"),
    (r"\b[Kk]unyomi\b", "kun'yomi"),
    (r"\b[Ss]empai\b", "senpai"),
    (r"\b[Kk]ombini\b", "konbini"),
    (r"\bT[ōo]ky[ō]\b|\bTōkyo\b", "Tokyo"),
    (r"\bŌsaka\b", "Osaka"),
    (r"\b[Yy]ōkai\b", "yokai"),
    (r"\b[Ss]hōgun\b", "shogun"),
    (r"\b[Rr]ōmaji\b", "romaji"),
    (r"\b[Tt]ōfu\b", "tofu"),
    (r"\bmangas\b", "manga"),
    (r"\bkanjis\b", "kanji"),
    (r"\bU\.S\.A\.?|\bU\.S\.(?!A)", "US / USA"),
    (r"\bU\.K\.", "UK"),
    (r"\bT\.V\.", "TV"),
    (r"\bvs\.", "vs"),
    (r"\ba\.k\.a\.?|\bAKA\b(?=\s+[a-z])", "aka"),
    (r"\bA\.S\.A\.P\.?", "ASAP"),
    (r"\b(?:Mr|Mrs|Ms|Dr)(?= [A-Z])", "a period: Mr., Mrs., Ms., Dr."),
    (r"\bvol(?= \d)", "vol."),
    (r"(?<=\d) ?(?:[ap]m|[AP]M|[AP]\.M\.)(?![\w.])", "a.m. / p.m."),
    (r"\betc(?![\w.])", "etc."),
    (r"\b\d{1,3}0's\b", "2000s, without an apostrophe"),
)]

_ORDINAL = re.compile(r"\b\d+(?:st|nd|rd|th)\b")
_PRONOUN = re.compile(r"\b(?:s/he|he/she|she/he|him/her|her/him|his/hers?|hers?/his|he or she|his or her|him or her)\b", re.I)
# "his/him" style pairs that state somebody's pronouns (he/him) are fine.
_EMOJI = re.compile(r"[\U0001F300-\U0001FAFF\u2600-\u26FF\u2705\u2728\u2764\u2B50]")
# Digits from 1 to 100. Not after or before a symbol, unit, other digits, or a time.
_NUMBER = re.compile(
    r"(?<![\w.,:/$¥￥€£#+=×^–-])(?:[1-9]\d?|100)(?![\w%°:/+=×^–-]|[.,]\d|,\d| ?(?:a\.m|p\.m|o'clock|[ap]m\b|km|cm|mm|kg|mg|ml|mph|GB|MB|USD|JPY|degrees|percent)|\")")


# "October 10" is fine.
_DATE = re.compile(r"\b(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}\b")


def _checker(rows, text, origin):
    """add(pattern, …) adds a row if the pattern is in the text. {} in the title = the found words."""

    def add(pattern, title, detail="", kind="warn", fix=None, flags=0):
        matches = list(re.finditer(pattern, text, flags) if isinstance(pattern, str) else pattern.finditer(text))
        if not matches:
            return
        row = {"kind": kind, "title": title.replace("{}", _show(matches)), "detail": detail,
               "spans": move_spans([m.span() for m in matches], origin)}
        if fix:
            row["fix"] = fix
        rows.append(row)

    return add


def english(text):
    rows = []
    text = text or ""
    # Checks that need the tags (links, bold, italics).
    add = _checker(rows, text, range(len(text)))
    add(r"<a\b[^>]*>.*?</a>|<a\b|https?://\S+|www\.\S+", "There is a link", "Avoid links: they distract learners in lessons and reviews.", flags=re.I | re.S)
    add(r"<(strong|b)>.*?</\1>", "Bold text", "WaniKani content doesn't use bold.", flags=re.S)
    add(rf"<(em|i)>[^<]*[{_JA}][^<]*</\1>", "Japanese in italics", "Don't italicize Japanese text.")

    text, origin = strip_tags(text)
    add = _checker(rows, text, origin)
    add(r"\w*[‘’“”]\w*", "Curly quotation marks", "WaniKani uses straight ones: ' and \".", fix="quotes")
    for pattern, use in _WORDS:
        add(pattern, "Spelling: {}", "Use " + use + ("" if use.endswith(".") else "."))
    add(_ORDINAL, "Ordinal number: {}", "Spell it out: first, second, third.")
    add(_PRONOUN, "{}", "Use “they”, “them” or “their”.")
    add(_EMOJI, "Emoji", "WaniKani content doesn't use emoji (rare exceptions, like the poop radical).")
    add(rf"[A-Za-z]*[A-Za-z{_JA}]\((?![a-z]{{1,3}}\))", "No space before (", "For example: 食べる (to eat).")
    add(r"\band/or\b", "“and/or” in the text", "Use “and” or “or”.", flags=re.I)
    add(r"\w*\S—\w*|—\S\w*", "Dash without spaces", "Put a space on both sides of — .")
    add(r"[A-Za-z]+[\"”][.,](?!\.)", "Period or comma after the closing quotation mark", "Put it inside: \"like this.\"")
    add(r"[A-Za-z]*[A-Za-z,](?:\.{3}|…)[A-Za-z]+", "No space after an ellipsis", "For example: you... this.")
    add(r", too[.!?]", "Comma before “too”", "For example: I can read this too.")
    add(r"[¥￥]\s?[\d,]+ yen\b", "¥ and “yen” together", "Use one: ¥5,000 or 5,000 yen.")
    add(r"\d+:00 ?[ap]\.m\.", "“:00” isn't needed", "For example: 5 a.m.")
    add(r"[ap]\.m\. in the (?:morning|afternoon|evening)", "The time of day is there twice", "Use 5:30 a.m. or 5:30 in the morning.")
    add(r"\b(?:1[3-9]|2[0-3]):[0-5]\d\b", "24-hour clock", "Use the 12-hour clock with a.m. or p.m.")
    add(r"\b(?:Mr|Mrs|Ms|Dr)\.? [A-Z][a-zō]+-(?:san|sensei|sama|kun|chan)\b", "Two titles: {}", "Use Mrs. Suzuki or Suzuki-san, not both.")
    add(r"(?<![A-Z])&|&(?![A-Z])", "“&” in the text", "Use “and”, except in names like AT&T.", kind="note")
    add(r"\b(?:i\.e\.|e\.g\.)", "{}", "It's clearer to write it in words. If you keep it, put a comma after it.", kind="note")
    # Dates are fine: "October 10" (hidden with * so the positions stay the same).
    no_dates = _DATE.sub(lambda m: "*" * len(m.group(0)), text)
    _checker(rows, no_dates, origin)(_NUMBER, "Number in digits: {}", "Spell out one to one hundred, except times, money and measurements.", kind="note")
    add(r"; (?!I\b)[A-Z][a-z]+", "Capital letter after a semicolon", "Only names start with a capital letter there.", kind="note")
    return rows


def japanese(text):
    rows = []
    text = text or ""
    add = _checker(rows, text, range(len(text)))
    add(r"wani ?kani|tofugu|鰐蟹", "{} in Japanese", "Write ワニカニ and トーフグ.", flags=re.I)
    add(_EMOJI, "Emoji", "WaniKani content doesn't use emoji.")
    add(r"</?(?:em|i|strong|b)>", "Italics or bold in Japanese", "Japanese text has no italics or bold.")
    return rows
