"""Checks reading keywords against the Sound Keywords databases in Notion.

"We try to use the same keyword for each sound." ([Guideline] Mnemonics, Hints &
Explanations). This file reads two databases (read only, never writes):
- WK Reading Sounds: a sound (か), and sometimes its Primary Keyword,
- WK Sound Keywords: a keyword (car), its sound(s), its meaning ("Car as in
  “drive a car.”") and the WaniKani readings that use it.

check(text, readings) returns {"rows": […], "keywords": […]}:
- rows: like the rows of mnemonic_rules.py. Mostly "note" (ℹ), because a custom
  keyword is fine when it works better.
- keywords: every keyword found, with its meaning, so editors can see if they
  use it in the same sense ("key" is a house key, not "the key to success").

The standard keyword of a sound is its Primary Keyword. Without one, it is the
keyword most items use, but only if it is clearly the most common.

The databases are read once an hour, in the background. For tests without
Notion, set SOUND_KEYWORDS_FILE to a JSON file with the same content.
"""

import json
import re
import threading
import time
from difflib import SequenceMatcher
from os import getenv

import notion_plan
import notion_ticket
import style_rules

KEYWORDS_ID = "4298c1de-cb9d-8155-904a-000be447bbf9"
SOUNDS_ID = "4298c1de-cb9d-81a5-9348-000b789b75e9"
MAX_AGE = 3600
RETRY_AFTER = 300

_LETTER = r"[A-Za-z'’-]"
_KANA = r"[\u3040-\u30ff]"
_JA = re.compile(r"[\u3005\u3040-\u30ff\u3400-\u9fff]")
_MARK = re.compile(r"<reading>(.*?)</reading>", re.S)

_state = {"data": None, "at": 0.0, "tried": 0.0, "error": ""}
_lock = threading.Lock()


# --- Reading the databases -----------------------------------------------------


def _all_pages(data_source_id):
    rows, cursor = [], None
    while True:
        body = {"page_size": 100, **({"start_cursor": cursor} if cursor else {})}
        page = notion_ticket._call("POST", f"data_sources/{data_source_id}/query", body)
        rows += page["results"]
        cursor = page.get("next_cursor") if page.get("has_more") else None
        if not cursor:
            return rows


def _plain(prop):
    return "".join(t["plain_text"] for t in (prop or {}).get(prop["type"], [])).strip() if prop else ""


def _relation(page, prop):
    """Page ids (Notion sends only the first 25)."""
    return [r["id"] for r in (page["properties"].get(prop) or {}).get("relation") or []]


def _from_notion():
    keyword_pages, sound_pages = _all_pages(KEYWORDS_ID), _all_pages(SOUNDS_ID)
    sounds = {p["id"]: _plain(p["properties"].get("Sound")) for p in sound_pages}
    primary = {}
    for page in sound_pages:
        name = _plain(page["properties"].get("Primary Keyword"))
        if name:
            primary[sounds[page["id"]]] = name
    keywords = []
    for page in keyword_pages:
        count = (page["properties"].get("# of WK items") or {}).get("rollup", {}).get("number")
        keywords.append({
            "name": _plain(page["properties"].get("Keyword")),
            "meaning": _plain(page["properties"].get("Keyword meaning")),
            "items": int(count) if count is not None else len(_relation(page, "WK Vocab & Kanji Readings")),
            "sounds": [sounds[i] for i in _relation(page, "WK Reading Sounds") if sounds.get(i)],
        })
    return {"keywords": keywords, "primary": primary}


def _load():
    path = getenv("SOUND_KEYWORDS_FILE")
    if path:
        with open(path, encoding="utf-8") as file:
            return json.load(file)
    return _from_notion()


def is_configured():
    return bool(getenv("SOUND_KEYWORDS_FILE")) or notion_plan.is_configured()


def refresh():
    """Reads the databases again. If that fails, the old data stays."""
    if not is_configured() or not _lock.acquire(blocking=False):
        return
    try:
        _state["tried"] = time.time()
        _state.update(data=Index(_load()), at=time.time(), error="")
        print(f"Sound keywords: {len(_state['data'].keywords)} loaded", flush=True)
    except Exception as error:
        _state["error"] = str(error)[:200]
        print(f"Could not load the sound keywords: {error}", flush=True)
    finally:
        _lock.release()


def refresh_if_old():
    """Starts a refresh in the background. Nobody waits for it."""
    now = time.time()
    if is_configured() and now - _state["at"] > MAX_AGE and now - _state["tried"] > RETRY_AFTER:
        threading.Thread(target=refresh, daemon=True).start()


def index():
    refresh_if_old()
    return _state["data"]


# --- Finding keywords ------------------------------------------------------------


def hiragana(text):
    return "".join(chr(ord(c) - 0x60) if "ァ" <= c <= "ヶ" else c for c in text)


def normalize(name):
    """"Hah!" = "hah". A note in brackets is left out: "Sue (person's name)" = "sue"."""
    name = re.sub(r"\([^)]*\)", "", name.lower()).replace("’", "'").replace("‘", "'")
    return re.sub(r"\s+", " ", re.sub(r"[^\w' ]", " ", name)).strip(" '")


class Index:
    def __init__(self, data):
        self.keywords = [k for k in data["keywords"] if normalize(k["name"])]
        self.by_name, self.by_sound = {}, {}
        for keyword in self.keywords:
            self.by_name.setdefault(normalize(keyword["name"]), []).append(keyword)
            for sound in keyword["sounds"]:
                self.by_sound.setdefault(hiragana(sound), []).append(keyword)
        self.primary = {hiragana(sound): name for sound, name in data["primary"].items()}

    def standard(self, sound):
        """(names, items) of the sound's standard keyword, or None."""
        used = sorted(self.by_sound.get(sound, []), key=lambda k: -k["items"])
        if self.primary.get(sound):
            names = [n.strip() for n in self.primary[sound].split(",") if n.strip()]
            items = sum(k["items"] for k in used if normalize(k["name"]) in {normalize(n) for n in names})
            return names, items
        if used and used[0]["items"] >= 3 and (len(used) == 1 or used[0]["items"] >= 2 * used[1]["items"]):
            return [used[0]["name"]], used[0]["items"]
        return None


class _Found:
    """One highlighted keyword in a text."""

    def __init__(self, text, match, end):
        self.tag = re.sub(r"<[^>]+>", "", match.group(1)).strip()
        self.span = list(match.span(1))
        kind = _KANA if _JA.search(self.tag) else _LETTER
        before = re.search(rf"{kind}*$", text[:match.start()]).group()
        after = re.match(rf"{kind}*", text[match.end():]).group()
        self.word = before + self.tag + after
        self.sounds = []
        if _JA.search(self.tag):
            if re.fullmatch(rf"{_KANA}+", self.tag):
                self.sounds = [hiragana(self.tag)]
        bracket = re.search(r"[(（]([^()（）]*[\u3040-\u30ff][^()（）]*)[)）]", re.sub(r"<[^>]+>", "", text[match.end():end]))
        if bracket:
            self.sounds = [hiragana(s) for s in re.findall(rf"{_KANA}+", bracket.group(1))]

    def names(self):
        words = [self.word, self.tag, re.sub(r"(?:'s|s)$", "", self.word), re.sub(r"['’]?s?$", "s", self.word)]
        words += [re.sub(r"(.)\1{2,}", r"\1" * n, self.word.lower()) for n in (1, 2)]  # "OHHHH", "EEEEK"
        return list(dict.fromkeys(normalize(w) for w in words if normalize(w)))


def found_in(text):
    marks = list(_MARK.finditer(text))
    found = [_Found(text, m, marks[i + 1].start() if i + 1 < len(marks) else len(text)) for i, m in enumerate(marks)]
    # Two keywords can share one bracket: "two" + "Ras" (つら).
    for i in range(len(found) - 2, -1, -1):
        if not found[i].sounds:
            found[i].sounds = found[i + 1].sounds
    return found


def _alike(word, name):
    if min(len(word), len(name)) < 3:
        return False
    return word.startswith(name) or name.startswith(word) or SequenceMatcher(None, word, name).ratio() >= 0.8


def _same_family(name, standard):
    """"ma" and "mama", "Hah" and "HAHAHA!": not worth a note."""
    a, b = normalize(name), normalize(standard)
    return a.startswith(b) or b.startswith(a)


def _match(index, item):
    """The database keywords this could be, with the right sound first."""
    for name in item.names():
        keywords = index.by_name.get(name) or []
        right = [k for k in keywords if any(hiragana(s) in sound for s in k["sounds"] for sound in item.sounds)]
        if right:
            return right, True
    # Another form or spelling of a keyword for this sound: "kayaking" = kayak, "Shougun" = Shogun.
    word = normalize(item.word)
    for sound in item.sounds:
        near = [k for s, keywords in index.by_sound.items() if s in sound and len(s) > 1 for k in keywords if _alike(word, normalize(k["name"]))]
        if near:
            return near, True
    for name in item.names()[:2]:
        if index.by_name.get(name):
            return index.by_name[name], False
    return [], False


def _row(title, detail, item):
    return {"kind": "note", "title": title, "detail": detail, "spans": [item.span]}


def _count(items):
    return f" ({items} item{'' if items == 1 else 's'})" if items else ""


def check(markup, index=None):
    index = index or _state["data"]
    if not index:
        return {"rows": [], "keywords": []}
    text, origin = style_rules.strip_tags(markup or "", r"</?ja>")
    rows, listed = [], []
    for item in found_in(text):
        matches, right_sound = _match(index, item)
        if matches and right_sound:
            keyword = max(matches, key=lambda k: k["items"])
            sound = max((hiragana(s) for s in keyword["sounds"] if any(hiragana(s) in x for x in item.sounds)), key=len)
            listed.append({"name": keyword["name"], "sound": sound, "items": keyword["items"], "meaning": keyword["meaning"]})
            # "bun" (ぶん), not "buns": the "s" isn't part of the sound.
            tag = normalize(item.tag)
            if tag.endswith("s") and tag[:-1] == normalize(keyword["name"]) and not re.search(r"[すずつづし]$", item.sounds[0]):
                rows.append(dict(_row(f"The plural “s” is highlighted: “{item.tag}”",
                                      f"Highlight only the part that matches the sound: {item.tag[:-1]} ({sound}).", item), kind="warn"))
            standard = index.standard(sound)
            if standard and keyword["items"] < standard[1] and not any(_same_family(keyword["name"], n) for n in standard[0]):
                rows.append(_row(f"“{keyword['name']}” isn't the usual keyword for {sound}",
                                 f"Usual: “{', '.join(standard[0])}”{_count(standard[1])}. “{keyword['name']}”{_count(keyword['items'])}.", item))
            continue
        if not item.sounds or _JA.search(item.tag):
            continue  # no reading to compare, or the Japanese reading itself
        sound = item.sounds[0]
        if not index.by_sound.get(sound):
            # Nothing to compare with: often a custom keyword for a whole reading.
            listed.append({"name": item.word, "sound": sound, "items": None, "meaning": f"The Sound Keywords database has no keyword for {sound} yet."})
            continue
        standard = index.standard(sound)
        if standard and any(_same_family(item.word, name) for name in standard[0]):
            continue
        usual = [k["name"] for k in sorted(index.by_sound.get(sound, []), key=lambda k: -k["items"])[:4]]
        tip = f"Usual keyword for {sound}: “{', '.join(standard[0])}”{_count(standard[1])}." if standard \
            else f"Keywords for {sound}: {', '.join(f'“{n}”' for n in usual)}."
        other = "・".join(dict.fromkeys(s for k in matches for s in k["sounds"]))
        if other:
            rows.append(_row(f"“{item.word}” is the keyword for another sound: {other}", tip, item))
        else:
            rows.append(_row(f"“{item.word}” isn't in the Sound Keywords database for {sound}",
                             tip + " A new keyword is fine if it works better.", item))
    for row in rows:
        row["spans"] = style_rules.move_spans(row["spans"], origin)
    unique = list({(k["name"], k["sound"]): k for k in listed}.values())
    return {"rows": rows, "keywords": unique}
