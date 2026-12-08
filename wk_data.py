"""WaniKani data for the checker, kept in memory.

The data comes from the Content Ticket Helper (Cloudflare Worker), which
syncs WaniKani's /offline items every hour and saves them as one file,
subjects.json.gz. This app reads that file:

- at start, and
- again when it is older than one hour (checked when someone uses the app;
  if the file did not change, nothing is downloaded), or
- when someone presses "Reload WaniKani data".

Where the file comes from (environment variables):
- WK_DATA_FILE: a local path to subjects.json.gz (for testing), or
- WK_DATA_URL + WK_DATA_TOKEN: the Worker's address and secret.

A copy of the last download is kept in data/subjects.json.gz, so a restart
works even if the Worker can't be reached.

Each item is converted to the shape the rest of the app was written for
(WaniKani's public API: {"object": "vocabulary", "data": {...}}), so the
checks work the same as before.
"""

import gzip
import html
import json
import re
import threading
import time
from os import getenv
from pathlib import Path

import requests

CACHE_PATH = Path("data") / "subjects.json.gz"
REFRESH_SECONDS = 60 * 60

OBJECT_BY_TYPE = {
    "Radical": "radical",
    "Kanji": "kanji",
    "Vocabulary": "vocabulary",
    "KanaVocabulary": "kana_vocabulary",
}


# --- Converting one /offline item ------------------------------------------

_MARK = re.compile(r'<mark\b[^>]*\btitle="([^"]+)"[^>]*>(.*?)</mark>', re.S)
_JA_SPAN = re.compile(r'<span\b[^>]*\blang="ja"[^>]*>(.*?)</span>', re.S)
_PARAGRAPH_BREAK = re.compile(r"</p>\s*<p\b[^>]*>", re.S)
_ANY_TAG_P_SPAN = re.compile(r"</?(?:p|span)\b[^>]*>", re.S)


def html_to_markup(text):
    """WaniKani HTML → WK markup, like the public API.

    <mark title="Kanji">x</mark> → <kanji>x</kanji> (same for Radical,
    Vocabulary, Reading), <span lang="ja">x</span> → <ja>x</ja>,
    paragraphs → blank lines, other <p>/<span> tags removed.
    """
    if not text:
        return text
    text = _MARK.sub(lambda m: f"<{m.group(1).strip().lower()}>{m.group(2)}</{m.group(1).strip().lower()}>", text)
    text = _JA_SPAN.sub(r"<ja>\1</ja>", text)
    text = _PARAGRAPH_BREAK.sub("\n\n", text)
    text = _ANY_TAG_P_SPAN.sub("", text)
    return html.unescape(text).strip()


def convert_item(item):
    """One /offline item → {"id", "object", "data"} like the public API."""
    characters = item.get("characters")
    data = dict(item)  # keep everything (lesson_position, patterns_of_use, readings, …)
    data["characters"] = characters if isinstance(characters, str) else None  # image radicals
    data["hidden_at"] = None  # the /offline items list only has subjects that are not hidden
    data["context_sentences"] = [
        {"ja": s.get("japanese") or "", "en": s.get("english") or ""}
        for s in (item.get("sentences") or [])
    ]
    for field in ("meaning_mnemonic", "reading_mnemonic", "meaning_hint", "reading_hint"):
        if field in item:
            data[field] = html_to_markup(item.get(field))
    return {
        "id": item["id"],
        "object": OBJECT_BY_TYPE.get(item.get("type"), str(item.get("type", "")).lower()),
        "data": data,
    }


class SubjectRecord:
    """One subject, with the same attributes the old database rows had."""

    __slots__ = ("subject_id", "object", "subject_type", "characters", "level", "payload", "lesson_order")

    def __init__(self, converted):
        data = converted["data"]
        self.subject_id = converted["id"]
        self.object = converted["object"]
        self.subject_type = converted["object"]
        self.characters = data.get("characters")
        self.level = data.get("level")
        self.payload = converted
        position = data.get("lesson_position")
        self.lesson_order = (
            self.level * 1000 + position
            if isinstance(self.level, int) and isinstance(position, int)
            else None
        )


# --- The store ---------------------------------------------------------------


class SubjectStore:
    def __init__(self, raw_file):
        self.built_at = raw_file.get("built_at")
        self.last_updated_at = raw_file.get("last_updated_at")
        records = [SubjectRecord(convert_item(item)) for item in raw_file.get("items", [])]
        records.sort(key=lambda record: record.subject_id)  # same order as before (by id)
        self.all = records
        self.by_id = {record.subject_id: record for record in records}
        self._by_type = {}
        self._by_characters_and_type = {}
        for record in records:
            self._by_type.setdefault(record.subject_type, []).append(record)
            if record.characters:
                self._by_characters_and_type.setdefault((record.characters, record.subject_type), []).append(record)

    def of_type(self, *subject_types):
        if len(subject_types) == 1:
            return list(self._by_type.get(subject_types[0], []))
        return [record for record in self.all if record.subject_type in subject_types]

    def get(self, subject_id):
        return self.by_id.get(subject_id)

    def find(self, characters, subject_type):
        return list(self._by_characters_and_type.get((characters, subject_type), []))

    def count(self):
        return len(self.all)


_lock = threading.Lock()
_store = None
_last_check = 0.0
_etag = None
_last_error = None


def _read_gzip_json(raw_bytes):
    return json.loads(gzip.decompress(raw_bytes))


def _download():
    """Returns new file bytes, or None if the file did not change."""
    global _etag
    local_path = getenv("WK_DATA_FILE")
    if local_path:
        return Path(local_path).read_bytes()

    url = getenv("WK_DATA_URL")
    token = getenv("WK_DATA_TOKEN")
    if not url or not token:
        raise RuntimeError("Set WK_DATA_FILE, or WK_DATA_URL and WK_DATA_TOKEN.")
    headers = {"Authorization": f"Bearer {token}"}
    if _etag and _store is not None:
        headers["If-None-Match"] = _etag
    response = requests.get(url, headers=headers, timeout=60)
    if response.status_code == 304:
        return None
    response.raise_for_status()
    _etag = response.headers.get("ETag")
    return response.content


def refresh(force=False):
    """Loads the newest file. Returns a short message for the page."""
    global _store, _last_check, _last_error
    with _lock:
        if not force and _store is not None and time.time() - _last_check < REFRESH_SECONDS:
            return None
        _last_check = time.time()
        # No download address set (e.g. testing on a Mac): use the saved copy.
        if not getenv("WK_DATA_FILE") and not (getenv("WK_DATA_URL") and getenv("WK_DATA_TOKEN")) and CACHE_PATH.exists():
            _store = SubjectStore(_read_gzip_json(CACHE_PATH.read_bytes()))
            _last_error = None
            return f"Using the saved data file from {_store.built_at} ({_store.count()} subjects). No download address is set."
        try:
            raw_bytes = _download()
            if raw_bytes is None:
                _last_error = None
                return "WaniKani data is already up to date."
            new_store = SubjectStore(_read_gzip_json(raw_bytes))
            _store = new_store  # swap in one step: requests in progress keep the old one
            _last_error = None
            try:
                CACHE_PATH.parent.mkdir(exist_ok=True)
                CACHE_PATH.write_bytes(raw_bytes)
            except OSError:
                pass  # the copy is only a fallback
            return f"Loaded {new_store.count()} subjects (data file made {new_store.built_at})."
        except Exception as error:  # keep the data we already have
            _last_error = str(error)
            print(f"[wk_data] refresh failed: {error}", flush=True)
            if _store is None and CACHE_PATH.exists():
                _store = SubjectStore(_read_gzip_json(CACHE_PATH.read_bytes()))
                return f"Could not download new data ({error}). Using the saved copy from {_store.built_at}."
            raise


def store():
    """The current data (loads it the first time; re-checks once an hour)."""
    if _store is None:
        refresh(force=True)
    else:
        try:
            refresh()
        except Exception:
            pass  # keep using what we have
    return _store


def status():
    return {
        "built_at": _store.built_at if _store else None,
        "last_updated_at": _store.last_updated_at if _store else None,
        "count": _store.count() if _store else 0,
        "last_error": _last_error,
    }
