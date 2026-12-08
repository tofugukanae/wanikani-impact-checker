"""Sends the words the Sentence checker found that WaniKani doesn't teach to
the word log (the Content Ticket Helper's D1 database, POST /checker/words).

Editors can later see which words come up most often — information for new
additions. Groups: grammar and name (hidden on the page), kana, kanji_word,
kanji (one kanji). One example sentence is sent with each word.

Settings (.env): CHECKER_WORDS_URL (e.g. https://<worker>/checker/words) and
CHECKER_SECRET. If they are not set, nothing is sent. Sending happens in the
background: a slow or failed request never slows down or breaks a check.
"""

import re
import threading
from os import getenv

import requests

SENTENCE_END = re.compile(r"[。！？!?\n]")


def sentence_around(text, position):
    """The sentence of the text that contains this position."""
    start = 0
    for match in SENTENCE_END.finditer(text):
        if match.end() > position:
            return text[start:match.end()].strip()
        start = match.end()
    return text[start:].strip()


def build_entries(text, words):
    return [
        {"word": w["characters"], "group": w["group"], "example": sentence_around(text, w.get("begin", 0))[:300]}
        for w in words
    ]


def send(text, words):
    url, secret = getenv("CHECKER_WORDS_URL"), getenv("CHECKER_SECRET")
    if not url or not secret or not words:
        return
    entries = build_entries(text, words)

    def post():
        try:
            requests.post(url, json={"words": entries}, headers={"Authorization": f"Bearer {secret}"}, timeout=10)
        except Exception as error:  # the log is extra information; never break a check
            print(f"[word_log] could not send: {error}", flush=True)

    threading.Thread(target=post, daemon=True).start()
