"""The guideline pages in Notion that the checks come from.

Two kinds of checks use them in different ways:
- The rule checks (mnemonic_rules.py, style_rules.py, context_rules.py) are code.
  When a guideline changes, somebody has to change the code. RULES_FROM says
  when each page was last compared with the code;
  tools/guideline_changes.py lists the pages edited after that.
- The AI check (ai_check.py) reads the pages themselves, so a guideline change
  reaches it within an hour. The page text is never stored in this repository.

Read only. Needs NOTION_TOKEN. For tests without Notion, set GUIDELINES_DIR to
a folder with one "<name>.md" file per page.
"""

import re
import threading
import time
from os import getenv, path

import requests

PAGES = {
    "mnemonics": ("42f8c1decb9d81058faaeb0ea8675ba7", "[Guideline] Mnemonics, Hints & Explanations"),
    "sentences": ("42f8c1decb9d8100bb2cc7540d8065e1", "[Guideline] Context Sentences"),
    "collocations": ("42f8c1decb9d81a18fd0d1758fce0e1e", "[Guideline] Common Word Combinations / Collocations"),
    "meanings": ("42f8c1decb9d81fd94e6c5571478a1c7", "[Guideline] Item Meanings"),
    "style": ("c9f95e64ab144e7bb20d855eae3fcadc", "[WaniKani] General Style Guidelines"),
}
# The page's "last edited" time when the rule checks were last compared with it (UTC).
RULES_FROM = {
    "mnemonics": "2026-12-24T05:02:00Z",
    "sentences": "2026-12-22T03:09:00Z",
    "collocations": "2026-12-24T06:58:00Z",
    "meanings": "2026-12-24T03:53:00Z",
    "style": "2026-12-24T05:28:00Z",
}
MAX_AGE = 3600

_cache = {}
_lock = threading.Lock()


class GuidelineError(Exception):
    pass


def is_configured():
    return bool(getenv("GUIDELINES_DIR") or getenv("NOTION_TOKEN"))


def _get(url):
    response = None
    for attempt in range(3):
        response = requests.get(f"https://api.notion.com/v1/{url}", timeout=60, headers={
            "Authorization": f"Bearer {getenv('NOTION_TOKEN')}", "Notion-Version": "2026-03-11"})
        if response.status_code != 429:
            break
        time.sleep(min(float(response.headers.get("Retry-After") or 2), 20))
    if response.status_code != 200:
        raise GuidelineError(f"Notion answered {response.status_code}")
    return response.json()


def clean(markdown):
    """Keeps the text, the lists and the WaniKani tags. Leaves out crossed-out text,
    images, links, colors and the "📎 Source" lines."""
    text = re.sub(r"<s>.*?</s>|~~.*?~~", "", markdown, flags=re.S)
    text = re.sub(r"<image\b.*?(?:/>|</image>)|!\[[^\]]*\]\([^)]*\)", "", text, flags=re.S)
    text = re.sub(r"<br\s*/?>", "\n", text)
    text = re.sub(r"</?(?!/?(?:radical|kanji|vocabulary|reading|ja)>)[a-zA-Z][^<>]*>", "", text)
    text = re.sub(r"\[([^\]]*)\]\([^)\s]*\)", r"\1", text)
    lines = [line.rstrip() for line in text.split("\n") if line.strip() and "📎" not in line]
    return "\n".join(lines)


def text_of(name):
    page_id, title = PAGES[name]
    with _lock:
        saved = _cache.get(name)
        if saved and time.time() - saved[0] < MAX_AGE:
            return saved[1]
        try:
            folder = getenv("GUIDELINES_DIR")
            if folder:
                with open(path.join(folder, f"{name}.md"), encoding="utf-8") as file:
                    markdown = file.read()
            else:
                data = _get(f"pages/{page_id}/markdown?markdown_version=v2")
                if data.get("truncated"):
                    print(f"Guideline {name}: Notion sent only a part of the page", flush=True)
                markdown = data["markdown"]
            text = clean(markdown)
            if len(text) < 500:
                raise GuidelineError("the page is almost empty")
        except (GuidelineError, requests.RequestException, OSError, KeyError) as error:
            if saved:
                return saved[1]  # an older copy is better than nothing
            raise GuidelineError(f"“{title}” couldn't be read ({error}).")
        _cache[name] = (time.time(), text)
        return text


def last_edited(name):
    return _get(f"pages/{PAGES[name][0]}")["last_edited_time"]
