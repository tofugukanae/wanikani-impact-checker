"""The guideline pages in Notion that the checks come from.

Two kinds of checks use them in different ways:
- The rule checks (mnemonic_rules.py, style_rules.py, context_rules.py) are code.
  When a guideline changes, somebody has to change the code. RULES_FROM says
  when each page was last compared with the code;
  changes() finds the pages edited after that, once a day, and the Content
  Checker shows them. tools/guideline_changes.py prints the same list.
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

# "Documentation: Change Requests" in Notion says what was changed. These are the
# names of the pages above in its "What Guideline?" property.
REQUESTS_ID = "243181fc-1a4c-4ea9-a672-05d8674d9f72"
REQUEST_NAMES = {
    "mnemonics": ("WK: [Guideline] Mnemonics Hints & Explanations", "WK: [Checklist] Mnemonics",
                  "WK: [Mnemonics] Writing and Editing"),
    "sentences": ("WK: [Guideline] Context Sentences",),
    "collocations": ("WK: [Guideline] Common Word Combinations",),
    "meanings": ("WK: [Guideline] Item Meanings",),
    "style": ("WK: General Style Guideline",),
}
CHANGES_MAX_AGE = 24 * 3600
CHANGES_RETRY_AFTER = 3600

_cache = {}
_lock = threading.Lock()
_changes = {"result": None, "at": 0.0}
_changes_lock = threading.Lock()


class GuidelineError(Exception):
    pass


def is_configured():
    return bool(getenv("GUIDELINES_DIR") or getenv("NOTION_TOKEN"))


def _get(url, body=None):
    response = None
    for attempt in range(3):
        response = requests.request("POST" if body else "GET", f"https://api.notion.com/v1/{url}",
                                    json=body, timeout=60, headers={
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


def _solved_requests(since):
    """Solved change requests that were edited after `since`: [{summary, url, names, edited}]."""
    data = _get(f"data_sources/{REQUESTS_ID}/query", {
        "page_size": 100,
        "filter": {"and": [
            {"property": "Status", "select": {"equals": "Solved"}},
            {"timestamp": "last_edited_time", "last_edited_time": {"on_or_after": since}},
        ]},
    })
    rows = []
    for page in data["results"]:
        props = page["properties"]
        rows.append({
            "summary": "".join(t["plain_text"] for t in props["Request Summary"]["title"]).strip(),
            "url": page["url"],
            "names": {option["name"] for option in props["What Guideline?"]["multi_select"]},
            "edited": page["last_edited_time"],
        })
    return rows


def find_changes():
    """The pages edited after the rule checks were last compared with them. A page's
    "requests" say what changed. Without any, it may be only a small edit."""
    changed = []
    for name, (page_id, title) in PAGES.items():
        edited = last_edited(name)
        if edited[:16] > RULES_FROM[name][:16]:
            changed.append({"name": name, "title": title, "edited": edited,
                            "url": f"https://app.notion.com/p/{page_id}", "requests": []})
    if changed:
        requests_ = _solved_requests(min(RULES_FROM[page["name"]] for page in changed))
        for page in changed:
            page["requests"] = [
                {"summary": r["summary"], "url": r["url"]} for r in requests_
                if r["edited"][:16] >= RULES_FROM[page["name"]][:16]
                and r["names"].intersection(REQUEST_NAMES[page["name"]])]
    return changed


def changes():
    """find_changes(), at most once a day: {"changes": […], "error": ""}."""
    if not getenv("NOTION_TOKEN"):
        return {"changes": [], "error": ""}
    with _changes_lock:
        saved = _changes["result"]
        max_age = CHANGES_RETRY_AFTER if saved and saved["error"] else CHANGES_MAX_AGE
        if saved is None or time.time() - _changes["at"] > max_age:
            try:
                saved = {"changes": find_changes(), "error": ""}
            except (GuidelineError, requests.RequestException, KeyError) as error:
                print(f"Guideline changes couldn't be checked: {error}", flush=True)
                saved = {"changes": saved["changes"] if saved else [], "error": "Notion couldn't be read."}
            _changes.update(result=saved, at=time.time())
        return saved
