"""Movement plans from Notion's "Add + Move + Hide" database.

Instead of uploading a CSV, an editor types a Project name (for example
"[2026-6 RKV project]"). This file reads that project's pages from Notion
(read only, never writes) and turns them into the same CSV text the
"Upload Level Change Plan CSV" form takes, so all the checks work the same.

Needs the environment variable NOTION_TOKEN (the same Notion key the Content
Ticket Helper uses).

Which pages are used:
- Task "Addition" or "Movement" (Hide, Content Update, Radical Artwork are
  skipped),
- Type Radical, Kanji or Vocab (Kana Vocab is skipped: the checks don't
  support it yet),
- not finished yet (Status "☑️ Published/Moved/Done" or "Archived" is
  skipped: WaniKani already has those changes),
- with a 新-Level (pages without one are skipped and counted).
Titles like "Can - 缶" or "SKV 庫" become 缶 / 庫.
"""

import csv
import re
import time
from io import StringIO
from os import getenv

import requests

DATA_SOURCE_ID = "02688216-cdb5-4a31-8046-3ac7f0cbde42"  # Add + Move + Hide
NOTION_VERSION = "2025-09-03"
HUB_URL = "https://app.notion.com/p/tofugu/03d0262d4bf24b58bb0c5dc22502bad7?v=9022d4365b764040855402b1b6678dd1"

USED_TASKS = {"Addition", "Movement"}
TYPE_FOR_CSV = {"Radical": "radical", "Kanji": "kanji", "Vocab": "vocabulary"}
DONE_STATUSES = {"☑️ Published/Moved/Done", "Archived"}

_projects_cache = {"at": 0.0, "names": []}


class NotionPlanError(Exception):
    pass


def is_configured():
    return bool(getenv("NOTION_TOKEN"))


def _call(method, path, body=None):
    token = getenv("NOTION_TOKEN")
    if not token:
        raise NotionPlanError("Notion is not connected (NOTION_TOKEN is not set).")
    response = requests.request(
        method,
        f"https://api.notion.com/v1/{path}",
        json=body,
        headers={
            "Authorization": f"Bearer {token}",
            "Notion-Version": NOTION_VERSION,
            "Content-Type": "application/json",
        },
        timeout=30,
    )
    if response.status_code != 200:
        raise NotionPlanError(f"Notion answered {response.status_code}: {response.text[:200]}")
    return response.json()


def list_projects():
    """Project names (newest first, as in Notion), cached for 10 minutes."""
    if time.time() - _projects_cache["at"] < 600 and _projects_cache["names"]:
        return _projects_cache["names"]
    data = _call("GET", f"data_sources/{DATA_SOURCE_ID}")
    project = data.get("properties", {}).get("Project", {})
    names = [option["name"] for option in project.get("select", {}).get("options", [])]
    _projects_cache.update(at=time.time(), names=names)
    return names


def _text(prop):
    if not prop:
        return ""
    kind = prop.get("type")
    value = prop.get(kind)
    if kind in ("title", "rich_text"):
        return "".join(part.get("plain_text", "") for part in value or []).strip()
    if kind == "number":
        return "" if value is None else str(int(value)) if float(value).is_integer() else str(value)
    if kind == "select":
        return (value or {}).get("name", "")
    if kind == "formula":
        inner = value or {}
        result = inner.get(inner.get("type"))
        if isinstance(result, float) and result.is_integer():
            result = int(result)
        return "" if result is None else str(result)
    return ""


def _names(prop):
    if not prop:
        return []
    kind = prop.get("type")
    if kind == "multi_select":
        return [o.get("name", "") for o in prop.get("multi_select") or []]
    if kind == "select" and prop.get("select"):
        return [prop["select"].get("name", "")]
    if kind == "status" and prop.get("status"):
        return [prop["status"].get("name", "")]
    return []


_ASCII_WORD = re.compile(r"^[\x00-\x7f]+$")


def clean_characters(title):
    """Page titles are sometimes "Can - 缶" or "SKV 庫": keep the Japanese part."""
    title = title.split(" - ")[-1].strip()
    words = [w for w in title.split() if not _ASCII_WORD.match(w)]
    return words[-1] if words else title


def project_plan(project, current_level_of=None):
    """→ (csv_text, summary) for one project. summary counts what was used/skipped.

    current_level_of(characters, type) → WaniKani level, used when a
    Movement page has no 今-Level yet."""
    project = (project or "").strip()
    if not project:
        raise NotionPlanError("Type a Project name.")
    known = list_projects()
    if project not in known:
        close = [name for name in known if project.lower() in name.lower()]
        hint = f' Did you mean: {", ".join(close[:3])}?' if close else ""
        raise NotionPlanError(f'No Project called "{project}" in Add + Move + Hide.{hint}')

    pages, cursor = [], None
    while True:
        body = {"filter": {"property": "Project", "select": {"equals": project}}, "page_size": 100}
        if cursor:
            body["start_cursor"] = cursor
        data = _call("POST", f"data_sources/{DATA_SOURCE_ID}/query", body)
        pages.extend(data.get("results", []))
        if not data.get("has_more"):
            break
        cursor = data.get("next_cursor")

    out = StringIO()
    writer = csv.writer(out)
    writer.writerow(["Subjects", "Type", "今-Level", "新-Level"])
    summary = {"pages": len(pages), "used": 0, "moves": 0, "additions": 0,
               "skipped_done": 0, "skipped_no_level": 0, "skipped_other": 0}
    for page in pages:
        props = page.get("properties", {})
        tasks = set(_names(props.get("Task")))
        types = [t for t in _names(props.get("Type")) if t in TYPE_FOR_CSV]
        statuses = set(_names(props.get("Status")))
        if not (tasks & USED_TASKS) or not types:
            summary["skipped_other"] += 1
            continue
        if statuses & DONE_STATUSES:
            summary["skipped_done"] += 1
            continue
        characters = clean_characters(_text(props.get("Subjects")))
        subject_type = TYPE_FOR_CSV[types[0]]
        new = _text(props.get("新-Level"))
        if not new:
            summary["skipped_no_level"] += 1
            continue
        current = ""
        if "Movement" in tasks:
            current = _text(props.get("今-Level"))
            if not current and current_level_of:
                level = current_level_of(characters, subject_type)
                current = str(level) if level else ""
        writer.writerow([characters, subject_type, current, new])
        summary["used"] += 1
        summary["moves" if current else "additions"] += 1
    return out.getvalue(), summary
