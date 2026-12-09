"""The Content Checker tab: find a subject and load its content.

The page (templates/dashboard.html) asks these functions through small JSON
routes in main.py:

- search(store, query)   → subjects that match characters, a meaning, a
                           WaniKani link or a subject ID
- subject_view(store, id) → the subject's info and its content, grouped by
                           content type (meaning, reading, sentences,
                           collocations)

Text is sent to the page in WK markup (<kanji>…</kanji>, <ja>…</ja>), the
same markup WK Admin uses. The page shows it as colored code.
"""

import re
from urllib.parse import unquote

TYPE_LABEL = {
    "radical": "Radical",
    "kanji": "Kanji",
    "vocabulary": "Vocabulary",
    "kana_vocabulary": "Kana vocabulary",
}
TYPE_ORDER = {"radical": 0, "kanji": 1, "vocabulary": 2, "kana_vocabulary": 3}
MAX_RESULTS = 30

_WK_LINK = re.compile(r"wanikani\.com/(?:admin/subjects/(\d+)|(radicals|kanji|vocabulary)/([^/?#\s]+))")


def _data(record):
    return record.payload.get("data", {})


def _meanings(record, kinds=("primary", "alternative")):
    """Visible meanings, primary first (offline items: {"kind", "text"})."""
    meanings = _data(record).get("meanings") or []
    rows = [m for m in meanings if m.get("kind") in kinds]
    rows.sort(key=lambda m: 0 if m.get("kind") == "primary" else 1)
    return [{"text": m.get("text", ""), "kind": m.get("kind", "")} for m in rows]


def _primary_meaning(record):
    meanings = _meanings(record, ("primary",))
    return meanings[0]["text"] if meanings else ""


def _summary(record):
    return {
        "id": record.subject_id,
        "type": record.subject_type,
        "type_label": TYPE_LABEL.get(record.subject_type, record.subject_type),
        "characters": record.characters or "",
        "level": record.level,
        "meaning": _primary_meaning(record),
    }


def search(store, query):
    """Subjects for the search box, best matches first."""
    query = (query or "").strip()
    if not query:
        return []

    link = _WK_LINK.search(query)
    if link:
        if link.group(1):
            record = store.get(int(link.group(1)))
            return [_summary(record)] if record else []
        object_type = {"radicals": "radical", "kanji": "kanji", "vocabulary": "vocabulary"}[link.group(2)]
        slug = unquote(link.group(3))
        found = [r for r in store.of_type(object_type, "kana_vocabulary" if object_type == "vocabulary" else object_type)
                 if (r.characters == slug) or (_primary_meaning(r).lower().replace(" ", "-") == slug.lower())]
        return [_summary(r) for r in found]

    if query.isdigit():
        record = store.get(int(query))
        return [_summary(record)] if record else []

    exact, starts, meaning_exact, meaning_partial = [], [], [], []
    lower = query.lower()
    for record in store.all:
        characters = record.characters or ""
        if characters == query:
            exact.append(record)
        elif characters.startswith(query):
            starts.append(record)
        else:
            texts = [m["text"].lower() for m in _meanings(record, ("primary", "alternative", "allowed"))]
            if lower in texts:
                meaning_exact.append(record)
            elif len(lower) >= 3 and any(lower in t for t in texts):
                meaning_partial.append(record)

    def order(records):
        return sorted(records, key=lambda r: (TYPE_ORDER.get(r.subject_type, 9), r.level or 0, r.subject_id))

    results = order(exact) + order(meaning_exact) + order(starts) + order(meaning_partial)
    return [_summary(r) for r in results[:MAX_RESULTS]]


def _readings(record):
    readings = _data(record).get("readings") or []
    order = {"primary": 0, "alternative": 1}
    rows = sorted(readings, key=lambda r: order.get(r.get("kind"), 2))
    return [{"text": r.get("text", ""), "kind": r.get("kind", ""), "type": r.get("type", "")} for r in rows]


def _components(store, record):
    rows = []
    for subject_id in _data(record).get("components") or []:
        component = store.get(subject_id)
        if component:
            rows.append(_summary(component))
    return rows


def _fields(record):
    """Mnemonic/hint fields for each content type, in the WK Admin order."""
    data = _data(record)

    def field(key, label):
        return {"key": key, "label": label, "text": (data.get(key) or "").strip()}

    if record.subject_type == "radical":
        return {"meaning": [field("meaning_mnemonic", "Meaning mnemonic")]}
    if record.subject_type == "kanji":
        return {
            "meaning": [field("meaning_mnemonic", "Meaning mnemonic"), field("meaning_hint", "Meaning hint")],
            "reading": [field("reading_mnemonic", "Reading mnemonic"), field("reading_hint", "Reading hint")],
        }
    # Vocabulary (and kana vocabulary): explanations, no hints.
    fields = {"meaning": [field("meaning_mnemonic", "Meaning explanation")]}
    if record.subject_type == "vocabulary":
        fields["reading"] = [field("reading_mnemonic", "Reading explanation")]
    return fields


def _sentences(record):
    return [
        {"ja": s.get("ja", ""), "en": s.get("en", "")}
        for s in _data(record).get("context_sentences") or []
        if s.get("ja")
    ]


def _collocations(record):
    patterns = []
    for pattern in _data(record).get("patterns_of_use") or []:
        rows = [
            {"ja": c.get("japanese", ""), "en": c.get("english", "")}
            for c in pattern.get("collocations") or []
            if c.get("japanese")
        ]
        patterns.append({"name": pattern.get("name", ""), "collocations": rows})
    return patterns


def subject_view(store, subject_id):
    record = store.get(subject_id)
    if not record:
        return None
    data = _data(record)
    view = _summary(record)
    view.update(
        meanings=_meanings(record),
        all_meanings=_meanings(record, ("primary", "alternative", "allowed", "warned", "blocked")),
        readings=_readings(record),
        components=_components(store, record),
        parts_of_speech=data.get("parts_of_speech") or [],
        lesson_position=data.get("lesson_position"),
        fields=_fields(record),
        sentences=_sentences(record) if record.subject_type in ("vocabulary", "kana_vocabulary") else [],
        collocations=_collocations(record) if record.subject_type in ("vocabulary", "kana_vocabulary") else [],
        admin_url=f"https://www.wanikani.com/admin/subjects/{record.subject_id}",
    )
    return view
