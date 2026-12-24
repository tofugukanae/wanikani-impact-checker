"""Runs the sound keyword check on all WaniKani reading mnemonics.

    SOUND_KEYWORDS_FILE=… ./venv/bin/python -W ignore tools/sound_keywords_report.py
"""

import collections
import os
import random
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import sound_keywords  # noqa: E402
import wk_data  # noqa: E402

wk_data.refresh()
sound_keywords.refresh()
hits, texts, marks, known = collections.defaultdict(list), 0, 0, 0
import content_checker  # noqa: E402

for record in wk_data.store().of_type("kanji", "vocabulary"):
    view = content_checker.subject_view(wk_data.store(), record.subject_id)
    markup = next((f["text"] for f in view["fields"].get("reading") or [] if f["key"] == "reading_mnemonic"), "") or ""
    if "<reading>" not in markup:
        continue
    texts += 1
    marks += markup.count("<reading>")
    result = sound_keywords.check(markup)
    known += sum(k["items"] is not None for k in result["keywords"])
    for row in result["rows"]:
        assert all(0 <= a < b <= len(markup) for a, b in row["spans"]), (record.characters, row)
        name = re.sub(r"“.*?”|[\u3040-\u30ff・]+", "…", row["title"])
        a, b = row["spans"][0]
        hits[name].append(f"{record.characters} {row['title']} | {row['detail']} | …{markup[max(0, a - 40):b + 30]!r}")
print(texts, "texts,", marks, "highlights,", known, "keywords recognized")
random.seed(int(sys.argv[1]) if len(sys.argv) > 1 else 3)
for name, items in sorted(hits.items(), key=lambda x: -len(x[1])):
    print(f"\n{len(items)}  {name}")
    for line in random.sample(items, min(14, len(items))):
        print("   ", line)
