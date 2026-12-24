"""Runs the context sentence and collocation rules on all WaniKani vocabulary.

    ./venv/bin/python -W ignore tools/context_rules_report.py [text to find]
"""

import collections
import os
import random
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import context_rules  # noqa: E402
import main  # noqa: E402
import wk_data  # noqa: E402

only = sys.argv[1] if len(sys.argv) > 1 else None
hits, totals, warned = collections.defaultdict(list), collections.Counter(), collections.Counter()
for record in wk_data.store().of_type("vocabulary", "kana_vocabulary"):
    data = record.payload["data"]
    drafts = {
        "sentences": [{"ja": s.get("japanese"), "en": s.get("english")} for s in data.get("sentences") or []],
        "collocations": [{"ja": c.get("japanese"), "en": c.get("english"), "pattern": p.get("name")}
                         for p in data.get("patterns_of_use") or [] for c in p.get("collocations") or []],
    }
    for kind, rows in drafts.items():
        for row, found in zip(rows, context_rules.check_rows(record, kind, rows, main.context_tokens, main.uses_later_words(record))):
            totals[kind] += 1
            warned[kind] += any(x["kind"] == "warn" for x in found)
            for x in found:
                text = row.get(x["field"]) or ""
                assert all(0 <= a < b <= len(text) for a, b in x["spans"]), (record.characters, x, text)
                name = re.sub(r"“.*”|(?<=use ).+(?= in its)|^\d+|use \S+ in", "…", x["title"])
                name = re.sub(r"only .*", "only …", name)
                hits[f"{x['kind']} {kind[:4]} {name} [{re.sub('Visible.*', '', x['detail'])[:30]}]"].append(
                    f"{record.characters} {x['title']} | {row['ja']} | {row['en']} | {row.get('pattern') or ''}")
print(dict(totals), "with a warning:", dict(warned))
random.seed(3)
for name, items in sorted(hits.items(), key=lambda x: -len(x[1])):
    if only and only not in name:
        continue
    print(f"\n{len(items):5} {name}")
    for x in random.sample(items, min(40 if only else 7, len(items))):
        print("       ", x[:220])
