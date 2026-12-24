"""Runs the style checks on all WaniKani content and counts the results.

    ./venv/bin/python tools/style_rules_report.py [text to find]
"""

import collections
import os
import random
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mnemonic_rules  # noqa: E402
import style_rules  # noqa: E402
import wk_data  # noqa: E402

only = sys.argv[1] if len(sys.argv) > 1 else None
hits, totals = collections.defaultdict(list), collections.Counter()


def check(place, record, text, rows):
    totals[place] += 1
    for r in rows:
        name = f"{r['kind']} {re.sub('“.*”', '…', r['title'])}" + (f" [{r['detail']}]" if "Spelling" in r["title"] else "")
        hits[name].append((place, f"{record.characters or '(image)'} {r['title']} | {text[:110]!r}"))


for record in wk_data.store().all:
    data = record.payload["data"]
    for key in mnemonic_rules.FIELDS:
        if data.get(key):
            check("mnemonics", record, data[key], style_rules.english(data[key]))
    for s in data.get("sentences") or []:
        check("sentences", record, s.get("english") or "", style_rules.english(s.get("english")))
        check("japanese", record, s.get("japanese") or "", style_rules.japanese(s.get("japanese")))
    for p in data.get("patterns_of_use") or []:
        for c in p.get("collocations") or []:
            check("collocations", record, c.get("english") or "", style_rules.english(c.get("english")))
            check("japanese", record, c.get("japanese") or "", style_rules.japanese(c.get("japanese")))
print(dict(totals))
random.seed(2)
for name, items in sorted(hits.items(), key=lambda x: -len(x[1])):
    if only and only not in name:
        continue
    print(f"\n{len(items):5} {name}  {dict(collections.Counter(p for p, _ in items))}")
    for _, x in items if only else random.sample(items, min(4, len(items))):
        print("        ", x[:210])
