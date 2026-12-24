"""Runs the mnemonic rule checks on every live WaniKani item and counts the results.

    ./venv/bin/python tools/mnemonic_rules_report.py            # counts + examples
    ./venv/bin/python tools/mnemonic_rules_report.py "different order"   # list one check

Live items mostly follow the guidelines, so a check with a very high count
probably gives false warnings.
"""

import collections
import os
import random
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mnemonic_rules  # noqa: E402
import wk_data  # noqa: E402

only = sys.argv[1] if len(sys.argv) > 1 else None
store = wk_data.store()
hits, texts, clean = collections.defaultdict(list), 0, 0
for record in store.all:
    data = record.payload["data"]
    for key in mnemonic_rules.FIELDS:
        if not data.get(key):
            continue
        texts += 1
        rows = mnemonic_rules.check_field(store, record, key, data[key], data["meanings"])
        clean += not any(r["kind"] == "warn" for r in rows)
        for r in rows:
            name = f"{r['kind']:4} {record.subject_type[:5]:5} {key.split('_')[0]:7} " + re.sub(r"“.*”|(?<=: ).*|(?<=reading ).*(?= is not)", "…", r["title"])
            hits[name].append(f"{record.characters or '(image)'} (L{record.level}): {r['title']} | {r['detail']}")
print(f"{texts} texts, {100 * clean / texts:.1f}% without a warning")
random.seed(1)
for name, items in sorted(hits.items(), key=lambda x: (x[0].startswith("ok"), -len(x[1]))):
    if only and not any(only in i for i in items):
        continue
    print(f"\n{len(items):5}  {name}")
    for i in items if only else random.sample(items, min(4, len(items))):
        print("        ", i[:230])
