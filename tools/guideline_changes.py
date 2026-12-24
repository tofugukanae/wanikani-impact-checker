"""Which guideline pages changed after the rule checks were last compared with them?

    NOTION_TOKEN=… ./venv/bin/python tools/guideline_changes.py

After the rules are updated, change the time in RULES_FROM (guidelines.py).
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import guidelines  # noqa: E402

for name, (_, title) in guidelines.PAGES.items():
    edited = guidelines.last_edited(name)
    changed = edited[:16] > guidelines.RULES_FROM[name][:16]
    print("CHANGED  " if changed else "same     ", title, "- edited", edited[:16].replace("T", " "),
          "- rules from", guidelines.RULES_FROM[name][:16].replace("T", " "))
