"""Which guideline pages changed after the rule checks were last compared with them?

    NOTION_TOKEN=… ./venv/bin/python tools/guideline_changes.py

The Content Checker shows the same list (it looks once a day). After the rules
are updated, change the time in RULES_FROM (guidelines.py).
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import guidelines  # noqa: E402

changes = guidelines.find_changes()
for page in changes:
    print("CHANGED", page["title"], "- edited", page["edited"][:16].replace("T", " "),
          "- rules from", guidelines.RULES_FROM[page["name"]][:16].replace("T", " "))
    for request in page["requests"]:
        print("   -", request["summary"], request["url"])
if not changes:
    print("No guideline changed after the rules were last updated.")
