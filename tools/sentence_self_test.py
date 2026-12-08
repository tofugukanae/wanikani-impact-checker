"""Scores the Sentence checker on WaniKani's own context sentences.

Every context sentence of a vocabulary item should find that item (or show it
as a part of a longer word). Run after changing sentence_check.py:

    ./venv/bin/python tools/sentence_self_test.py

It prints the score and saves the missed sentences to data/self_test_misses.json.
Score on 2026-12-08 (16,874 sentences): 98.77% found (old matching: 95.68%).
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main  # noqa: E402
import wk_data  # noqa: E402

data = wk_data.store()
total = found = 0
misses = []
start = time.perf_counter()
for subject in data.of_type("vocabulary", "kana_vocabulary"):
    for sentence in main.extract_context_sentences(subject):
        result = main.analyze_new_content_text(sentence["ja"])
        if not result:
            continue
        ids = {s.subject_id for s in result["vocabulary_items"]}
        ids |= {p.subject_id for parts in result["parts"].values() for p in parts}
        total += 1
        if subject.subject_id in ids:
            found += 1
        else:
            misses.append({"word": subject.characters, "sentence": sentence["ja"]})

print(f"{total} sentences: own word found in {100 * found / total:.2f}% ({total - found} missed), "
      f"{(time.perf_counter() - start) / total * 1000:.1f} ms per sentence")
os.makedirs("data", exist_ok=True)
with open("data/self_test_misses.json", "w", encoding="utf-8") as f:
    json.dump(misses, f, ensure_ascii=False, indent=1)
