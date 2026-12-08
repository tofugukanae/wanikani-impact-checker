# wanikani-impact-checker

Two tools for WaniKani editors:

- **Impact checker**: upload a level-movement CSV and see which context
  sentences, collocations and mnemonics are affected.
- **Sentence checker**: paste Japanese text and see which WaniKani items it
  uses, and which words are not on WaniKani. It uses Sudachi to split words.

## WaniKani data

The app does not call WaniKani itself. It reads `subjects.json.gz`, a file
that the Content Ticket Helper (Cloudflare Worker) makes from WaniKani's
`/offline` items after every hourly sync. The data is kept in memory.

- The app loads the file when it starts, and checks for a newer one at most
  once an hour (only downloads it if it changed).
- "Reload WaniKani data" on the dashboard loads it now.
- The last download is also saved in `data/subjects.json.gz`, so a restart
  works even if the Worker can't be reached.

Set ONE of these in `.env`:

```
# A file on your computer (for testing):
WK_DATA_FILE=/path/to/subjects.json.gz

# Or download it from the Worker:
WK_DATA_URL=https://<your-worker>/admin/subjects-file
WK_DATA_TOKEN=<the secret>
```

Other settings: `APP_PASSWORD` (login) and `SECRET_KEY` (login cookies).

## Run on your computer

```bash
python3 -m venv venv
./venv/bin/pip install -r requirements.txt
./venv/bin/uvicorn main:app --reload
```

Then open http://localhost:8000
