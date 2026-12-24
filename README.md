# wanikani-impact-checker

Two tools for WaniKani editors:

- **Impact checker**: choose a movement plan and see which context
  sentences, collocations and mnemonics are affected. The plan comes from
  either a **Project in Notion's "Add + Move + Hide"** (type its name; read
  only, needs `NOTION_TOKEN`) or an uploaded CSV. The page shows which one
  is in use. From Notion it uses Additions and Movements that have a
  新-Level and aren't done yet.
- **Content Checker** (one tab): search a subject (characters, meaning,
  WaniKani link or ID), then pick a content type:
  - Meaning / Reading (mnemonic + hint): loads the current text, shown as
    colored code (or as tags). Edit it, paste from Notion, "Copy for Notion"
    (colors stay), and "Check": Japanese that isn't taught before the subject
    (a later level, later in the lesson order, or kanji words not on WaniKani;
    kana words are fine), and the rules from the Mnemonics and Style guidelines (mnemonic_rules.py):
    highlighted meanings, radical order, meaning before the reading keyword,
    reading in brackets, highlights used twice, highlight types that do not belong in the text, no highlights in
    hints, straight quotes, the wave dash 〜 (not ～ or ~), links…
    The General Style Guidelines are checked too (style_rules.py), also in
    sentences, collocations and their translations: spelling list, a.m./p.m.,
    ordinals and numbers, spaces, ellipses, emoji, ワニカニ/トーフグ in Japanese…
    The flagged parts are underlined in the text (⚠ amber line, ℹ blue dots); point at one to
    see the message. The underlines are not part of the text and are never copied.
    ⚠ = please look, ℹ = good to know. After changing a rule, run
    `./venv/bin/python tools/mnemonic_rules_report.py` to try it on all items.
  - Context sentences / Collocations: draft fields filled with the current
    text. Edit, add, remove or reorder (↑ ↓) rows, then Check. Collocations:
    words not taught before the subject are marked. Sentences: words taught after the
    subject's level are marked (sentences with later words should be placed
    last; it's only a warning), and a warning shows if the subject itself
    isn't found. "Copy for Notion" copies them as a table. For
    sentences, a column on the right lists the vocab and kanji used with
    their levels, and the words not on WaniKani; it is copied too.
    The rules from the Context Sentences and Common Word Combinations guidelines
    are checked too (context_rules.py): simple form and order of the sentences,
    visible meanings in the translation, "/", commas, numbers, dates, "to …"…
    To try them on all items: `./venv/bin/python tools/context_rules_report.py`.
  - Sound keywords (needs `NOTION_TOKEN`): Check on a reading mnemonic also
    compares the highlighted keywords with the WK Sound Keywords and WK Reading
    Sounds databases (sound_keywords.py, read again every hour): is it the usual
    keyword for this sound? Mostly ℹ, because another keyword can be fine. A
    gray list shows each keyword with its note, to compare the sense.
    To try it on all items: `./venv/bin/python tools/sound_keywords_report.py`.
  - "🤖 AI check" (needs `ANTHROPIC_API_KEY` and `NOTION_TOKEN`): looks at what
    rules can't judge, such as tone, clear stories and natural translations
    (ai_check.py). It only suggests. It runs only when the button is pressed,
    because each check costs money.
  - Free text: the old Sentence checker. Paste Japanese text and see which
    WaniKani items it uses, and which words are not on WaniKani. It uses
    Sudachi to split words.
  - Ticket (optional, needs `NOTION_TOKEN`): paste a Content Hub ticket link
    and choose one of its subjects. "Fill from ticket" loads a draft version
    (NEW, NEW 2, #2, "Draft 2"… — every column or row that is not CURRENT) into the fields, or the ticket's NEW sentences and
    collocations into the draft rows. "Check against meanings" picks which
    meaning list (current WaniKani, or a ticket version) the Check uses: the
    highlighted meanings in mnemonics must be visible meanings in that list
    (allowed meanings can be mentioned, not highlighted), and the primary
    meaning must be highlighted. Read only (notion_ticket.py).

## When a guideline changes

- The AI check reads the guideline pages in Notion itself (guidelines.py), so a
  change reaches it within an hour.
- The rule checks are code (mnemonic_rules.py, style_rules.py, context_rules.py),
  so somebody has to change them. Once a day the app looks for guideline pages
  edited since the rules were last compared with them, and shows them at the top
  of the Content Checker, with the "Solved" entries from "Documentation: Change
  Requests" that say what changed. The same list in the terminal (it needs
  `NOTION_TOKEN`):

```bash
./venv/bin/python tools/guideline_changes.py
```

After updating the rules, change the date in `RULES_FROM` in guidelines.py.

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
WK_DATA_URL=https://<your-worker>/checker/subjects-file
WK_DATA_TOKEN=<CHECKER_SECRET>
```

Other settings: `APP_PASSWORD` (login) and `SECRET_KEY` (login cookies).

## Word log (information for new additions)

Words the Sentence checker finds that WaniKani doesn't teach are saved in the
Content Ticket Helper's database, with a count and one example sentence
(`word_log.py`). Groups:

- `grammar` (ある, なる, こと, ため…) and `name` (コウイチ, トーフグ…): hidden on the page
- `kana` (たくさん, すごい…), `kanji_word` (薔薇…), `kanji` (one kanji): shown

Only editors' checks are logged, not tests. Settings in `.env` (if they are
missing, nothing is sent):

```
CHECKER_WORDS_URL=https://<your-worker>/checker/words
CHECKER_SECRET=<the secret>
```

## How the Sentence checker finds words

See the top of `sentence_check.py`. In short:

- Words are only found where Sudachi says a word starts and ends, so 行 is
  not found inside 行った, and 五 is not listed again inside 五日.
- Conjugated words are found by their dictionary form (行った → 行く).
- "Can do" verbs count as their normal verb (話せる → 話す, 引っ越せる → 引っ越す).
- Noun + する (寝坊して → 寝坊する), affixes (十人 → 〜人, パン屋 → 〜屋) and
  kana vocabulary (この, ちょっと) are found too.
- WaniKani words inside a longer word are shown next to it:
  `道に迷う (29) ← 道 (8), 迷う (27)`.

To check the matching after a change, run the self-test (every WaniKani
context sentence should find its own word):

```bash
./venv/bin/python tools/sentence_self_test.py
```

## Run on your computer

```bash
python3 -m venv venv
./venv/bin/pip install -r requirements.txt
./venv/bin/uvicorn main:app --reload
```

Then open http://localhost:8000

## Docker (for Cloudflare Containers)

`Dockerfile` makes an image of this app (Python 3.12). It listens on port
8080. `GET /health` answers without a login, for the server's checks.
The settings above (`APP_PASSWORD`, `SECRET_KEY`, `WK_DATA_URL`,
`WK_DATA_TOKEN`, `CHECKER_WORDS_URL`, `CHECKER_SECRET`) are given as
environment variables, never put in the image. `.dockerignore` keeps `.env`,
`data/` and other files out of the image.

The app writes nothing important to disk: CSV exports are made in memory, and
the WaniKani data is downloaded again when the app starts.

If you have Docker on your computer:

```bash
docker build -t sentence-checker .
```

```bash
docker run --rm -p 8080:8080 --env-file .env sentence-checker
```

## On Cloudflare (Worker + Container)

The `cloudflare/` folder is a small Worker, `wk-content-checker`. It sends
every request to ONE container that runs the Docker image above:

- `basic` instance (1 GiB memory; the app needs about 350 MB), at most 1.
- It starts on the first request (a few seconds) and sleeps after 30 minutes
  with no requests, so it only costs money while editors use it.
- The data address (`WK_DATA_URL`) and word-log address are in
  `cloudflare/wrangler.jsonc`. The secrets are set once:

```bash
cd cloudflare && npm install
```

```bash
npx wrangler secret put APP_PASSWORD
```

```bash
npx wrangler secret put SECRET_KEY
```

```bash
npx wrangler secret put CHECKER_SECRET
```

(`CHECKER_SECRET` is the same one the Content Ticket Helper uses.)

Optional: `NOTION_TOKEN` (tickets, plans, sound keywords, guidelines) and
`ANTHROPIC_API_KEY` (the AI check). Without them, those parts are hidden or skipped.

Deploying builds the Docker image, so it needs Docker. We deploy from
GitHub Actions instead (see below), so you don't need Docker on your computer.
Containers need the Workers Paid plan.

### Deploying with GitHub Actions

`.github/workflows/deploy.yml`:

- **Every push:** GitHub builds the Docker image and checks that the app
  starts (`/health`). Nothing is deployed.
- **Deploy:** GitHub → Actions → "Deploy to Cloudflare" → "Run workflow".
  (The button appears after this file is on the `main` branch.)

First time only, add two repository secrets in GitHub (Settings → Secrets and
variables → Actions):

- `CLOUDFLARE_API_TOKEN`: a Cloudflare API token that can edit Workers and
  Containers.
- `CLOUDFLARE_ACCOUNT_ID`: the Cloudflare account ID.
