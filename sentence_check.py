"""Finds the WaniKani vocabulary and kanji used in a Japanese text.

Used by the Sentence checker. (The impact checker has its own matching in
main.py and is not changed by this file.)

How it works:
1. Sudachi splits the text into words twice: in small pieces (mode A, e.g.
   東京 / 都庁) and in long pieces (mode C, e.g. 東京都庁).
2. We collect possible matches:
   - "exact": a WaniKani word written exactly like that in the text, but only
     if it starts and ends where a Sudachi word starts/ends. So 行 is not
     found inside 行った, and 五 is not found inside 五日.
   - "dictionary form": a conjugated word, e.g. 行った → 行く, 食べられない → 食べる.
     A "can do" verb counts as its normal verb: 話せる → 話す, 引っ越せる → 引っ越す.
   - "suru verb": a noun + する, e.g. 寝坊して → 寝坊する.
   - "affix": WaniKani words like 〜人, 〜屋, 各〜, used with another word,
     e.g. 十人, パン屋, 各国.
   Kana-only vocabulary (この, する, ない…) is only matched as a whole word, and
   never as grammar (e.g. the ない in 食べない is not the word ない).
3. The longest matches win; parts inside an already-found word are not
   listed again. If two words cover exactly the same text, a conjugated
   word (verb/adjective) prefers the dictionary form: 行きました → 行く, not 行き.
4. Kanji that are not inside a found word are listed as kanji.
5. Words that are not on WaniKani are listed separately.
"""

import re

from sudachipy import tokenizer as sudachi_tokenizer

MODE_A = sudachi_tokenizer.Tokenizer.SplitMode.A
MODE_C = sudachi_tokenizer.Tokenizer.SplitMode.C

GRAMMAR_POS = {"助詞", "助動詞", "補助記号", "空白", "記号"}
CONJUGATING_POS = {"動詞", "形容詞", "助動詞"}
NUMERAL = re.compile(r"^[0-9０-９〇一二三四五六七八九十百千万億何数]+")

# Higher = preferred when two matches cover exactly the same text.
# An affix (〜人 in 十人) is more specific than the plain word (人), so it wins.
# The exact spelling (早く) beats the dictionary form (早い) on the same text;
# the dictionary form is then shown as a part.
METHOD_RANK = {"affix": 5, "exact": 4, "dictionary_form": 3, "suru_verb": 2}


def is_kanji(character):
    code = ord(character)
    return 0x3400 <= code <= 0x4DBF or 0x4E00 <= code <= 0x9FFF or 0xF900 <= code <= 0xFAFF


def is_kana_only(text):
    return bool(text) and all(
        "぀" <= ch <= "ヿ" or ch == "ー" for ch in text
    )


class Token:
    __slots__ = ("surface", "dictionary_form", "pos", "begin", "end", "base_verb")

    def __init__(self, morpheme):
        self.surface = morpheme.surface()
        self.dictionary_form = morpheme.dictionary_form()
        self.pos = morpheme.part_of_speech()
        self.begin = morpheme.begin()
        self.end = morpheme.end()
        self.base_verb = potential_base(self.dictionary_form, morpheme.normalized_form(), self.pos)


def potential_base(dictionary_form, normalized_form, pos):
    """The normal verb of a "can do" (potential) verb: 話せる → 話す, 泳げる → 泳ぐ.

    Sudachi keeps 話せる as its own word; its normalized form is 話す. We only
    use the normalized form for this pattern (same start, せる → す), because
    for other words it can change the spelling (ここ → 此処).
    """
    if pos[0] != "動詞" or not pos[4].startswith("下一段") or normalized_form == dictionary_form:
        return None
    if len(dictionary_form) >= 3 and dictionary_form.endswith("る") and normalized_form[:-1] == dictionary_form[:-2]:
        return normalized_form
    return None


def tokenize(tokenizer, text, mode):
    return [Token(m) for m in tokenizer.tokenize(text, mode)]


def word_boundaries(tokens_a, tokens_c):
    boundaries = set()
    for token in tokens_a + tokens_c:
        boundaries.add(token.begin)
        boundaries.add(token.end)
        # Numbers (五億, 十人): allow a break after every number character.
        numeral = NUMERAL.match(token.surface)
        if numeral:
            for offset in range(1, numeral.end() + 1):
                boundaries.add(token.begin + offset)
    return boundaries


def find_all(text, needle):
    start = 0
    while needle:
        index = text.find(needle, start)
        if index == -1:
            return
        yield index, index + len(needle)
        start = index + 1


class VocabularyIndex:
    """WaniKani vocabulary, prepared once per data load."""

    def __init__(self, vocabulary_subjects):
        self.by_characters = {}
        self.suffixes = {}  # 〜人 → "人"
        self.prefixes = {}  # 各〜 → "各"
        for subject in vocabulary_subjects:
            characters = subject.characters or ""
            if not characters:
                continue
            if characters.startswith("〜") and len(characters) > 1:
                self.suffixes.setdefault(characters[1:], []).append(subject)
            elif characters.endswith("〜") and len(characters) > 1:
                self.prefixes.setdefault(characters[:-1], []).append(subject)
            else:
                self.by_characters.setdefault(characters, []).append(subject)
        # Longest first, so we can stop early on short texts.
        self.exact_keys = sorted(self.by_characters, key=len, reverse=True)

    def words(self, characters):
        return self.by_characters.get(characters, [])


class Match:
    __slots__ = ("subject", "begin", "end", "method", "conjugating", "also", "crosses")

    def __init__(self, subject, begin, end, method, conjugating=False, also=()):
        self.subject = subject
        self.begin = begin
        self.end = end
        self.method = method
        self.conjugating = conjugating
        self.also = also  # other WaniKani words this match also uses (集中する → 集中)
        self.crosses = False

    @property
    def length(self):
        return self.end - self.begin


def collect_matches(text, index, tokens_a, tokens_c, boundaries):
    matches = []
    token_at = {}  # (begin, end) → token
    for token in tokens_a + tokens_c:
        token_at.setdefault((token.begin, token.end), token)

    # 1. Exact spelling, at word boundaries only — or inside a compound noun
    #    (右 in 右下, 星 in 星空), but never inside a verb or adjective (行 in 行った).
    for characters in index.exact_keys:
        if len(characters) > len(text) or characters not in text:
            continue
        for begin, end in find_all(text, characters):
            if begin not in boundaries or end not in boundaries:
                if is_kana_only(characters) or not inside_nouns(begin, end, tokens_a):
                    continue
            token = token_at.get((begin, end))
            if is_kana_only(characters):
                # Kana words: only a whole word that is not grammar (ない in 食べない is grammar).
                if not token or token.pos[0] in GRAMMAR_POS:
                    continue
            conjugating = bool(token and token.pos[0] in CONJUGATING_POS)
            if conjugating and followed_by_grammar(end, tokens_a):
                continue  # 行き in 行きました is the verb 行く, not the word 行き
            for subject in index.words(characters):
                matches.append(Match(subject, begin, end, "exact", conjugating))

    # 2. Dictionary form of conjugated words (行っ → 行く).
    for token in tokens_a + tokens_c:
        if token.pos[0] in GRAMMAR_POS:
            continue
        conjugating = token.pos[0] in CONJUGATING_POS
        # A conjugated verb is only its dictionary form (行き in 行きました is 行く, not the noun 行き).
        forms = {token.dictionary_form} if conjugating else {token.dictionary_form, token.surface}
        if token.base_verb:
            forms.add(token.base_verb)  # 引っ越せる → 引っ越す
        for form in forms:
            for subject in index.words(form):
                matches.append(Match(subject, token.begin, token.end, "dictionary_form", conjugating))

    # 3. Noun + する (寝坊して).
    #    - If WaniKani teaches 寝坊する, that is the best match (寝坊 is shown as a part).
    #    - If not, a noun with the "verbal noun" word type covers the する too
    #      (寝坊して → 寝坊), so する is not listed as a separate word.
    for tokens in (tokens_a, tokens_c):
        for current, following in zip(tokens, tokens[1:]):
            if current.pos[0] == "名詞" and following.dictionary_form == "する" and following.begin == current.end:
                suru_words = index.words(current.surface + "する")
                for subject in suru_words:
                    matches.append(Match(subject, current.begin, following.end, "suru_verb", True, tuple(index.words(current.surface))))
                if not suru_words:
                    for subject in index.words(current.surface):
                        if "verbal noun" in (subject.payload["data"].get("parts_of_speech") or []):
                            matches.append(Match(subject, current.begin, following.end, "suru_verb", True))

    #    The other way: the noun alone (運転が上手) when WaniKani teaches only the
    #    する verb (運転する, no 運転) counts as that verb.
    for token in tokens_a + tokens_c:
        if token.pos[0] == "名詞" and not index.words(token.surface):
            for subject in index.words(token.surface + "する"):
                matches.append(Match(subject, token.begin, token.end, "dictionary_form"))

    # 4. Affixes: 〜人 right after a noun or number (十人, 日本人, パン屋),
    #    各〜 right before a noun (各国). Not after その etc. (その人 is just 人).
    def noun_ending_at(position):
        return any(t.end == position and t.pos[0] in ("名詞", "接頭辞") for t in tokens_a) or (
            position > 0 and NUMERAL.match(text[position - 1])
        )

    def noun_starting_at(position):
        return any(t.begin == position and t.pos[0] == "名詞" for t in tokens_a)

    for suffix, subjects in index.suffixes.items():
        for begin, end in find_all(text, suffix):
            if begin in boundaries and end in boundaries and noun_ending_at(begin):
                for subject in subjects:
                    matches.append(Match(subject, begin, end, "affix"))
    for prefix, subjects in index.prefixes.items():
        for begin, end in find_all(text, prefix):
            if begin in boundaries and end in boundaries and noun_starting_at(end):
                for subject in subjects:
                    matches.append(Match(subject, begin, end, "affix"))
    word_spans = {(m.begin, m.end) for m in matches if m.method in ("exact", "dictionary_form")}
    for match in matches:
        match.crosses = crosses_a_wanikani_word(match.begin, match.end, tokens_c, word_spans)
    return matches


def followed_by_grammar(position, tokens_a):
    """True if a helper verb or a joining particle comes right after (まし, た, て)."""
    for token in tokens_a:
        if token.begin == position:
            return token.pos[0] == "助動詞" or (token.pos[0] == "助詞" and token.pos[1] == "接続助詞")
    return False


NOUN_LIKE_POS = {"名詞", "接頭辞", "接尾辞", "形状詞", "副詞"}


def inside_nouns(begin, end, tokens_a):
    """True if this text is inside ONE small noun-like Sudachi word (右 in 右下)."""
    return any(t.begin <= begin and end <= t.end and t.pos[0] in NOUN_LIKE_POS for t in tokens_a)


def crosses_a_wanikani_word(begin, end, tokens_c, word_spans):
    """True if this text cuts through a long Sudachi word that is itself a
    WaniKani word (千円 in 四千|円, 行列 in 夜行|列車, 寝坊する in 朝寝坊|する).
    Cutting a word that WaniKani doesn't have is allowed (運転手 in 運転|手付き)."""
    return any(
        ((t.begin < begin < t.end and end > t.end) or (t.begin < end < t.end and begin < t.begin))
        and (t.begin, t.end) in word_spans
        for t in tokens_c
    )


def choose_matches(matches):
    """Longest first; no overlaps. Same text: the best method wins
    (conjugated words prefer the dictionary form)."""

    def preference(match):
        return (match.length, METHOD_RANK[match.method])

    chosen = []
    taken_spans = []
    for match in sorted(matches, key=preference, reverse=True):
        if match.crosses:
            continue
        span = (match.begin, match.end)
        same_span = [c for c in chosen if (c.begin, c.end) == span]
        if same_span:
            # Several WaniKani words with the same spelling and method (e.g. two
            # subjects for one word): keep them all. Lower-ranked methods lose.
            if all(preference(c) == preference(match) for c in same_span) and all(
                c.subject.subject_id != match.subject.subject_id for c in same_span
            ):
                chosen.append(match)
            continue
        if any(match.begin < b and a < match.end for a, b in taken_spans):
            continue
        chosen.append(match)
        taken_spans.append(span)
    return chosen, taken_spans


def is_content_token(token):
    if not any(is_kanji(ch) or "぀" <= ch <= "ヿ" for ch in token.surface):
        return False
    if token.pos[0] in GRAMMAR_POS:
        return False
    if len(token.surface) == 1 and "ぁ" <= token.surface <= "ん":
        return False
    return True


def covered(begin, end, spans):
    return all(any(a <= position < b for a, b in spans) for position in range(begin, end))


# Words that are not WaniKani vocabulary are sorted into groups. "grammar" and
# "name" are hidden on the page; all groups are saved in the word log (word_log.py).
FORMAL_NOUNS = {"こと", "もの", "ため", "ところ", "わけ", "はず", "つもり", "よう", "ほう", "うち", "まま", "とき", "ほど"}
TEAM_NAMES = {"トーフグ", "ワニカニ", "コウイチ", "ビエト", "カナエ", "クラブツリー"}  # names in WaniKani's own sentences
HIDDEN_GROUPS = {"grammar", "name"}


def word_group(display, token):
    if token.pos[1] == "固有名詞" or display in TEAM_NAMES or token.surface in TEAM_NAMES:
        return "name"
    if is_kana_only(display):
        if token.pos[1] in ("非自立可能", "助動詞語幹") or token.pos[0] == "接尾辞" or display in FORMAL_NOUNS:
            return "grammar"
        return "kana"
    return "kanji_word"


def not_on_wanikani_words(tokens_a, tokens_c, taken_spans, wk_words):
    """Content words that are not WaniKani vocabulary.

    A long word (東京都庁) that is partly covered by WaniKani words is checked
    in its small pieces instead (東京 + 都庁 → only 都庁 is listed).
    """
    found = {}

    def consider(token):
        if not is_content_token(token):
            return
        if token.surface in wk_words or token.dictionary_form in wk_words or token.base_verb in wk_words:
            return
        display = token.dictionary_form if token.dictionary_form not in ("", "*") else token.surface
        entry = found.setdefault(display, {"characters": display, "group": word_group(display, token), "begin": token.begin, "spans": []})
        entry["spans"].append([token.begin, token.end])

    for token in tokens_c:
        if covered(token.begin, token.end, taken_spans):
            continue
        partly = any(token.begin < b and a < token.end for a, b in taken_spans)
        if not partly:
            consider(token)
            continue
        for small in tokens_a:
            if token.begin <= small.begin and small.end <= token.end and not covered(small.begin, small.end, taken_spans):
                consider(small)
    return found


def check_text(text, tokenizer, vocabulary_subjects, kanji_subjects, index=None):
    """Returns (vocabulary found, kanji found, words not on WK (shown),
    kanji not on WK, parts: {vocabulary subject id: [WaniKani words inside it]},
    words not on WK that are hidden (grammar, names),
    positions: {subject id: [[begin, end], …]} for the found vocabulary and kanji).
    Each not-on-WK entry: {"characters", "group", "begin" (position in text), "spans"}."""
    index = index or VocabularyIndex(vocabulary_subjects)
    tokens_a = tokenize(tokenizer, text, MODE_A)
    tokens_c = tokenize(tokenizer, text, MODE_C)
    boundaries = word_boundaries(tokens_a, tokens_c)

    candidates = collect_matches(text, index, tokens_a, tokens_c, boundaries)
    chosen, taken_spans = choose_matches(candidates)
    vocabulary, positions = {}, {}
    for match in chosen:
        vocabulary.setdefault(match.subject.subject_id, match.subject)
        positions.setdefault(match.subject.subject_id, []).append([match.begin, match.end])

    # Parts: WaniKani words inside a found word (道に迷う → 道, 迷う; 集中する → 集中).
    # They are shown next to the word, not as separate words.
    parts = {}
    for match in chosen:
        if match.method == "suru_verb":
            inside = list(match.also)  # 寝坊する ← 寝坊 (する itself is not listed)
        else:
            inside = [
                c.subject
                for c in candidates
                if c.method == "dictionary_form" and match.begin <= c.begin and c.end <= match.end
            ]
        for subject in inside:
            if subject.subject_id != match.subject.subject_id and subject.subject_id not in vocabulary:
                listed = parts.setdefault(match.subject.subject_id, [])
                if all(p.subject_id != subject.subject_id for p in listed):
                    listed.append(subject)

    kanji_by_character = {s.characters: s for s in kanji_subjects if s.characters}
    kanji, kanji_not_on_wk = {}, {}
    for position, character in enumerate(text):
        if not is_kanji(character) or covered(position, position + 1, taken_spans):
            continue
        subject = kanji_by_character.get(character)
        if subject:
            kanji[subject.subject_id] = subject
            positions.setdefault(subject.subject_id, []).append([position, position + 1])
        else:
            entry = kanji_not_on_wk.setdefault(character, {"characters": character, "group": "kanji", "begin": position, "spans": []})
            entry["spans"].append([position, position + 1])

    wk_words = set(index.by_characters)
    not_on_wk = not_on_wanikani_words(tokens_a, tokens_c, taken_spans, wk_words)
    # A kanji that is not on WaniKani is listed as a kanji, not again as a word.
    words = [w for key, w in not_on_wk.items() if key not in kanji_not_on_wk]
    shown = [w for w in words if w["group"] not in HIDDEN_GROUPS]
    hidden = [w for w in words if w["group"] in HIDDEN_GROUPS]
    return (
        list(vocabulary.values()),
        list(kanji.values()),
        shown,
        list(kanji_not_on_wk.values()),
        parts,
        hidden,
        positions,
    )
