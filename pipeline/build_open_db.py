#!/usr/bin/env python3
"""
Builds Ponte's open-data dictionary (open.db) from freely licensed sources:

  * Italian entries of English Wiktionary, as extracted by wiktextract (kaikki.org)  — CC BY-SA 4.0
  * Italian translations listed on English Wiktionary's English entries (for English → Italian lookups)
  * Italian–English sentence pairs from Tatoeba                                       — CC BY 2.0 FR

The output uses the content schema the app reads (ContentSchema in Ponte's vlimport, format "wikt1"); entry bodies
and conjugations are JSON matching OpenModels.kt. Inputs are streamed, so the 3+ GB English dump never hits the disk.

    python3 build_open_db.py --italian it.jsonl[.gz] [--english en.jsonl[.gz] | -] [--tatoeba DIR] --out open.db

Standard library only.
"""
import argparse
import bz2
import collections
import gzip
import io
import json
import os
import re
import sqlite3
import sys
import tarfile
import time
import unicodedata

# ---------------------------------------------------------------- helpers

def open_text(path):
    if path == "-":
        return io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8")
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8")
    if path.endswith(".bz2"):
        return bz2.open(path, "rt", encoding="utf-8")
    return open(path, encoding="utf-8")


def fold(s):
    """Same key as fold() in Ponte's vlimport (ContentFormat.kt): lowercase, no accents, letters and digits only."""
    s = unicodedata.normalize("NFD", s.lower())
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    return re.sub(r"[^a-z0-9]+", "", s)


def plain(form):
    """Wiktionary conjugation tables show stress accents (dàvo); the link target holds the real spelling (davo)."""
    links = form.get("links") or []
    if links and len(links[0]) > 1 and links[0][1]:
        return links[0][1].split("#")[0]
    return form["form"]


POS_LABEL = {
    "noun": "noun", "verb": "verb", "adj": "adjective", "adv": "adverb", "pron": "pronoun", "prep": "preposition",
    "conj": "conjunction", "intj": "interjection", "name": "proper noun", "phrase": "phrase", "prefix": "prefix",
    "suffix": "suffix", "article": "article", "det": "determiner", "num": "numeral", "contraction": "contraction",
    "particle": "particle", "prep_phrase": "prepositional phrase", "adv_phrase": "adverbial phrase", "proverb": "proverb",
}
SKIP_POS = {"character", "symbol", "punct", "romanization"}

GENDER = {"m": "m", "f": "f", "mf": "m/f", "mfbysense": "m/f", "mfequiv": "m/f", "m-p": "mp", "f-p": "fp", "mf-p": "m/f"}

# Sense tags that only describe inflection (shown elsewhere) or extraction internals; everything else is a label.
HIDDEN_TAGS = {
    "form-of", "alt-of", "masculine", "feminine", "singular", "plural", "first-person", "second-person", "third-person",
    "present", "past", "imperfect", "future", "historic", "indicative", "subjunctive", "conditional", "imperative",
    "participle", "gerund", "infinitive", "by-personal-gender", "morpheme", "error-lua-exec", "also", "usually",
    "countable", "lowercase", "uppercase", "letter", "compound-of", "table-tags", "canonical", "in-plural", "broadly",
    "relational", "error-unknown-tag", "no-gloss",
}
FORM_TAGS_SHOWN = {"plural", "feminine", "masculine", "singular", "superlative", "comparative", "apocopic", "elided"}

PRONOUNS = {
    ("first-person", "singular"): (0, "io"), ("second-person", "singular"): (1, "tu"), ("third-person", "singular"): (2, "lui/lei"),
    ("first-person", "plural"): (3, "noi"), ("second-person", "plural"): (4, "voi"), ("third-person", "plural"): (5, "loro"),
}

# (mood, tense name, required tags) — names match VidaLingua's so the app can merge the two sources.
SIMPLE = [
    ("Indicativo", "Presente", {"indicative", "present"}),
    ("Indicativo", "Imperfetto", {"indicative", "imperfect"}),
    ("Indicativo", "Futuro", {"indicative", "future"}),
    ("Indicativo", "Passato remoto", {"indicative", "historic", "past"}),
    ("Congiuntivo", "Presente", {"subjunctive", "present"}),
    ("Congiuntivo", "Imperfetto", {"subjunctive", "imperfect"}),
    ("Condizionale", "Presente", {"conditional"}),
    ("Imperativo", "Imperativo", {"imperative"}),
]
NON_FINITE = [("Infinito", {"infinitive"}), ("Gerundio", {"gerund"}), ("Participio presente", {"participle", "present"}),
              ("Participio passato", {"participle", "past"})]

AUX = {
    "avere": {
        "Indicativo/Presente": ["ho", "hai", "ha", "abbiamo", "avete", "hanno"],
        "Indicativo/Imperfetto": ["avevo", "avevi", "aveva", "avevamo", "avevate", "avevano"],
        "Indicativo/Futuro": ["avrò", "avrai", "avrà", "avremo", "avrete", "avranno"],
        "Indicativo/Passato remoto": ["ebbi", "avesti", "ebbe", "avemmo", "aveste", "ebbero"],
        "Congiuntivo/Presente": ["abbia", "abbia", "abbia", "abbiamo", "abbiate", "abbiano"],
        "Congiuntivo/Imperfetto": ["avessi", "avessi", "avesse", "avessimo", "aveste", "avessero"],
        "Condizionale/Presente": ["avrei", "avresti", "avrebbe", "avremmo", "avreste", "avrebbero"],
    },
    "essere": {
        "Indicativo/Presente": ["sono", "sei", "è", "siamo", "siete", "sono"],
        "Indicativo/Imperfetto": ["ero", "eri", "era", "eravamo", "eravate", "erano"],
        "Indicativo/Futuro": ["sarò", "sarai", "sarà", "saremo", "sarete", "saranno"],
        "Indicativo/Passato remoto": ["fui", "fosti", "fu", "fummo", "foste", "furono"],
        "Congiuntivo/Presente": ["sia", "sia", "sia", "siamo", "siate", "siano"],
        "Congiuntivo/Imperfetto": ["fossi", "fossi", "fosse", "fossimo", "foste", "fossero"],
        "Condizionale/Presente": ["sarei", "saresti", "sarebbe", "saremmo", "sareste", "sarebbero"],
    },
}
COMPOUND = [  # (mood, name, auxiliary tense)
    ("Indicativo", "Passato prossimo", "Indicativo/Presente"),
    ("Indicativo", "Trapassato prossimo", "Indicativo/Imperfetto"),
    ("Indicativo", "Futuro anteriore", "Indicativo/Futuro"),
    ("Indicativo", "Trapassato remoto", "Indicativo/Passato remoto"),
    ("Congiuntivo", "Passato prossimo", "Congiuntivo/Presente"),
    ("Congiuntivo", "Trapassato prossimo", "Congiuntivo/Imperfetto"),
    ("Condizionale", "Passato", "Condizionale/Presente"),
]
ORDER = ["Indicativo/Presente", "Indicativo/Imperfetto", "Indicativo/Futuro", "Indicativo/Passato remoto",
         "Indicativo/Passato prossimo", "Indicativo/Trapassato prossimo", "Indicativo/Futuro anteriore",
         "Indicativo/Trapassato remoto", "Congiuntivo/Presente", "Congiuntivo/Imperfetto", "Congiuntivo/Passato prossimo",
         "Congiuntivo/Trapassato prossimo", "Condizionale/Presente", "Condizionale/Passato", "Imperativo/Imperativo"]


# Conjugation variants learners don't need in the main table.
RARE_FORM_TAGS = {"archaic", "obsolete", "literary", "poetic", "dialectal", "rare", "regional", "dated", "uncommon",
                  "Tuscany", "Traditional", "Old-Italian", "Roman", "Southern-Italy", "Northern-Italy", "apocopic", "poetic"}


def conjugation(forms):
    conj = [f for f in forms if f.get("source") == "conjugation" and not RARE_FORM_TAGS & set(f.get("tags", []))]
    if not conj:
        return None
    table = {}
    for mood, name, need in SIMPLE:
        persons = [None] * 6
        for f in conj:
            tags = set(f.get("tags", []))
            if not need <= tags or (name != "Imperativo" and "imperative" in tags) or "negative" in tags:
                continue
            if mood == "Indicativo" and name == "Presente" and ("subjunctive" in tags or "conditional" in tags):
                continue
            for (p, n), (i, _) in PRONOUNS.items():
                if p in tags and n in tags:
                    persons[i] = (persons[i] or []) + [plain(f)]
        if any(persons):
            table[f"{mood}/{name}"] = persons
    non_finite = []
    for label, need in NON_FINITE:
        fs = [plain(f) for f in conj if need <= set(f.get("tags", [])) and not (label == "Participio passato" and "plural" in f.get("tags", []))]
        if fs:
            non_finite.append({"label": label, "forms": list(dict.fromkeys(fs))})
    aux_forms = list(dict.fromkeys(plain(f) for f in conj if "auxiliary" in f.get("tags", [])))
    participle = next((nf["forms"][0] for nf in non_finite if nf["label"] == "Participio passato"), None)
    if aux_forms and participle and aux_forms[0] in AUX:
        aux = aux_forms[0]
        plural = participle[:-1] + "i" if participle.endswith("o") else participle
        for mood, name, aux_tense in COMPOUND:
            table[f"{mood}/{name}"] = [[f"{a} {participle if (aux == 'avere' or i < 3) else plural}"] for i, a in enumerate(AUX[aux][aux_tense])]
    tenses = []
    for key in ORDER:
        if key not in table:
            continue
        mood, name = key.split("/")
        persons = []
        for i, forms_ in enumerate(table[key]):
            pron = PRONOUNS_BY_INDEX[i]
            if mood == "Imperativo":
                pron = ["", "tu", "Lei", "noi", "voi", "Loro"][i]
                if i == 0:
                    continue
            # Standard forms come first; untagged regional variants trail, so keep at most two (vado / vo).
            persons.append({"pronoun": pron, "forms": list(dict.fromkeys(forms_ or []))[:2]})
        tenses.append({"mood": mood, "name": name, "persons": persons})
    if not tenses and not non_finite:
        return None
    return {"auxiliary": " / ".join(aux_forms) or None, "tenses": tenses, "nonFinite": non_finite}


PRONOUNS_BY_INDEX = {i: p for (i, p) in PRONOUNS.values()}


def sense_tags(s):
    return [t.replace("-", " ") for t in s.get("tags", []) if t not in HIDDEN_TAGS and not t.startswith("error")]


def gloss(s):
    g = s.get("glosses") or s.get("raw_glosses") or []
    if not g:
        return ""
    return g[-1] if len(g) == 1 else f"{g[0].rstrip(':')} — {g[-1]}"


def ipa_of(d):
    for snd in d.get("sounds", []):
        if "ipa" in snd and not snd.get("tags"):
            return snd["ipa"]
    for snd in d.get("sounds", []):
        if "ipa" in snd:
            return snd["ipa"]
    return None


def gender_of(d):
    for h in d.get("head_templates", []):
        g = (h.get("args") or {}).get("1")
        if g in GENDER:
            return GENDER[g]
    return None


# ---------------------------------------------------------------- Italian entries

def italian_entries(path, stats):
    """Yields (headword, pos_json, conj_json_or_None, is_form_only)."""
    for line in open_text(path):
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if d.get("lang_code") != "it" or d.get("pos") in SKIP_POS:
            continue
        word = d.get("word", "").strip()
        if not word or len(word) > 80:
            continue
        stats["it_lines"] += 1
        senses, form_of = [], []
        for s in d.get("senses", []):
            tags = s.get("tags", [])
            if "form-of" in tags and s.get("form_of"):
                for fo in s["form_of"]:
                    desc = gloss(s)
                    desc = re.sub(r"\s+of\s+\S+.*$", "", desc).strip() or "form"
                    form_of.append({"lemma": fo["word"], "description": desc})
                continue
            if "no-gloss" in tags:
                continue
            g = gloss(s)
            if not g:
                continue
            ex = []
            for e in s.get("examples", []):
                if e.get("type") == "quotation" or len(ex) >= 3:
                    continue  # dated literary quotations; usage examples only
                t = e.get("text", "").strip()
                if t and len(t) < 300:
                    ex.append({"text": t, "translation": e.get("translation") or e.get("english")})
            sense = {
                "gloss": g,
                "tags": sense_tags(s),
                "topics": [t.replace("-", " ") for t in s.get("topics", [])][:3],
                "examples": ex,
                "synonyms": [x["word"] for x in s.get("synonyms", [])][:6],
            }
            senses.append({k: v for k, v in sense.items() if v})
        if not senses and not form_of:
            continue
        forms = []
        if d.get("pos") != "verb":
            for f in d.get("forms", []):
                tags = [t for t in f.get("tags", []) if t in FORM_TAGS_SHOWN]
                if tags and f.get("form") and f.get("source") != "conjugation" and f["form"] != word:
                    forms.append({"form": f["form"], "tags": tags})
        hy = d.get("hyphenations") or []
        pos = {
            "pos": POS_LABEL.get(d.get("pos"), d.get("pos", "")),
            "gender": gender_of(d),
            "ipa": ipa_of(d),
            "hyphenation": "‧".join(hy[0].get("parts", [])) if hy and len(hy[0].get("parts", [])) > 1 else None,
            "etymology": (d.get("etymology_text") or "")[:600] or None,
            "senses": senses,
            "forms": forms[:8],
            "formOf": form_of[:6],
        }
        conj = conjugation(d.get("forms", [])) if d.get("pos") == "verb" else None
        yield word, {k: v for k, v in pos.items() if v not in (None, [], "")}, conj, not senses


# ---------------------------------------------------------------- English → Italian

def english_entries(path, stats):
    """Italian translations on English Wiktionary entries: yields (headword, pos_json)."""
    for line in open_text(path):
        # Cheap pre-filter: most of the 3 GB has no Italian translation.
        if '"code": "it"' not in line and '"lang_code": "it"' not in line:
            continue
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if d.get("lang_code") != "en" or d.get("pos") in SKIP_POS:
            continue
        word = d.get("word", "").strip()
        by_sense = collections.OrderedDict()
        for t in d.get("translations", []) + [t for s in d.get("senses", []) for t in s.get("translations", [])]:
            if t.get("code") != "it" or not t.get("word"):
                continue
            tags = t.get("tags", [])
            g = next((GENDER[x] for x in ("m", "f") if x in tags), None) or (
                "m" if "masculine" in tags else "f" if "feminine" in tags else None)
            by_sense.setdefault(t.get("sense") or "", []).append(
                {"word": t["word"], "gender": g, "tags": [x for x in tags if x not in ("masculine", "feminine")]})
        if not by_sense:
            continue
        stats["en_lines"] += 1
        senses = [{"gloss": s, "translations": list({x["word"]: x for x in tr}.values())[:12]} for s, tr in by_sense.items()]
        pos = {"pos": POS_LABEL.get(d.get("pos"), d.get("pos", "")), "ipa": ipa_of(d), "senses": senses}
        yield word, {k: v for k, v in pos.items() if v not in (None, [], "")}


# ---------------------------------------------------------------- Tatoeba

def tatoeba_pairs(directory):
    """(italian, english) sentence pairs; expects ita_sentences.tsv.bz2, eng_sentences.tsv.bz2, links.tar.bz2."""
    def sentences(name):
        out = {}
        with bz2.open(os.path.join(directory, name), "rt", encoding="utf-8") as f:
            for line in f:
                parts = line.rstrip("\n").split("\t")
                if len(parts) >= 3:
                    out[parts[0]] = parts[2]
        return out
    ita, eng = sentences("ita_sentences.tsv.bz2"), sentences("eng_sentences.tsv.bz2")
    pairs = {}
    with tarfile.open(os.path.join(directory, "links.tar.bz2"), "r:bz2") as tar:
        member = next(m for m in tar.getmembers() if m.name.endswith(".csv"))
        for line in io.TextIOWrapper(tar.extractfile(member), encoding="utf-8"):
            a, _, b = line.rstrip("\n").partition("\t")
            if a in ita and b in eng and a not in pairs:
                pairs[a] = (ita[a], eng[b])
    return list(pairs.values())


def example_index(pairs, per_word=3):
    """Short sentences per lower-cased Italian token, shortest first."""
    idx = collections.defaultdict(list)
    for it, en in sorted(pairs, key=lambda p: len(p[0])):
        if len(it) > 90:
            continue
        for tok in set(re.findall(r"[a-zàèéìíòóùú]+", it.lower())):
            lst = idx[tok]
            if len(lst) < per_word:
                lst.append({"text": it, "translation": en, "source": "Tatoeba"})
    return idx


# ---------------------------------------------------------------- phrasebook

# VidaLingua's 20 phrasebook categories (id, English, Italian): the app merges these into the same categories by
# English name, so the names must match its own exactly.
PHRASE_CATEGORIES = [
    (1, "Greetings", "Saluti"), (2, "Conversation", "Conversazione"), (3, "Traveling", "In Viaggio"),
    (4, "Transportation", "Trasporto"), (5, "Asking Directions / Directions", "Chiedere Indicazioni / Indicazioni"),
    (6, "Accommodations", "Sistemazioni"), (7, "Communications", "Comunicazioni"), (8, "Eating Out / Dining", "Mangiare Fuori"),
    (9, "Going Out", "Uscire"), (10, "Sightseeing", "Visitare i luoghi"), (11, "Shopping", "Fare Acquisti"),
    (12, "Activities", "Attività"), (13, "Weather", "Il Tempo"), (14, "Money", "Denaro"), (15, "Making Friends", "Fare Amicizia"),
    (16, "Flirting", "Flirtare"), (17, "Useful Expressions / Useful", "Espressioni Utili / Utili"), (18, "Services", "Servizi"),
    (19, "Essentials", "Essenziali"), (20, "Emergencies", "Emergenze"),
]

# English patterns per category id, checked in this order (first match wins), so the specific situations claim a
# sentence before the general ones. Bare words that are often something else ("trains", "no", "open") are only
# used inside phrases.
PLACES = (r"station|hotel|museum|bathroom|toilet|restroom|bank|street|square|church|beach|airport|pharmacy|hospital|"
          r"restaurant|exit|entrance|bus stop|post office|cent(?:re|er)|market|supermarket|embassy|police station|taxi rank|"
          r"ticket office|nearest|cathedral|castle|park|harbou?r|port|platform")
PHRASE_KEYWORDS = [
    (20, r"^help\b|help me[!.]?$|help us[!.]?$|help!|somebody help|please help|i need help[!.]?$|can you help me\??$|"
         r"could you help me\??$|call the police|police|fire!|ambulance|emergency|"
         r"it hurts|does it hurt|i'm hurt|injured|bleeding|accident|stolen|thief|robbed|call a doctor|i'm sick|i am sick|"
         r"i feel sick|allergic|i've lost|i have lost"),
    (16, r"i love you|kiss me|kiss you|you're beautiful|you are beautiful|you're cute|you're handsome|i miss you|"
         r"go out with me|on a date|darling|sweetheart|your eyes|your smile|marry me|you're pretty"),
    (13, r"weather|rain|raining|rainy|snow|snowing|sunny|windy|storm|cloudy|foggy|temperature|degrees|"
         r"it's (?:very |so |too )?(?:hot|cold|warm)|it is (?:very |so |too )?(?:hot|cold|warm)|umbrella"),
    (14, r"money|cash|credit card|bank|euros?|dollars?|exchange rate|atm|change money|pay by|pay with|pay for|"
         r"can i pay|how much does it cost|how much is it|how much do i owe|tip|receipt|coins?"),
    (6, r"hotel|reservation|book a room|single room|double room|check in|check-in|check out|checkout|room key|"
        r"vacancies|towels?|pillow|blanket|air conditioning|my room|a room"),
    (4, r"the train|by train|train station|bus|taxi|tickets?|subway|metro|platform|tram|ferry|rent a car|"
        r"gas station|petrol|parking|park the car|is this seat|timetable|next train|last train|first train|"
        r"what time does the (?:train|bus|plane|flight|ferry|boat) (?:leave|arrive|depart)|which line|stop here"),
    (5, rf"(?:where is|where's|where are|how do i get to|how can i get to|how far is|is it far to)\s+(?:the |a |an )?(?:{PLACES})|"
        r"turn left|turn right|on the left|on the right|straight ahead|is it far|far from here|near here|"
        r"on the map|i'm lost|i am lost|which way|around the corner"),
    (8, r"restaurant|menu|waiter|waitress|the bill|the check|table for|i'm hungry|are you hungry|i'm thirsty|"
        r"dinner|lunch|breakfast|delicious|dessert|vegetarian|a glass of|a cup of|a bottle of|wine|beer|coffee|"
        r"enjoy your meal|to order|bon app[eé]tit|tasty"),
    (10, r"museum|church|castle|cathedral|guided tour|a tour|tour guide|monument|ruins|art gallery|sightseeing|"
         r"the view|visit (?:the|this|a|an) (?:museum|church|castle|city|town|monument|gallery|palace|ruins|cathedral)|"
         r"palace|old town|take a picture|take a photo|opening hours"),
    (11, r"buy|shop|shops|shopping|store|how much (?:is|are|does|do|for)|price|expensive|cheap|size|try (?:it|this|them) on|"
         r"discount|on sale|market|gift|souvenir|cashier|fitting room"),
    (7, r"phone|telephone|call me|call you|email|e-mail|internet|wifi|wi-fi|message|text me|stamps?|"
        r"post office|charger|battery|phone number|your address|my address"),
    (18, r"hairdresser|haircut|barber|laundry|dry clean|repair|mechanic|appointment|dentist|doctor|pharmacy|"
         r"chemist|prescription|medicine"),
    (9, r"bar|club|nightclub|party|dance|dancing|concert|movies?|cinema|theat(?:er|re)|a show|the show|tonight|go out|drinks|"
        r"have fun|disco"),
    (12, r"swim|swimming|beach|ski|skiing|hike|hiking|sports?|football|soccer|tennis|play cards|chess|bike|bicycle|"
         r"fishing|surf|surfing|gym|go for a walk"),
    (3, r"passport|luggage|suitcase|baggage|trip|travel|traveling|travelling|vacation|holidays?|flight|plane|"
        r"airport|customs|visa|tourists?|abroad|journey"),
    (2, r"do you speak|speak english|speak italian|i don't understand|i do not understand|do you understand|"
        r"what does (?:\w+ ){0,3}mean|what do you mean|repeat|speak more slowly|how do you say|how do you spell|my name is|"
        r"what's your name|what is your name|where are you from|i'm from|i am from|language"),
    (1, r"hello|^hi\b|good morning|good afternoon|good evening|good night|goodbye|bye|"
        r"see you (?:later|soon|tomorrow|tonight|again|next)|how are you|nice to meet you|pleased to meet you|welcome|"
        r"take care[.!]?$|have a nice"),
    (15, r"friends?|are you married|i'm married|children|kids|what do you do|job|where do you live|i live|family|"
         r"brother|sister|hobby|how old|birthday|years old|student|do you like|i like"),
    (19, r"toilet|bathroom|restroom|what time is it|what's the time|"
         r"(?:is it|are you|is the \w+) (?:open|closed)|i need (?:a|an|some|to)|drinking water|some water|o'clock"),
    (17, r"^(?:yes|no|please|thank you|thanks|sorry|excuse me|of course|maybe|perhaps|i don't know|okay|ok|i agree|"
         r"wait|hurry|no problem|never mind|good idea|congratulations|cheers|be careful|careful|good luck|"
         r"i'm sorry|don't worry|that's right|not at all|let's go|really|exactly)\b"),
]
# A sentence matching a category but also one of these is not used there ("I love you, Mother" is not flirting).
PHRASE_EXCLUDE = {16: re.compile(r"\b(?:mother|father|mom|mum|dad|bro|brother|sister|son|daughter|grandma|grandpa)\b", re.IGNORECASE)}
PHRASE_RE = [(cid, re.compile(r"\b(?:" + kw + r")(?!\w)", re.IGNORECASE)) for cid, kw in PHRASE_KEYWORDS]

# What makes a sentence phrasebook-like: talking to someone, asking or requesting, here and now.
PHRASE_GOOD = re.compile(r"^(?:where|how much|how many|how do|how long|how far|can i|could i|can you|could you|may i|"
                         r"do you have|is there|are there|i'd like|i would like|i need|please|what time|is it|is this|"
                         r"excuse me|let's|would you|i'm looking for|i am looking for)\b", re.IGNORECASE)
PHRASE_THIRD = re.compile(r"\b(?:he|she|him|her|his|hers|they|them|their)\b", re.IGNORECASE)
PHRASE_PAST = re.compile(r"\b(?:was|were|did|had|went|came|saw|said|told|got|took|made)\b", re.IGNORECASE)
# Regular past tenses ("I cleaned"), but not adjectives that look like them ("I'm tired", "it's closed").
PHRASE_PAST_ED = re.compile(r"\b(?!(?:need|tired|closed|married|interested|excited|worried|bored|scared|located|included|"
                            r"allowed|used|engaged|lost|reserved|booked|called|named|red|bed|seed|speed)\b)\w{3,}ed\b", re.IGNORECASE)
PHRASE_ODD = re.compile(r"\b(?:kill|killed|die|dead|gun|stupid|idiot|hate|damn|shit|fuck)\w*", re.IGNORECASE)

# Capitalised words that may appear mid-sentence without making it about a particular person.
PHRASE_ALLOWED_CAPS = set("""I I'm I'd I'll I've Mr Mrs Ms Dr English Italian Italy Italians Rome Milan Venice Florence
Naples Sicily Europe European French Spanish German America American Christmas Easter Monday Tuesday Wednesday
Thursday Friday Saturday Sunday January February March April May June July August September October November
December OK Wi-Fi""".split())


def phrase_score(en):
    """Higher for things a traveller would say; sentences below zero are not used."""
    score = 0
    if PHRASE_GOOD.search(en): score += 3
    if en.rstrip().endswith("?"): score += 1
    if re.search(r"\b(?:you|your|i|i'm|i'd|me|my|we|us)\b", en, re.IGNORECASE): score += 1
    if PHRASE_THIRD.search(en): score -= 3
    if PHRASE_PAST.search(en): score -= 2
    elif PHRASE_PAST_ED.search(en): score -= 2
    if PHRASE_ODD.search(en): score -= 5
    return score


def phrasebook(pairs, per_category=100):
    """Short, generic Tatoeba sentences sorted into the phrasebook categories: {category id: [(italian, english)]}."""
    candidates = collections.defaultdict(list)
    for it, en in pairs:
        if len(it) > 60 or len(en) > 70 or len(en.split()) > 10 or len(it.split()) < 2:
            continue
        words = re.findall(r"[A-Za-z][\w'-]*", en)
        # Sentences about someone in particular (Tom, Mary…) make poor phrasebook entries.
        if any(w[0].isupper() and w not in PHRASE_ALLOWED_CAPS for w in words[1:]):
            continue
        if words and words[0][0].isupper() and words[0] not in PHRASE_ALLOWED_CAPS and re.search(r"\b" + re.escape(words[0]) + r"\b", it):
            continue  # "Tom è qui." — a name in both languages
        score = phrase_score(en)
        if score < 0:
            continue
        for cid, rx in PHRASE_RE:
            if rx.search(en):
                if not (cid in PHRASE_EXCLUDE and PHRASE_EXCLUDE[cid].search(en)):
                    candidates[cid].append((-score, len(it), it, en))
                break
    out = {}
    seen_it, seen_en = set(), set()
    for cid, lst in candidates.items():
        picked = []
        openers = collections.Counter()  # variety: not every phrase "Please…" or "Where is…"
        for _, _, it, en in sorted(lst):
            key_it, key_en = it.lower().rstrip(".!?"), en.lower().rstrip(".!?")
            opener = " ".join(key_en.split()[:2])
            if key_it in seen_it or key_en in seen_en or openers[opener] >= per_category // 8:
                continue
            openers[opener] += 1
            seen_it.add(key_it); seen_en.add(key_en)
            picked.append((it, en))
            if len(picked) >= per_category:
                break
        out[cid] = picked
    return out


# ---------------------------------------------------------------- output

SCHEMA = [
    "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE entry(id INTEGER PRIMARY KEY, lang TEXT NOT NULL, headword TEXT NOT NULL, folded TEXT NOT NULL,
       is_form INTEGER NOT NULL, quiz INTEGER NOT NULL, body TEXT NOT NULL, conj TEXT)""",
    "CREATE TABLE phrase_category(id INTEGER PRIMARY KEY, english TEXT NOT NULL, italian TEXT NOT NULL)",
    "CREATE TABLE phrase(id INTEGER PRIMARY KEY, category_id INTEGER NOT NULL, english TEXT NOT NULL, italian TEXT NOT NULL)",
]
INDEXES = [
    "CREATE INDEX entry_folded ON entry(folded, lang)",
    "CREATE INDEX entry_headword ON entry(headword, lang)",
    "CREATE INDEX entry_verbs ON entry(folded) WHERE conj IS NOT NULL",
]
QUIZ_POS = {"noun", "verb", "adjective", "adverb"}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--italian", required=True, help="kaikki.org Italian JSONL (.gz ok, '-' for stdin)")
    ap.add_argument("--english", help="kaikki.org English JSONL for English→Italian (.gz ok, '-' for stdin)")
    ap.add_argument("--tatoeba", help="directory with the Tatoeba exports")
    ap.add_argument("--out", required=True)
    ap.add_argument("--version", default=time.strftime("%Y%m%d"))
    a = ap.parse_args()

    stats = collections.Counter()
    t0 = time.time()
    examples, phrases = {}, {}
    if a.tatoeba:
        pairs = tatoeba_pairs(a.tatoeba)
        stats["tatoeba_pairs"] = len(pairs)
        examples = example_index(pairs)
        phrases = phrasebook(pairs)
        stats["phrases"] = sum(len(v) for v in phrases.values())
        print(f"tatoeba: {len(pairs)} pairs, {len(examples)} indexed words, {stats['phrases']} phrasebook sentences", file=sys.stderr)

    # headword -> {"entries": [...], "conj": ..., "form_only": bool}
    it = collections.OrderedDict()
    for word, pos, conj, form_only in italian_entries(a.italian, stats):
        e = it.setdefault(word, {"entries": [], "conj": None, "form_only": True})
        e["entries"].append(pos)
        e["conj"] = e["conj"] or conj
        e["form_only"] = e["form_only"] and form_only
    print(f"italian: {len(it)} headwords from {stats['it_lines']} entries", file=sys.stderr)

    en = collections.OrderedDict()
    if a.english:
        for word, pos in english_entries(a.english, stats):
            en.setdefault(word, []).append(pos)
        print(f"english: {len(en)} headwords", file=sys.stderr)

    if os.path.exists(a.out):
        os.remove(a.out)
    db = sqlite3.connect(a.out)
    db.execute("PRAGMA journal_mode = OFF")
    for s in SCHEMA:
        db.execute(s)
    rows = []
    for word, e in it.items():
        body = {"entries": e["entries"]}
        ex = examples.get(word.lower()) if not e["form_only"] else None
        if ex:
            body["examples"] = ex
        quiz = int(not e["form_only"] and " " not in word and word.islower()
                   and any(p.get("pos") in QUIZ_POS and p.get("senses") for p in e["entries"]))
        rows.append(("it", word, fold(word), int(e["form_only"]), quiz,
                     json.dumps(body, ensure_ascii=False, separators=(",", ":")),
                     json.dumps(e["conj"], ensure_ascii=False, separators=(",", ":")) if e["conj"] else None))
    for word, entries in en.items():
        quiz = int(" " not in word and word.islower())
        rows.append(("en", word, fold(word), 0, quiz, json.dumps({"entries": entries}, ensure_ascii=False, separators=(",", ":")), None))
    db.executemany("INSERT INTO entry(lang, headword, folded, is_form, quiz, body, conj) VALUES (?,?,?,?,?,?,?)", rows)
    if phrases:
        db.executemany("INSERT INTO phrase_category(id, english, italian) VALUES (?,?,?)", PHRASE_CATEGORIES)
        db.executemany("INSERT INTO phrase(category_id, english, italian) VALUES (?,?,?)",
                       [(cid, en, it_) for cid, lst in sorted(phrases.items()) for it_, en in lst])
    meta = {
        "format": "wikt1", "schema": "1", "version": a.version, "built": str(int(time.time() * 1000)),
        "sources": "Wiktionary (CC BY-SA 4.0) via kaikki.org; Tatoeba (CC BY 2.0 FR)",
        "stats": json.dumps({k: v for k, v in stats.items()}),
    }
    db.executemany("INSERT INTO meta(key, value) VALUES (?,?)", meta.items())
    for s in INDEXES:
        db.execute(s)
    db.commit()
    db.execute("ANALYZE")
    db.execute("VACUUM")
    db.close()
    print(f"wrote {a.out}: {len(rows)} entries in {time.time() - t0:.0f}s", file=sys.stderr)


if __name__ == "__main__":
    main()
