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
    examples = {}
    if a.tatoeba:
        pairs = tatoeba_pairs(a.tatoeba)
        stats["tatoeba_pairs"] = len(pairs)
        examples = example_index(pairs)
        print(f"tatoeba: {len(pairs)} pairs, {len(examples)} indexed words", file=sys.stderr)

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
