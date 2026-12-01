# ponte-data

Open dictionary data for the Ponte app (Italian ⇄ English), rebuilt monthly by GitHub Actions.

`pipeline/build_open_db.py` turns three freely licensed sources into one SQLite file, `open.db`:

- **Italian entries from English Wiktionary**, via [kaikki.org](https://kaikki.org) (wiktextract): definitions,
  gender, IPA, etymology, inflections and conjugation tables. CC BY-SA 4.0.
- **Italian translations on English Wiktionary's English entries**, for English → Italian lookups. CC BY-SA 4.0.
- **Italian–English sentence pairs from [Tatoeba](https://tatoeba.org)**. CC BY 2.0 FR. Used as example
  sentences for each word, and as a phrasebook: short, everyday sentences sorted by English keywords into the
  app's 20 phrasebook categories (about 100 each), preferring requests and questions a traveller would use.

Each run publishes `open-YYYYMMDD.db.gz` and `latest.json` to the `open-data` release. The app polls:

    https://github.com/TheDuke777/ponte-data/releases/download/open-data/latest.json

The database schema and JSON shapes must stay in step with the app (`ContentSchema` in `vlimport`, and
`OpenModels.kt`). This repository holds no data from any commercial dictionary.

Local run (standard-library Python 3.10+):

    python3 pipeline/build_open_db.py --italian it.jsonl --english en.jsonl --tatoeba tatoeba/ --out open.db
