[![ACL Anthology](https://img.shields.io/badge/ACL_Anthology-2026.semeval--1.454-ed1c24.svg)](https://aclanthology.org/2026.semeval-1.454/)
[![Actions Status](https://github.com/pln-fing-udelar/mwahaha-vote-webapp/workflows/CI/badge.svg)](https://github.com/pln-fing-udelar/mwahaha-vote-webapp/actions)
[![Coverage](https://codecov.io/gh/pln-fing-udelar/mwahaha-vote-webapp/branch/main/graph/badge.svg)](https://codecov.io/gh/pln-fing-udelar/mwahaha-vote-webapp)

# MWAHAHA Vote Web App

Website to crowd-annotate computer-generated jokes from
[the MWAHAHA competition](https://pln-fing-udelar.github.io/semeval-2026-humor-gen/) (SemEval 2026 Task 1).
It was also used to annotate for the [HAHA 2026 task 3](https://www.fing.edu.uy/inco/grupos/pln/haha/).

## Quick links

* [MWAHAHA 2026 @ SemEval 2026 Task 1](https://pln-fing-udelar.github.io/semeval-2026-humor-gen/)
* [HAHA 2026 @ IberLEF 2026](https://www.fing.edu.uy/inco/grupos/pln/haha/)
* [MWAHAHA 2026 data (prompts + systems' outputs + annotations)](https://github.com/pln-fing-udelar/mwahaha-vote-webapp/releases/tag/v2026.02.22)
  (The annotations were collected using the web app in this repo.)

## About using this annotation web application

To use this repo (e.g., to collect data in a similar fashion or to reproduce the results),
follow the instructions in the
[pgHumor-clasificahumor repository](https://github.com/pln-fing-udelar/pghumor-clasificahumor) and replace the values
appropriately.
Some differences:

* The database name is `mwahaha` instead of `pghumor`.
* The Docker container names are prefixed with `mwahaha-vote-webapp-` instead of `clasificahumor-`.

## Software Stack

* **Backend & API**: [FastAPI](https://fastapi.tiangolo.com/) running on [Uvicorn](https://www.uvicorn.org/) with [uvloop](https://github.com/MagicStack/uvloop) and [httptools](https://github.com/MagicStack/httptools) for async request handling; [Pydantic](https://docs.pydantic.dev/) for data validation; [Jinja2](https://jinja.palletsprojects.com/) for server-side HTML rendering.
* **Database Layer**: [MySQL](https://www.mysql.com/) 26.10 with [SQLAlchemy](https://www.sqlalchemy.org/) 2.0 (using async drivers: `asyncmy` in production and `aiosqlite` for in-memory unit tests).
* **Scoring Engine**: [FastChat](https://github.com/lm-sys/FastChat)'s Bradley-Terry / Elo ranking model with bootstrap confidence intervals; custom least-voted unseen battle matching algorithm (`random_least_voted_unseen_battles`).
* **Security & Anti-Bot**: [Cloudflare Turnstile](https://www.cloudflare.com/products/turnstile/) CAPTCHA with async server verification ([`httpx2`](https://pypi.org/project/httpx2/)); Fernet symmetric encryption ([`cryptography`](https://cryptography.io/)) for tamper-proof battle token signing.
* **Frontend**: Vanilla modern JavaScript (ES6+), HTML5, and CSS3 without heavy external framework dependencies.
* **Tooling & Environment**: Python `>=3.15` managed via [`uv`](https://docs.astral.sh/uv/); containerized with [Docker Compose](https://docs.docker.com/compose/); tested and linted with [`ruff`](https://docs.astral.sh/ruff/), [`ty`](https://github.com/astral-sh/ty), and [`pytest`](https://docs.pytest.org/).

## Setup

```bash
cd web/
DB_HOST=$(docker container inspect mwahaha-vote-webapp-database-1 | uv run jq -r '.[0].NetworkSettings.Networks."mwahaha-vote-webapp_net".IPAddress')
```

To run some of the Python scripts and commands in this README file,
you may benefit from prefixing `uv run --env-file ../.env` to them.

## Requiring a system in every battle

To make every battle include at least one system from a given set (e.g., to collect more votes for new submissions),
set the env var `REQUIRED_SYSTEM_IDS` to a comma-separated list of system IDs
(e.g., `REQUIRED_SYSTEM_IDS=system1,system2`) and restart the `web` service.
The other system in each battle can be any other system for the same prompt.
Prompts without an output from these systems are not shown, and if no system matches, no battles are shown.
The voting page also lists only the tasks that have outputs from these systems (if the default task isn't one of them,
the first one is the default), while the leaderboard still shows every task.
Leave it unset or empty for the default behavior.

## Serving the tasks of several competitions

By default, the web app serves the tasks of the competition that `COMPETITION` selects.
To serve the tasks of several competitions at the same time (e.g., HAHA's `t3` and MWAHAHA's tasks),
set the env var `WEB_COMPETITIONS` to a comma-separated list of competition IDs (e.g., `WEB_COMPETITIONS=haha,mwahaha`)
and restart the `web` service.
The task selector then lists the tasks of all of them, each one with the battles and votes from its own competition's
phase, and the default task is the first competition's.
The competitions can't share task IDs (e.g., `mwahaha` and `mwahaha-dev` can't go together),
and an unknown competition or a repeated task makes the web app fail to start.
Leave it unset or empty to serve only `COMPETITION`'s tasks.

This only affects the web app. The ingestion and scoring scripts still work on one competition at a time
(`COMPETITION` or `--competition`), so run them once for each competition.

## Prolific studies

To recruit annotators through Prolific, make the study's URL point to the web app with the task in it,
e.g., `https://example.com/?PROLIFIC_PID={{%PROLIFIC_PID%}}&STUDY_ID={{%STUDY_ID%}}&SESSION_ID={{%SESSION_ID%}}&task=a-es`.
Each participant votes in their own session (from `PROLIFIC_PID` and `SESSION_ID`), and after 100 votes, the page
sends them back to Prolific (`https://app.prolific.com/submissions/complete?cc=<code>`) with the completion code of their task.
It's simpler to have one study per task, each one with its own completion code.

The completion codes are in each competition's `prolific_completion_codes` (`web/src/mwahahavote/config.py`),
by task. Update them for new studies. A task without a code sends the participant back without one
(and logs an error), so set one for every study.

To let only Prolific participants annotate while a study runs, set the env var `PROLIFIC_ONLY=1` and restart the `web`
service. The page then needs the study's URL (with `PROLIFIC_PID` and `SESSION_ID`, which the page needs anyway to show
the progress and the completion code), and otherwise says that the study is only available through Prolific.
`/battles` and `/vote` refuse the sessions that didn't come from such a URL.
The leaderboard stays public. Unset it to open the annotation to everyone again.

## Loading a database dump

Optionally, you can populate the database from a pre-existing dump, such as
[the database dump containing the annotations from MWAHAHA 2026](https://github.com/pln-fing-udelar/mwahaha-vote-webapp/releases/download/v2026.02.22/dump-mwahaha-sanitized.sql.gz).
This restores all `prompts`, `systems`, `outputs`, and `votes` at once, bypassing the need to ingest prompts and CodaBench submissions manually.

You can stream, decompress, and pipe the dump directly into the database container without saving it to disk:

```bash
curl -sSL https://github.com/pln-fing-udelar/mwahaha-vote-webapp/releases/download/v2026.02.22/dump-mwahaha-sanitized.sql.gz | \
  gunzip -c | \
  docker compose exec -T database mysql -uroot -p mwahaha
```

If you do this, you can skip the steps involving adding the prompts and ingesting the submissions and baselines.

### Adding the dump to a database that already has data (e.g., production)

The dump drops and recreates the tables (`DROP TABLE IF EXISTS`), which would delete the votes and everything else
already in the database. To add the MWAHAHA data next to the existing data (e.g., HAHA's), restore the dump
into a temporary database and copy the rows. In production, the database container is `clasificahumor-database-1`.

```bash
DB=clasificahumor-database-1

# 1. Back up the current database first.
docker exec $DB mysqldump -u root -p --set-gtid-purged=OFF mwahaha > /opt/dump-mwahaha-before-merge.sql

# 2. Restore the dump into a temporary database.
docker exec -i $DB mysql -u root -p -e "CREATE DATABASE dump_tmp"
curl -sSL https://github.com/pln-fing-udelar/mwahaha-vote-webapp/releases/download/v2026.02.22/dump-mwahaha-sanitized.sql.gz | \
  gunzip -c | docker exec -i $DB mysql -u root -p dump_tmp

# 3. Check that no system ID is in both (they'd end up sharing outputs). It should print nothing.
docker exec -i $DB mysql -u root -p mwahaha -e "SELECT system_id FROM dump_tmp.systems WHERE system_id IN (SELECT system_id FROM systems)"

# 4. Copy the rows (all or nothing).
docker exec -i $DB mysql -u root -p mwahaha -e "
  START TRANSACTION;
  INSERT INTO prompts SELECT * FROM dump_tmp.prompts;
  INSERT IGNORE INTO systems SELECT * FROM dump_tmp.systems;
  INSERT INTO outputs SELECT * FROM dump_tmp.outputs;
  INSERT INTO votes SELECT * FROM dump_tmp.votes;
  INSERT IGNORE INTO prolific SELECT * FROM dump_tmp.prolific;
  COMMIT;"

# 5. Remove the temporary database.
docker exec -i $DB mysql -u root -p -e "DROP DATABASE dump_tmp"
```

The prompt IDs of the two competitions don't overlap (`t3_*` vs `en_*`, `es_*`, etc.), and each competition has its own
`phase_id`, so the web app and the scoring only see the prompts of the active `COMPETITION`.

## Add the prompts to the database

First, place the prompt files under the directory `web/prompts/`.
Then, run:

```bash
./scripts/ingest_prompts.py
```

## Ingest submissions

Save your CodaBench session ID in the env var `CODABENCH_SESSION_ID`.
You can obtain it by looking at the cookie named `sessionid` in your browser's request's `Cookie` header when logged in
to CodaBench.

To add submissions manually, place `<system_id>.tsv` files (with `id` and `text` tab-separated columns matching the
task's reference prompt IDs) under `web/submissions/`.

Then, run:

```bash
./scripts/ingest_submissions.py
```

By default, each submission must cover all the prompts of the task.
If the submissions only cover some of them (e.g., a new batch of prompts), pass
`--prompt-ids-file <file>` with one prompt ID per line. For each task, each ingested submission must then cover exactly
the prompts from the file that belong to that task, which must already be in the database.

Other useful options of `ingest_submissions.py`:

- `--submissions-dir <dir>`: read the manual submissions from this directory instead of `submissions/`.
  A `.zip` file can have a `task-<task>.tsv` file for each task.
- `--manual-only`: don't fetch the submissions from CodaBench (no `CODABENCH_SESSION_ID` needed).

A system can be ingested in several steps, one for each task: the tasks that a system already has are skipped.
Similarly, `ingest_prompts.py` has `--prompts-dir <dir>` to read the prompts from a different directory
than `prompts/`.

## Ingest outputs from CSV files

To ingest the outputs of some systems that come as CSV files with the columns `prompt_id`, `headline`, and `joke`
(in a directory or a `.zip`), named `votes-haha2026-<system>.csv` (HAHA task 3)
or `test-clean-annotations-<system>-<en|es>.csv` (MWAHAHA tasks `a-en` and `a-es`),
convert them to the files that the ingestion scripts read:

```bash
./scripts/convert_annotation_csvs.py ~/Downloads/files.zip /tmp/converted --rename baseline=new_baseline
```

`--rename OLD=NEW` (repeatable) gives a system a different ID (e.g., to not clash with an existing one).
This writes `/tmp/converted/haha/` and `/tmp/converted/mwahaha/`, each with the submissions (`submissions/`)
and the IDs of the prompts that they cover (`prompt_ids.txt`).
HAHA also gets `prompts/task3_test.tsv`, as the CSV files include the headlines.

Then, ingest them (each competition in its own database phase). For HAHA, set `COMPETITION=haha`.
The first command adds the prompts, so skip it if they're already in the database
(e.g., production already has the HAHA 2026 evaluation prompts, `t3_301` to `t3_600`), as it'd fail with duplicate keys:

```bash
COMPETITION=haha ./scripts/ingest_prompts.py --prompts-dir /tmp/converted/haha/prompts
COMPETITION=haha ./scripts/ingest_submissions.py --manual-only \
  --submissions-dir /tmp/converted/haha/submissions --prompt-ids-file /tmp/converted/haha/prompt_ids.txt
```

For MWAHAHA (whose prompts are already in the database, e.g., from the dump):

```bash
COMPETITION=mwahaha ./scripts/ingest_submissions.py --manual-only \
  --submissions-dir /tmp/converted/mwahaha/submissions --prompt-ids-file /tmp/converted/mwahaha/prompt_ids.txt
```

To then make every battle include one of these systems, see [Requiring a system in every battle](#requiring-a-system-in-every-battle).

### Replacing outputs that were already ingested

`ingest_submissions.py` skips the (system, task) pairs that are already in the database, so to load corrected files,
first delete the outputs to replace. Only do it when no vote references them (the votes point to the outputs).
For example, for the system `my_system` in the task `a-en` of MWAHAHA's evaluation phase:

```bash
mycli ... -e "SELECT COUNT(*) FROM votes v NATURAL JOIN prompts p
  WHERE p.phase_id = 15785 AND p.task = 'a-en' AND 'my_system' IN (v.system_id_a, v.system_id_b)"  # It should be 0.
mycli ... -e "DELETE o FROM outputs o NATURAL JOIN prompts p
  WHERE p.phase_id = 15785 AND p.task = 'a-en' AND o.system_id = 'my_system'"
```

Then, run the conversion and ingestion commands above again with the corrected files.

## Ingest the baseline

Place the `baseline.zip` file under the directory `web/baselines`.
Then, run:

```bash
./scripts/ingest_baseline.py
```

## Compute the scores

Run:

```bash
./scripts/compute_scores.sh
```

The scores are computed from how many votes there are for each pair of systems and outcome, which the database
counts, so the time hardly depends on how many votes there are.

To also save the votes one by one and the full results in `scoring/` (`votes-*.json` and `elo_results_*.pkl`, for
analysis outside the app), run `DUMP_INTERMEDIATE=1 ./scripts/compute_scores.sh`. It's slower, as it needs to read
every vote.

## Development & Testing

Run the linter, formatter, type-checker, and test suite from `web/`:

```bash
uv run ruff check --fix
uv run ruff format
uv run ty check
uv run pytest
```

You can run the linter, formatter, and type checker automatically with `pre-commit`.

## Load test

To conduct a test simulating high annotation load (especially for production), run:

```bash
./load_test.sh
```

## Running it in production

When we run the server in production to collect annotations, we run some commands under an SSH session using `screen`
so it survives session disconnections. You can do the same with other programs, such as `tmux`.

Note that the database Docker container in production is called `clasificahumor-database-1` because it's shared with
clasificahumor.
And its Docker Compose network is called `clasificahumor_net`.

When making changes to the submissions or scores, it's recommended to first test it locally,
then apply the same change on production.

To ingest new submissions and recompute the scores based on the latest annotations every hour,
you can run the following command:

```bash
# You may need to empty the `submissions/` subdirectory first.
export CODABENCH_SESSION_ID=...
while true; do
  export DB_HOST=$(docker container inspect clasificahumor-database-1 | uv run jq -r '.[0].NetworkSettings.Networks."clasificahumor_net".IPAddress')
  ./scripts/ingest_submissions.py
  ./scripts/compute_scores.sh
  sleep 3600
done
```

To inspect and run queries against the database in production:

```bash
uv run mycli -h "$(docker container inspect clasificahumor-database-1 | jq -r '.[0].NetworkSettings.Networks."clasificahumor_net".IPAddress')" -u root mwahaha
```

To save a database dump:

```bash
docker exec clasificahumor-database-1 mysqldump -u root -p mwahaha > /opt/dump-mwahaha-DATE.sql
```

To load a database dump:

```bash
docker exec -i clasificahumor-database-1 mysql -u root -p mwahaha < /opt/dump-mwahaha-DATE.sql
```

In development, you can load a dump using Docker Compose:

```bash
docker compose exec -T database mysql -u root -p mwahaha < /path/to/dump.sql
```

To inspect the web logs:

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f web
```

After multiple deploys in production, if there's not enough storage available, you can run:

```bash
docker system prune
```

## Citing

If you use this software or the MWAHAHA evaluation data in your research, please cite:

```bibtex
@inproceedings{castro-etal-2026-semeval,
    title = "{S}em{E}val-2026 Task 1: {MWAHAHA}, Models Write Automatic Humor And Humans Annotate",
    author = "Castro, Santiago  and
      Chiruzzo, Luis  and
      G{\'o}ngora, Santiago  and
      Deng, Naihao  and
      Rahili, Salar  and
      Sastre, Ignacio  and
      Ros{\'a}, Aiala  and
      Amoroso, Victoria  and
      Rey, Guillermo  and
      Moncecchi, Guillermo  and
      Meaney, J. A.  and
      Prada, Juan Jos{\'e}  and
      Mihalcea, Rada",
    editor = "Kochmar, Ekaterina  and
      Ghosh, Debanjan  and
      North, Kai  and
      Komachi, Mamoru  and
      Zampieri, Marcos",
    booktitle = "Proceedings of the 20th {I}nternational {W}orkshop on {S}emantic {E}valuation (2026)",
    month = jul,
    year = "2026",
    address = "San Diego, California, USA",
    publisher = "Association for Computational Linguistics",
    url = "https://aclanthology.org/2026.semeval-1.454/",
    doi = "10.18653/v1/2026.semeval-1.454",
    pages = "3797--3822",
    ISBN = "979-8-89176-414-9"
}
```
