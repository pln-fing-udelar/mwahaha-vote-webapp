# AGENTS.md

This file provides guidance to AI agents when working with code in this repository.

## Project Overview

A crowd-annotation web app for the MWAHAHA competition (SemEval-2026 Task 1 on humor generation) and HAHA 2026.
Users perform pairwise comparisons of computer-generated jokes,
and the system uses FastChat's Bradley-Terry / Elo ranking to score submissions.

## Architecture

### Core Components

**Database Layer** (`web/src/mwahahavote/database.py`):

- MySQL backend with SQLAlchemy (`asyncmy` in production; `aiosqlite` in tests)
- Five tables: `prompts`, `systems`, `outputs`, `votes`, `prolific`
- `random_least_voted_unseen_battles` implements the battle selection algorithm in Python using `frozendict` (PEP 814):
  prioritizes systems/prompts with fewer non-skip votes, ensures users don't see duplicates or identical texts
- Task types: currently `"t3"` (HAHA 2026 task 3); previously `"a-en"`, `"a-es"`, `"a-zh"` (text-based), `"b1"`,
  `"b2"` (image-based)
- Vote types: `a` (system A wins), `b` (system B wins), `n` (skip), `t` (tie)

**FastAPI App** (`web/src/mwahahavote/__main__.py`):

- Main routes: `/battles` (get comparison pairs), `/vote` (submit vote), `/leaderboard` (live leaderboard), `/stats` (statistics), `/votes.csv` (CSV export)
- Phase ID constant: `PHASE_ID = 1`
- Uses Pydantic validators (`TaskParam`, `BatchSizeParam`) and models (`_VotePayload`) at API boundaries
- Uses `httpx2` for async Cloudflare Turnstile verification
- Session management via cookies and Fernet-encrypted battle tokens

### CORS Configuration

**Credentials:** Disabled (`allow_credentials=False`)

- Session cookies will NOT be sent in cross-origin requests
- Affects: `/session-vote-count`, `/battles`, `/vote` session tracking
- Current architecture serves frontend from the same origin (no CORS needed)

**Allowed Origins:**

- Development: `http://localhost:5000` (hardcoded)
- Production: Derived from `VIRTUAL_HOST` environment variable (adds `https://` prefix)

**Allowed Methods:** GET, POST only

**Ingestion Pipeline** (`web/src/ingestion/` and `web/scripts/`):

- `ingest_prompts.py`: Load prompts from TSV files in `web/prompts/`
- `ingest_submissions.py`: Fetch from CodaBench API (`codabench.py`, validated with Pydantic `BaseModel` / `TypeAdapter` over `httpx2`) or manual `.tsv`/`.zip` files in `web/submissions/`
- `ingest_baseline.py`: Load baseline from `web/baselines/baseline.zip`
- `convert_annotation_csvs.py`: Convert CSV files with systems' outputs (HAHA `votes-haha2026-*.csv`, MWAHAHA `test-clean-annotations-*.csv`) into the prompts/submissions files and prompt ID lists that the ingestion scripts read

**Scoring Pipeline** (`web/scripts/compute_scores.sh` or `web/scripts/compute_scores.py`):

- `compute_scores.py`: Unified in-memory scoring pipeline that queries votes from DB once, computes Bradley-Terry Elo ratings with bootstrap confidence intervals in-memory via `mwahahavote.scoring`, and outputs final leaderboard JSONs to `web/src/mwahahavote/static/scores/`. The scores only depend on how many votes there are for each (system A, system B, outcome), so unless `--dump-intermediate` is given (it needs the votes one by one; `compute_scores.sh` passes it only with `DUMP_INTERMEDIATE=1`), the database groups the votes (`get_vote_counts_for_scoring`, `get_same_text_battle_counts`) and the cost doesn't grow with the number of votes.
- Individual scripts (`prepare_data_for_scoring.py`, `elo_analysis.py`, `postprocess_scores.py`) remain available for manual inspection and standalone use.

### Key Data Flow

Prompts (TSV) → DB → Submissions (CodaBench/manual) → Outputs → User votes → Elo scoring → Leaderboard

## Development Commands

### Setup and Run

```bash
# Start services (uses docker-compose.override.yml for dev settings)
docker compose up

# Get database host IP for scripts
cd web/
DB_HOST=$(docker container inspect mwahaha-vote-webapp-database-1 | uv run jq -r '.[0].NetworkSettings.Networks."mwahaha-vote-webapp_net".IPAddress')
```

### Data Ingestion

```bash
# Place TSV files in web/prompts/ first
./scripts/ingest_prompts.py

# Requires CODABENCH_SESSION_ID env var (from browser cookie) or TSV files in web/submissions/
./scripts/ingest_submissions.py

# Place baseline.zip in web/baselines/ first
./scripts/ingest_baseline.py
```

### Scoring

```bash
./scripts/compute_scores.sh

# Optionally exclude specific session IDs from scoring
EXCLUDED_SESSION_IDS=session1,session2,session3 ./scripts/compute_scores.sh

# Optionally also save the intermediate files (`scoring/votes-*.json` and `scoring/elo_results_*.pkl`), which is slower
DUMP_INTERMEDIATE=1 ./scripts/compute_scores.sh
```

**Session Exclusion**: Set `EXCLUDED_SESSION_IDS` (comma-separated) to exclude votes from specific sessions in score
calculations.

### Code Quality & Testing

```bash
cd web/
uv run ruff check --fix
uv run ruff format
uv run ty check
uv run pytest --cov-fail-under=90 --cov-report=term-missing
```

The pre-commit hooks (`.pre-commit-config.yaml`) also run shellcheck, actionlint, zizmor (workflow security), and file
hygiene checks; CI runs them all. Run them with `uv run --project web pre-commit run --all-files` from the repo root.
The GitHub Actions are pinned to commit SHAs (with the version in a comment). Dependabot doesn't open update PRs on
its own (`open-pull-requests-limit: 0` in `.github/dependabot.yml`), so update the pins and dependencies by hand.

Configuration in `pyproject.toml`: Python `>=3.15` (using PEP 810 `lazy import` checked by Ruff `TID255`, and PEP 814 `frozendict`), line length 120.

## Important Details

- **Database name**: `mwahaha` (not `pghumor` from parent project)
- **Container prefix**: `mwahaha-vote-webapp-` (not `clasificahumor-`)
- **Python tool**: `uv` for dependency management (`.python-version` pinned to `3.15`)
- **All scripts** use shebang: `#!/usr/bin/env -S uv run --script --extra scripts --env-file ../.env`
- **Related repo**: Based on [pgHumor-clasificahumor](https://github.com/pln-fing-udelar/pghumor-clasificahumor)

## Production Setup

See README.md for continuous loops that:

1. Re-compute scores hourly
2. Ingest new submissions hourly

Uses `docker-compose.prod.yml` with nginx reverse proxy configuration.
