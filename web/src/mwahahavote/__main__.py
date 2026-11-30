import logging
import os
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Annotated, Any, NamedTuple, TypedDict
lazy import random
lazy from collections.abc import AsyncGenerator, AsyncIterator, Iterable

import sentry_sdk
from cryptography.fernet import Fernet
from fastapi import BackgroundTasks, FastAPI, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import AfterValidator, BaseModel, BeforeValidator, ValidationError
from sentry_sdk.integrations.logging import LoggingIntegration
from starlette import status
lazy import httpx2
lazy import sqlalchemy.ext.asyncio
lazy from cryptography.fernet import InvalidToken
lazy from fastapi import HTTPException
lazy from starlette.datastructures import MutableHeaders
lazy from starlette.responses import FileResponse, HTMLResponse, RedirectResponse
lazy from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mwahahavote.config import WEB_COMPETITIONS, CompetitionConfig, Task
from mwahahavote.database import VoteString
lazy from mwahahavote import database
lazy from mwahahavote.database import Battle

logger = logging.getLogger(__name__)

# The web app serves the tasks of `WEB_COMPETITIONS` (or else `COMPETITION`), each competition in its own phase.
# The default task is the first competition's.
DEFAULT_TASK: Task = WEB_COMPETITIONS[0].default_task

TURNSTILE_SECRET_KEY = os.environ["TURNSTILE_SECRET_KEY"]
IS_LOCAL_DEVELOPMENT = "VIRTUAL_HOST" not in os.environ

REQUEST_BATTLE_BATCH_SIZE = 4

# If set (comma-separated system IDs), every battle has at least one of these systems.
REQUIRED_SYSTEM_IDS = frozenset(
    system_id.strip() for system_id in os.environ.get("REQUIRED_SYSTEM_IDS", "").split(",") if system_id.strip()
)

# If set (e.g., `PROLIFIC_ONLY=1`), only Prolific participants can annotate: the rest get a page saying so,
# and the API refuses their battles and votes. The page needs the study's URL, with `PROLIFIC_PID` and `SESSION_ID`,
# as it shows the Prolific consent, progress, and completion code only then. The API calls don't carry them,
# so there it's the session (from the cookie) whose ID starts with `prolific-id-`.
PROLIFIC_ONLY = os.environ.get("PROLIFIC_ONLY", "").strip().lower() in {"1", "true", "yes", "on"}

PROLIFIC_ONLY_PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Only through Prolific</title>
  <style>body { font-family: sans-serif; max-width: 40em; margin: 4em auto; padding: 0 1em; line-height: 1.5; }</style>
</head>
<body>
  <p>This study is only available through Prolific.</p>
  <p lang="es">Este estudio solo está disponible a través de Prolific.</p>
</body>
</html>
"""

SESSION_ID_MAX_AGE = int(timedelta(weeks=1000).total_seconds())

sentry_sdk.init(
    data_collection={"user_info": True},
    traces_sample_rate=1.0,
    integrations=[LoggingIntegration(level=logging.INFO, event_level=logging.ERROR)],
)


fernet_cipher = Fernet(os.environ["BATTLE_TOKEN_SECRET"].encode())


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncGenerator[dict[str, Any]]:
    async with database.create_engine() as database_engine:
        yield {"database_engine": database_engine}


def _generate_id() -> str:  # From https://stackoverflow.com/a/2257449/1165181
    # With 16 chars of 16 options each, the probability of a collision is ~sqrt(16^16) = ~4B sessions.
    return "".join(random.choices("0123456789abcdef", k=16))


def _get_session_id(request: Request) -> str:
    if (prolific_id := request.query_params.get("PROLIFIC_PID")) and (
        session_id := request.query_params.get("SESSION_ID")
    ):
        return f"prolific-id-{prolific_id}-{session_id}"
    else:
        return request.cookies.get("id") or _generate_id()


class CacheControlMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        session_id = _get_session_id(Request(scope))
        scope.setdefault("state", {})["session_id"] = session_id

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers.append("Cache-Control", "max-age=0, no-cache")
                headers.append(
                    "Set-Cookie",
                    f"id={session_id}; Max-Age={SESSION_ID_MAX_AGE}; Path=/; SameSite=lax; HttpOnly",
                )
                headers.append("X-Content-Type-Options", "nosniff")
                headers.append("X-Frame-Options", "SAMEORIGIN")
                headers.append("Referrer-Policy", "strict-origin-when-cross-origin")
            await send(message)

        await self.app(scope, receive, send_with_headers)


app = FastAPI(lifespan=_lifespan)

app.add_middleware(CacheControlMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5000",
        *(f"https://{host.strip()}" for host in os.environ.get("VIRTUAL_HOST", "").split(",") if host.strip()),
    ],
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
    max_age=600,
)

templates = Jinja2Templates(directory="src/mwahahavote/templates")


def _encrypt_as_battle_token(prompt_id: str, system_id_a: str, system_id_b: str) -> str:
    return fernet_cipher.encrypt(f"{prompt_id}|{system_id_a}|{system_id_b}".encode()).decode("ascii")


class BattleId(NamedTuple):
    prompt_id: str
    system_id_a: str
    system_id_b: str


def _decrypt_battle_token(id_: str) -> BattleId:
    try:
        plaintext = fernet_cipher.decrypt(id_.encode(), ttl=None).decode("utf-8")

        parts = plaintext.split("|")
        if len(parts) != 3:
            raise ValueError("Invalid token format")

        prompt_id, system_id_a, system_id_b = parts

        if not prompt_id or not system_id_a or not system_id_b:
            raise ValueError("Token contains empty IDs")

        return BattleId(prompt_id, system_id_a, system_id_b)
    except InvalidToken as e:
        raise ValueError("Invalid or tampered battle token") from e
    except Exception as e:
        raise ValueError("Failed to decrypt battle token") from e


def _perturb_text(text: str) -> str:
    """Return a perturbed version of the input text using spacing modifications. The resulting text looks nearly
    identical to the human eye but has the following non-deterministic slight modifications:

    - Sometimes doubles single spaces (one space becomes two)
    - Sometimes removes spaces after periods and other punctuation
    """

    if not text:
        return text

    double_space_rate = random.uniform(0.02, 0.1)
    remove_space_rate = random.uniform(0.15, 0.3)
    mt_state = random.getstate()[1]

    result: list[str] = []
    i = 0

    while i < len(text):
        char = text[i]

        # Handle periods followed by a space:
        if char == "." and i + 1 < len(text) and text[i + 1] == " ":
            result.append(".")
            # Use position-based seed for consistency
            position_hash = (mt_state[i % 624] + i) / (2**32)
            if position_hash < remove_space_rate:
                # Remove the space after a period
                i += 1  # Skip the space
            i += 1
            continue

        # Handle other punctuation followed by space (,!?;:):
        elif char in "!?,;:" and i + 1 < len(text) and text[i + 1] == " ":
            result.append(char)
            # Use position-based seed for consistency
            position_hash = (mt_state[i % 624] + i) / (2**32)
            if position_hash < remove_space_rate * 0.5:  # Less aggressive for other punctuation
                # Remove the space after punctuation
                i += 1  # Skip the space
            i += 1
            continue

        # Handle regular spaces:
        elif char == " ":
            # Use position-based seed for consistency
            position_hash = (mt_state[i % 624] + i) / (2**32)
            if position_hash < double_space_rate:
                result.append("  ")
            else:
                result.append(" ")

        else:
            result.append(char)

        i += 1

    return "".join(result)


async def _passes_turnstile(token: str) -> bool:
    if IS_LOCAL_DEVELOPMENT:
        return True

    if not TURNSTILE_SECRET_KEY:
        return False

    if not token:
        return False

    async with httpx2.AsyncClient() as client:
        try:
            return (
                (
                    await client.post(
                        "https://challenges.cloudflare.com/turnstile/v0/siteverify",
                        json={"secret": TURNSTILE_SECRET_KEY, "response": token},
                    )
                )
                .json()
                .get("success", False)
            )
        except Exception:
            logger.exception("Turnstile verification error.")
            return True


class SimplifiedBattleDict(TypedDict):
    token: str
    prompt: str | None
    prompt_image_url: str | None
    output_a: str
    output_b: str


def _perturb_url(url: str) -> str:
    """Return a perturbed version of the URL by appending a random query parameter."""
    if not url:
        return url
    separator = "&" if "?" in url else "?"
    return f"{url}{separator}_={_generate_id()}"


def _simplify_battle_object(battle: Battle) -> SimplifiedBattleDict:
    """Removes redundant fields and simplifies the battle representation for JSON serialization."""
    return {
        "token": _encrypt_as_battle_token(battle.prompt.id, battle.output_a.system.id, battle.output_b.system.id),
        "prompt": _perturb_text(battle.prompt.verbalized) if battle.prompt.verbalized else None,
        "prompt_image_url": _perturb_url(battle.prompt.url) if battle.prompt.url else None,
        "output_a": _perturb_text(battle.output_a.text),
        "output_b": _perturb_text(battle.output_b.text),
    }


async def _get_battle_objects(
    engine: sqlalchemy.ext.asyncio.AsyncEngine,
    phase_id: int,
    session_id: str,
    task: Task,
    batch_size: int,
    ignored_output_ids: Iterable[tuple[str, str]] = (),
) -> AsyncIterator[SimplifiedBattleDict]:
    async for battle in database.random_least_voted_unseen_battles(
        engine, phase_id, session_id, task, batch_size, ignored_output_ids, REQUIRED_SYSTEM_IDS
    ):
        yield _simplify_battle_object(battle)


def _task_competition(task: Task) -> CompetitionConfig:
    return next(competition for competition in WEB_COMPETITIONS if task in competition.task_choices)


def _phase_ids() -> list[int]:
    return list(dict.fromkeys(competition.phase_id for competition in WEB_COMPETITIONS))


def _normalize_task(v: Any) -> Task:
    if any(v in competition.task_choices for competition in WEB_COMPETITIONS):
        return v
    return WEB_COMPETITIONS[0].default_task


def _clamp_batch_size(v: int) -> int:
    return max(min(v, REQUEST_BATTLE_BATCH_SIZE), 1)


TaskParam = Annotated[Task, Query(), BeforeValidator(_normalize_task)]
BatchSizeParam = Annotated[int, Query(), AfterValidator(_clamp_batch_size)]


class _VotePayload(BaseModel):
    token: str = ""
    vote: VoteString
    is_offensive_a: bool
    is_offensive_b: bool

    @property
    def battle_id(self) -> BattleId:
        if not self.token:
            raise ValueError("Battle token required")
        return _decrypt_battle_token(self.token)


def _is_blocked_by_prolific_only(request: Request) -> bool:
    return PROLIFIC_ONLY and not request.state.session_id.startswith("prolific-id-")


@app.get("/")
@app.get("/index.html")
async def index_route(request: Request) -> Response:
    if PROLIFIC_ONLY and not (request.query_params.get("PROLIFIC_PID") and request.query_params.get("SESSION_ID")):
        return HTMLResponse(PROLIFIC_ONLY_PAGE, status_code=status.HTTP_403_FORBIDDEN)
    return FileResponse("src/mwahahavote/static/index.html")


@app.get("/healthz")
async def healthz_route() -> dict[str, str]:
    """Health check endpoint for Docker and load balancers."""
    return {"status": "ok"}


@app.get("/battles")
async def battles_route(
    request: Request,
    task: TaskParam = DEFAULT_TASK,
    batch_size: BatchSizeParam = REQUEST_BATTLE_BATCH_SIZE,
    # Note that the length of the following list is limited by the maximum URL length,
    # which is typically around 2000 characters.
    # We should be good for up to length 16.
    ignored_tokens: Annotated[list[str] | None, Query(alias="ignored_tokens[]")] = None,
) -> list[SimplifiedBattleDict]:
    if _is_blocked_by_prolific_only(request):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Only available through Prolific")
    ignored_output_ids: list[tuple[str, str]] = []
    for ignored_token in ignored_tokens or ():
        try:
            ignored_prompt_id, ignored_system_id_a, ignored_system_id_b = _decrypt_battle_token(str(ignored_token))
            ignored_output_ids.append((ignored_prompt_id, ignored_system_id_a))
            ignored_output_ids.append((ignored_prompt_id, ignored_system_id_b))
        except ValueError:
            logger.exception(f"Invalid battle token in ignored_tokens: {ignored_token}")

    return [
        battle
        async for battle in _get_battle_objects(
            request.state.database_engine,
            _task_competition(task).phase_id,
            request.state.session_id,
            task,
            batch_size,
            ignored_output_ids,
        )
    ]


@app.post("/vote", status_code=status.HTTP_204_NO_CONTENT)
async def vote_route(request: Request, background_tasks: BackgroundTasks) -> Response:
    if _is_blocked_by_prolific_only(request):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Only available through Prolific")

    form_data = await request.form()

    if not await _passes_turnstile(str(form_data.get("turnstile_token", ""))):
        raise HTTPException(status_code=403, detail="Turnstile verification failed")

    if all(key in form_data for key in ("vote", "is_offensive_a", "is_offensive_b")):
        try:
            payload = _VotePayload.model_validate(form_data)
            prompt_id, system_id_a, system_id_b = payload.battle_id
        except (ValidationError, ValueError) as e:
            raise HTTPException(status_code=400, detail="Invalid vote payload") from e

        background_tasks.add_task(
            database.add_vote,
            request.state.database_engine,
            request.state.session_id,
            prompt_id,
            system_id_a,
            system_id_b,
            payload.vote,
            is_offensive_a=payload.is_offensive_a,
            is_offensive_b=payload.is_offensive_b,
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/leaderboard")
async def leaderboard_route() -> Response:
    return FileResponse("src/mwahahavote/static/leaderboard.html")


@app.get("/session-vote-count")
async def session_vote_count_route(request: Request) -> int:
    return await database.session_vote_count_without_skips(request.state.database_engine, request.state.session_id)


@app.get("/vote-count")
async def vote_count_route(request: Request) -> int:
    return await database.vote_count_without_skips(request.state.database_engine)


@app.get("/votes-per-session")
async def get_votes_per_session_route(request: Request) -> dict[str, int]:
    return await database.get_votes_per_session(request.state.database_engine, _phase_ids())


@app.get("/votes.csv")
async def get_votes_route(request: Request) -> Response:
    return Response(
        content=await database.get_votes_csv(request.state.database_engine, _phase_ids()),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=votes.csv"},
    )


@app.get("/api/config")
async def config_route(request: Request, annotation: bool = False) -> dict[str, Any]:
    """Returns the configuration of the served competitions.

    With `annotation` (the voting page) and `REQUIRED_SYSTEM_IDS` set, it only lists the tasks with outputs from these
    systems (in each task's competition phase), as the rest have no battles. The default task is then one of them
    (if any), and the leaderboard still gets every task.
    """
    tasks = [(competition, t) for competition in WEB_COMPETITIONS for t in competition.tasks]
    default_task = WEB_COMPETITIONS[0].default_task
    if annotation and REQUIRED_SYSTEM_IDS:
        tasks_with_outputs = await database.get_tasks_with_outputs_from_systems(
            request.state.database_engine, REQUIRED_SYSTEM_IDS
        )
        tasks = [(competition, t) for competition, t in tasks if (competition.phase_id, t.id) in tasks_with_outputs]
        if tasks and default_task not in {t.id for _, t in tasks}:
            default_task = tasks[0][1].id
    return {
        "competition": ",".join(competition.id for competition in WEB_COMPETITIONS),
        "title": " & ".join(competition.title for competition in WEB_COMPETITIONS),
        "tasks": [
            {
                "id": t.id,
                "label": t.label,
                "language": t.language,
                "is_multimodal": t.is_multimodal,
            }
            for _, t in tasks
        ],
        "default_task": default_task,
    }


@app.post("/prolific-consent")
async def prolific_consent_route(request: Request, background_tasks: BackgroundTasks) -> Response:
    background_tasks.add_task(database.prolific_consent, request.state.database_engine, request.state.session_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.post("/prolific-finish")
async def prolific_finish_route(request: Request, background_tasks: BackgroundTasks) -> Response:
    form_data = await request.form()

    comments = str(form_data.get("comments", ""))

    task_str = str(form_data.get("task", WEB_COMPETITIONS[0].default_task))
    task: Task = _normalize_task(task_str)

    background_tasks.add_task(
        database.prolific_finish, request.state.database_engine, request.state.session_id, comments
    )

    if not (completion_code := _task_competition(task).prolific_completion_codes.get(task)):
        logger.error(f"There's no Prolific completion code for the task '{task}'. Set it in the competition's config.")
    return RedirectResponse(
        url=f"https://app.prolific.com/submissions/complete?cc={completion_code or ''}",
        status_code=status.HTTP_303_SEE_OTHER,
    )


@app.get("/stats")
async def stats_route(request: Request) -> Response:
    stats = await database.stats(request.state.database_engine)
    stats["histogram"] = [["Vote count", "Prompt count"], *([str(a), b] for a, b in stats["histogram"].items())]
    stats["votes-per-category"] = [["Vote", "Prompt count"], *stats["votes-per-category"].items()]
    return templates.TemplateResponse(request, "stats.html", {"request": request, "stats": stats})


app.mount("/", StaticFiles(directory="src/mwahahavote/static", html=True), name="static")
