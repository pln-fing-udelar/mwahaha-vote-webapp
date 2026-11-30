"""Provides mechanisms to handle the database."""

import functools
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Collection, Iterable, MutableMapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple, get_args
lazy import asyncio
lazy import csv
lazy import datetime
lazy import io
lazy import os
lazy import random
lazy from collections import defaultdict, deque

import sqlalchemy.ext.asyncio
import sqlalchemy.sql
from cachetools import TTLCache
from cachetools.keys import hashkey

from mwahahavote.config import WEB_COMPETITIONS, Task, TaskConfig


@dataclass(frozen=True)
class System:
    id: str

    def __hash__(self) -> int:
        return hash(self.id)

    def __eq__(self, other: Any) -> bool:
        return self.id == other.id if isinstance(other, type(self)) else NotImplemented


def _web_task_configs() -> list[TaskConfig]:
    return [task_cfg for competition in WEB_COMPETITIONS for task_cfg in competition.tasks]


def prompt_id_to_task(prompt_id: str) -> Task:
    """Returns the task of a prompt among the ones the web app serves, by its prompt ID prefix.

    If none matches, it's the default task of the first competition whose tasks have no prefixes (e.g., HAHA's).
    """
    for task_cfg in sorted(
        _web_task_configs(), key=lambda t: max((len(p) for p in t.prompt_id_prefix), default=0), reverse=True
    ):
        if task_cfg.prompt_id_prefix and prompt_id.startswith(task_cfg.prompt_id_prefix):
            return task_cfg.id
    for competition in WEB_COMPETITIONS:
        if not any(t.prompt_id_prefix for t in competition.tasks):
            return competition.default_task
    raise ValueError(f"Cannot determine the task for prompt ID '{prompt_id}'")


@dataclass(frozen=True)
class Prompt:
    id: str
    word1: str | None = None
    word2: str | None = None
    headline: str | None = None
    url: str | None = None
    prompt: str | None = None

    def __post_init__(self) -> None:
        if self.word1:
            if not self.word2 or self.headline or self.prompt or self.url:
                raise ValueError(
                    "If `word1` is set, `word2` must be set and `headline`, `prompt` and `url` must be none."
                )
        elif self.headline:
            if self.word1 or self.word2 or self.prompt or self.url:
                raise ValueError("If `headline` is set, `word1`, `word2`, `prompt`, and `url` must be none.")
        elif self.url:
            if self.word1 or self.word2 or self.headline:
                raise ValueError("If `url` is set, `word1`, `word2`, and `headline` must be none.")
        else:
            raise ValueError("One of `word1`+`word2`, `headline`, or `url` must be set.")

    @property
    def task(self) -> Task:
        return prompt_id_to_task(self.id)

    @property
    def language(self) -> Literal["en", "es", "zh"]:
        if self.id.startswith("es_"):
            return "es"
        elif self.id.startswith("zh_"):
            return "zh"
        elif self.id.startswith("en_"):
            return "en"
        try:
            task = self.task
        except ValueError:
            return "en"
        task_cfg = next((t for t in _web_task_configs() if t.id == task), None)
        if task_cfg:
            return task_cfg.language
        return "en"

    @property
    def verbalized(self) -> str | None:
        if self.word1 and self.word2:
            match self.language:
                case "en":
                    return f"The outputs must contain the words <b>{self.word1}</b> and <b>{self.word2}</b>."
                case "es":
                    return f"La salidas deben contener las palabras <b>{self.word1}</b> y <b>{self.word2}</b>."
                case "zh":
                    return f"输出需要包含词语“<b>{self.word1}</b>”和“<b>{self.word2}</b>”。"
                case _:
                    raise ValueError(f"Unknown language: {self.language}")
        elif self.headline:
            match self.language:
                case "en":
                    return f"<b>News headline:</b> {self.headline}"
                case "es":
                    return f"<b>Titular:</b> {self.headline}"
                case "zh":
                    return f"<b>新闻标题:</b> {self.headline}"
                case _:
                    raise ValueError(f"Unknown language: {self.language}")
        elif self.url:
            return self.prompt
        else:
            raise ValueError("The prompt is not properly defined.")

    def __hash__(self) -> int:
        return hash(self.id)

    def __eq__(self, other: Any) -> bool:
        return self.id == other.id if isinstance(other, type(self)) else NotImplemented


@dataclass(frozen=True)
class Output:
    prompt: Prompt
    system: System
    text: str

    def __hash__(self) -> int:
        return hash((self.prompt, self.system))

    def __eq__(self, other: Any) -> bool:
        return (
            (self.prompt == other.prompt and self.system == other.system)
            if isinstance(other, type(self))
            else NotImplemented
        )


@dataclass(frozen=True)
class Battle:
    output_a: Output
    output_b: Output

    def __post_init__(self) -> None:
        if self.output_a.prompt != self.output_b.prompt:
            raise ValueError("Both outputs must belong to the same prompt")

    @property
    def prompt(self) -> Prompt:
        return self.output_a.prompt


VoteString = Literal["a", "b", "n", "t"]  # Left (A), Right (B), Skip, and Tie.
VOTE_CHOICES = frozenset(get_args(VoteString))


@dataclass(frozen=True)
class Vote:
    battle: Battle
    session_id: str
    vote: VoteString
    date: datetime.datetime
    is_offensive_a: bool
    is_offensive_b: bool


STATEMENT_TASK_OUTPUTS = sqlalchemy.sql.text("""
  SELECT prompt_id, system_id, text, word1, word2, headline, url, prompt
  FROM outputs NATURAL JOIN prompts
  WHERE task = :task AND phase_id = :phase_id
""")

STATEMENT_SYSTEM_NON_SKIP_VOTE_COUNTS = sqlalchemy.sql.text("""
  SELECT system_id, COUNT(*) AS count
  FROM (
    SELECT system_id_a AS system_id FROM votes NATURAL JOIN prompts
    WHERE vote != 'n' AND task = :task AND phase_id = :phase_id
    UNION ALL
    SELECT system_id_b AS system_id FROM votes NATURAL JOIN prompts
    WHERE vote != 'n' AND task = :task AND phase_id = :phase_id
  ) t GROUP BY system_id
""")

STATEMENT_PROMPT_NON_SKIP_VOTE_COUNTS = sqlalchemy.sql.text("""
  SELECT prompt_id, COUNT(*) as count
  FROM prompts NATURAL JOIN votes
  WHERE vote != 'n' AND task = :task AND phase_id = :phase_id
  GROUP BY prompt_id
""")

STATEMENT_SESSION_OUTPUT_VOTE_COUNTS = sqlalchemy.sql.text("""
  SELECT prompt_id, system_id, COUNT(*) AS count
  FROM (
    SELECT prompt_id, system_id_a AS system_id
    FROM votes NATURAL JOIN prompts
    WHERE session_id = :session_id AND task = :task AND phase_id = :phase_id
    UNION
    SELECT prompt_id, system_id_b AS system_id
    FROM votes NATURAL JOIN prompts
    WHERE session_id = :session_id AND task = :task AND phase_id = :phase_id
  ) t GROUP BY prompt_id, system_id
""")

STATEMENT_ADD_VOTE = sqlalchemy.sql.text("""
INSERT INTO votes (prompt_id, system_id_a, system_id_b, session_id, vote, date, is_offensive_a, is_offensive_b)
VALUES (:prompt_id, :system_id_a, :system_id_b, :session_id, :vote, NOW(), :is_offensive_a, :is_offensive_b)
ON DUPLICATE KEY UPDATE prompt_id = prompt_id
""")
STATEMENT_SESSION_VOTE_COUNT = sqlalchemy.sql.text(
    "SELECT COUNT(*) FROM votes v WHERE session_id = :session_id AND (NOT :without_skips OR vote != 'n')"
)
STATEMENT_VOTE_COUNT = sqlalchemy.sql.text("SELECT COUNT(*) FROM votes WHERE NOT :without_skips OR vote != 'n'")
STATEMENT_PROLIFIC_CONSENT = sqlalchemy.sql.text(
    "INSERT INTO prolific (session_id) VALUES (:session_id) ON DUPLICATE KEY UPDATE session_id = session_id"
)
STATEMENT_PROLIFIC_FINISH = sqlalchemy.sql.text(
    "UPDATE prolific SET finish_date = :finish_date, comments = :comments WHERE session_id = :session_id"
)
STATEMENT_SESSION_COUNT = sqlalchemy.sql.text(
    "SELECT COUNT(DISTINCT v.session_id) FROM votes v WHERE NOT :without_skips OR vote != 'n'"
)
STATEMENT_HISTOGRAM = sqlalchemy.sql.text("""
WITH
  prompt_counts AS (
    SELECT
      COUNT(votes.prompt_id) c
    FROM
      prompts
      LEFT JOIN votes ON prompts.prompt_id = votes.prompt_id
    GROUP BY prompts.prompt_id
  )
SELECT c, COUNT(*) as freq FROM prompt_counts GROUP BY c ORDER BY c
""")
STATEMENT_VOTE_COUNT_PER_CATEGORY = sqlalchemy.sql.text("SELECT vote, COUNT(*) FROM votes GROUP BY vote ORDER BY vote")


@asynccontextmanager
async def create_engine() -> AsyncGenerator[sqlalchemy.ext.asyncio.AsyncEngine]:
    engine = sqlalchemy.ext.asyncio.create_async_engine(
        f"mysql+asyncmy://{os.environ['DB_USER']}:{os.environ['DB_PASS']}@{os.environ['DB_HOST']}/{os.environ['DB_NAME']}",
        pool_size=10,
        pool_recycle=3600,
        pool_pre_ping=True,
    )
    try:
        yield engine
    finally:
        await engine.dispose()


def _create_battle_with_prompt(
    prompt: Prompt, system_id_a: str, text_a: str, system_id_b: str, text_b: str, randomly_swap_systems: bool = True
) -> Battle:
    output_a = Output(prompt=prompt, system=System(id=system_id_a), text=text_a)
    output_b = Output(prompt=prompt, system=System(id=system_id_b), text=text_b)

    if randomly_swap_systems and random.random() < 0.5:
        output_a, output_b = output_b, output_a

    return Battle(output_a=output_a, output_b=output_b)


def _battle_row_to_object(
    row: tuple[str, str | None, str | None, str | None, str | None, str | None, str, str, str, str],
    randomly_swap_systems: bool = True,
) -> Battle:
    prompt_id, word1, word2, headline, url, prompt_text, system_id_a, text_a, system_id_b, text_b = row
    prompt = Prompt(id=prompt_id, word1=word1, word2=word2, headline=headline, url=url, prompt=prompt_text)
    return _create_battle_with_prompt(
        prompt, system_id_a, text_a, system_id_b, text_b, randomly_swap_systems=randomly_swap_systems
    )


def _async_cached[**P, R](
    cache: MutableMapping[Any, R],
    key: Callable[..., Any] = hashkey,
) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R]]]:
    def decorator(func: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        lock = asyncio.Lock()

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            k = key(*args, **kwargs)
            async with lock:
                if (val := cache.get(k)) is not None:
                    return val
                val = await func(*args, **kwargs)
                cache[k] = val
                return val

        return wrapper

    return decorator


_task_outputs_cache: TTLCache[
    Any,
    tuple[frozendict[str, Prompt], frozendict[str, tuple[tuple[str, str], ...]]],
] = TTLCache(maxsize=32, ttl=300)


@_async_cached(cache=_task_outputs_cache)
async def _get_task_prompts_and_outputs(
    engine: sqlalchemy.ext.asyncio.AsyncEngine,
    phase_id: int,
    task: Task,
) -> tuple[frozendict[str, Prompt], frozendict[str, tuple[tuple[str, str], ...]]]:
    async with engine.connect() as connection:
        outputs_cursor = await connection.execute(STATEMENT_TASK_OUTPUTS, {"phase_id": phase_id, "task": task})
        raw_prompt_id_to_prompt: dict[str, Prompt] = {}
        raw_prompt_id_to_outputs: dict[str, list[tuple[str, str]]] = defaultdict(list)
        for prompt_id, system_id, text, word1, word2, headline, url, prompt_text in outputs_cursor:
            raw_prompt_id_to_prompt.setdefault(
                prompt_id,
                Prompt(id=prompt_id, word1=word1, word2=word2, headline=headline, url=url, prompt=prompt_text),
            )
            raw_prompt_id_to_outputs[prompt_id].append((system_id, text))
    # We use `frozendict` and `tuple` as read-only structures to ensure cached data isn't modified by mistake.
    prompt_id_to_prompt: frozendict[str, Prompt] = frozendict(raw_prompt_id_to_prompt)
    prompt_id_to_outputs: frozendict[str, tuple[tuple[str, str], ...]] = frozendict(
        {prompt_id: tuple(outputs) for prompt_id, outputs in raw_prompt_id_to_outputs.items()}
    )
    return prompt_id_to_prompt, prompt_id_to_outputs


async def random_least_voted_unseen_battles(  # "unseen" means unvoted by the session.
    engine: sqlalchemy.ext.asyncio.AsyncEngine,
    phase_id: int,
    session_id: str,
    task: Task,
    batch_size: int,
    ignored_output_ids: Iterable[tuple[str, str]] = (),
    required_system_ids: Collection[str] = (),
) -> AsyncIterator[Battle]:
    """Returns an iterator with a random subsample of the top `batch_size` least-voted outputs,
    and unvoted by the session, each paired in a battle with a random other unvoted output for the same prompt.

    This algorithm attempts to reach a compromise between a balanced system coverage, a balanced prompt coverage,
    and diversity for the session. The implementation works as follows.
    For each battle in the return batch, given a phase and a task, pick an output A (prompt-system pair) for it that:

    1. It's unvoted by the session (if they were all voted, consider the least voted one).
    2. Among those, its system is the least non-skip-voted overall.
    3. Among those, its prompt is unvoted so far by the session (if they were all voted, consider the least voted one).
    4. Among those, its prompt is the least non-skip-voted overall.

    Then, pair this output A with another output B for the same prompt for the battle such that:

    1. B's system is different from A's.
    2. B's text is different from A's.
    3. It's unvoted by the session (if they were all voted, consider the least voted one).

    For the choice of A and B, this implementation breaks ties randomly.

    After each chosen battle, and before choosing the next one, we simulate as if it was voted by the session
    to increase the diversity.

    The outputs from `ignored_output_ids` are considered voted for the sake of this algorithm.
    Otherwise, we may yield battles that repeat their prompts (but not their outputs).

    If `required_system_ids` is non-empty, every battle has at least one system from it: output A is only picked
    among the outputs of those systems (the rules above apply within them), while B can be from any other system.
    The battle's sides are still randomly swapped. Note that this restricts the prompts to the ones that
    have an output from these systems, and if none does, no battles are yielded.

    Note: we don't care if a session already voted the battle A-B. If this battle was chosen, then it means that
    a session has voted all outputs already, which is an unlikely scenario. And it's also unlikely to arrive to this
    scenario, in which the session already voted for a battle given that it already voted for each of its outputs
    (in some battle).
    """
    common_query_kwargs = {"phase_id": phase_id, "task": task}

    async with engine.connect() as connection:
        (
            (prompt_id_to_prompt, prompt_id_to_outputs),
            system_non_skip_vote_counts_cursor,
            prompt_non_skip_vote_counts_cursor,
            session_output_vote_counts_cursor,
        ) = await asyncio.gather(
            _get_task_prompts_and_outputs(engine, phase_id, task),
            connection.execute(STATEMENT_SYSTEM_NON_SKIP_VOTE_COUNTS, common_query_kwargs),
            connection.execute(STATEMENT_PROMPT_NON_SKIP_VOTE_COUNTS, common_query_kwargs),
            connection.execute(STATEMENT_SESSION_OUTPUT_VOTE_COUNTS, {"session_id": session_id, **common_query_kwargs}),
        )

    system_id_to_non_skip_vote_count: dict[str, int] = defaultdict(int)
    system_id_to_non_skip_vote_count.update(iter(system_non_skip_vote_counts_cursor))

    prompt_id_to_non_skip_vote_count: dict[str, int] = defaultdict(int)
    prompt_id_to_non_skip_vote_count.update(iter(prompt_non_skip_vote_counts_cursor))

    session_voted_outputs: dict[tuple[str, str], int] = defaultdict(int)
    session_voted_outputs.update(
        ((prompt_id, system_id), count) for prompt_id, system_id, count in session_output_vote_counts_cursor
    )

    session_voted_prompts: dict[str, int] = defaultdict(int)
    for (prompt_id, _), count in session_voted_outputs.items():
        session_voted_prompts[prompt_id] += count
    # We fix the double-counting, because the original dict came from outputs,
    # which were counted based on battles (which have 2 outputs).
    for prompt_id in session_voted_prompts:
        session_voted_prompts[prompt_id] //= 2

    # We consider the ignored output IDs as voted, as they are pending in the buffer of the client.
    # Otherwise, we may yield battles that repeat their prompts (but not their outputs).
    for prompt_id, system_id in ignored_output_ids:
        session_voted_outputs[(prompt_id, system_id)] += 1
        system_id_to_non_skip_vote_count[system_id] += 1
        session_voted_prompts[prompt_id] += 1
        prompt_id_to_non_skip_vote_count[prompt_id] += 1

    while batch_size > 0:
        candidate_outputs = [
            (
                session_voted_outputs[(prompt_id, system_id)],
                system_id_to_non_skip_vote_count[system_id],
                session_voted_prompts[prompt_id],
                prompt_id_to_non_skip_vote_count[prompt_id],
                prompt_id,
                system_id,
                text,
            )
            for prompt_id, outputs in prompt_id_to_outputs.items()
            for system_id, text in outputs
            if not required_system_ids or system_id in required_system_ids
        ]

        random.shuffle(candidate_outputs)
        # We don't do top-k because some candidates may not have partners.
        #
        # We don't use a priority queue because we don't know how to set a key function to `heapq.heapify`
        # and how to break ties randomly.
        candidate_outputs.sort(key=lambda c: (c[0], c[1], c[2], c[3]))
        candidate_output_queue = deque(candidate_outputs)

        while candidate_output_queue:
            _, _, _, _, prompt_id, system_id_a, text_a = candidate_output_queue.popleft()

            if partner_outputs := [
                (session_voted_outputs[(prompt_id, system_id)], system_id, text)
                for system_id, text in prompt_id_to_outputs[prompt_id]
                if system_id != system_id_a and text != text_a
            ]:
                random.shuffle(partner_outputs)
                _, system_id_b, text_b = min(partner_outputs, key=lambda p: p[0])

                prompt = prompt_id_to_prompt[prompt_id]

                yield _create_battle_with_prompt(prompt, system_id_a, text_a, system_id_b, text_b)

                # We simulate as if the yielded battle was non-skip-voted to increase the diversity:

                session_voted_outputs[(prompt_id, system_id_a)] += 1
                session_voted_outputs[(prompt_id, system_id_b)] += 1

                system_id_to_non_skip_vote_count[system_id_a] += 1
                system_id_to_non_skip_vote_count[system_id_b] += 1

                session_voted_prompts[prompt_id] += 1

                prompt_id_to_non_skip_vote_count[prompt_id] += 1

                batch_size -= 1

                break
        else:
            break


async def battles_with_same_text(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task
) -> AsyncIterator[Battle]:
    """Returns an iterator with the battles with the same text."""
    async with engine.connect() as connection:
        for row in await connection.execute(
            sqlalchemy.sql.text("""
                    SELECT
                      prompts.prompt_id,
                      word1,
                      word2,
                      headline,
                      url,
                      prompt,
                      outputs_a.system_id AS system_id_a,
                      outputs_a.text AS text_a,
                      outputs_b.system_id AS system_id_b,
                      outputs_b.text AS text_b
                    FROM
                      prompts
                      NATURAL JOIN outputs AS outputs_a
                      JOIN outputs AS outputs_b
                        ON (
                          outputs_b.prompt_id = outputs_a.prompt_id
                          AND outputs_b.system_id > outputs_a.system_id  -- We avoid repeated battles.
                        )
                    WHERE
                      task = :task
                      AND phase_id = :phase_id
                      AND outputs_a.text = outputs_b.text
                """),
            {"task": task, "phase_id": phase_id},
        ):
            yield _battle_row_to_object(row, randomly_swap_systems=False)


async def get_votes_for_battles_with_the_same_text(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task
) -> AsyncIterator[Vote]:
    """Return tie votes for any possible battle with the same text."""
    async for battle in battles_with_same_text(engine, phase_id, task):
        yield Vote(
            battle,
            session_id="<placeholder>",
            vote="t",
            date=datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC),
            is_offensive_a=False,
            is_offensive_b=False,
        )


async def add_vote(
    engine: sqlalchemy.ext.asyncio.AsyncEngine,
    session_id: str,
    prompt_id: str,
    system_id_a: str,
    system_id_b: str,
    vote: VoteString,
    is_offensive_a: bool,
    is_offensive_b: bool,
) -> None:
    """Adds a vote for a battle ID by a determined session."""
    async with engine.begin() as connection:
        await connection.execute(
            STATEMENT_ADD_VOTE,
            {
                "prompt_id": prompt_id,
                "system_id_a": system_id_a,
                "system_id_b": system_id_b,
                "session_id": session_id,
                "vote": vote,
                "is_offensive_a": is_offensive_a,
                "is_offensive_b": is_offensive_b,
            },
        )


async def get_votes_for_scoring(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task, excluded_session_ids: Iterable[str] = ()
) -> AsyncIterator[Vote]:
    """Returns the votes for a given phase ID and task to score the systems."""
    excluded_session_ids = tuple(excluded_session_ids)

    if not excluded_session_ids:  # When empty, the SQL syntax breaks, so we have to put something.
        excluded_session_ids = ("__PLACEHOLDER__",)

    async with engine.connect() as connection:
        for (
            prompt_id,
            system_id_a,
            system_id_b,
            session_id,
            vote,
            date,
            is_offensive_a,
            is_offensive_b,
        ) in await connection.execute(
            sqlalchemy.sql.text("""
                WITH votes_and_prompts AS (
                  SELECT
                    prompt_id,
                    system_id_a,
                    system_id_b,
                    session_id,
                    vote,
                    date,
                    is_offensive_a,
                    is_offensive_b
                  FROM
                    votes v
                    NATURAL JOIN prompts
                  WHERE
                    task = :task
                    AND phase_id = :phase_id
                    AND v.vote != 'n'
                    AND session_id NOT IN :excluded_session_ids
                ), systems_a AS (
                  SELECT DISTINCT system_id_a FROM votes_and_prompts
                ), systems_b AS (
                  SELECT DISTINCT system_id_b FROM votes_and_prompts
                )
                SELECT
                  prompt_id,
                  v.system_id_a,
                  v.system_id_b,
                  session_id,
                  vote,
                  date,
                  is_offensive_a,
                  is_offensive_b
                FROM
                  votes_and_prompts v
                  -- We only want the votes from those systems that appear at least once on each side of the votes.
                  -- Otherwise, it causes issues in the scoring calculation.
                  -- And it'd also mean the system has too few votes.
                  JOIN systems_b ON (v.system_id_a = systems_b.system_id_b)
                  JOIN systems_a ON (v.system_id_b = systems_a.system_id_a)
            """),
            {"task": task, "phase_id": phase_id, "excluded_session_ids": excluded_session_ids},
        ):
            prompt = Prompt(id=prompt_id, headline="<placeholder>")
            yield Vote(
                battle=Battle(
                    output_a=Output(prompt=prompt, system=System(id=system_id_a), text=None),  # ty: ignore[invalid-argument-type]
                    output_b=Output(prompt=prompt, system=System(id=system_id_b), text=None),  # ty: ignore[invalid-argument-type]
                ),
                session_id=session_id,
                vote=vote,
                date=date,
                is_offensive_a=is_offensive_a,
                is_offensive_b=is_offensive_b,
            )


class VoteCount(NamedTuple):
    """How many votes there are for a vote option in a battle between two systems, and when the last one was cast."""

    system_id_a: str
    system_id_b: str
    vote: VoteString
    count: int
    last_date: datetime.datetime | str | None


async def get_vote_counts_for_scoring(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task, excluded_session_ids: Iterable[str] = ()
) -> list[VoteCount]:
    """Returns the non-skip votes for a given phase ID and task, grouped by systems and vote.

    It's what is needed to score the systems without reading the votes one by one.
    """
    excluded_session_ids = tuple(excluded_session_ids)

    if not excluded_session_ids:  # When empty, the SQL syntax breaks, so we have to put something.
        excluded_session_ids = ("__PLACEHOLDER__",)

    async with engine.connect() as connection:
        return [
            VoteCount(*row)
            for row in await connection.execute(
                sqlalchemy.sql.text("""
                    SELECT system_id_a, system_id_b, vote, COUNT(*) AS count, MAX(date) AS last_date
                    FROM votes v NATURAL JOIN prompts
                    WHERE
                      task = :task
                      AND phase_id = :phase_id
                      AND v.vote != 'n'
                      AND session_id NOT IN :excluded_session_ids
                    GROUP BY system_id_a, system_id_b, vote
                """),
                {"task": task, "phase_id": phase_id, "excluded_session_ids": excluded_session_ids},
            )
        ]


async def get_same_text_battle_counts(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task
) -> list[tuple[str, str, int]]:
    """Returns how many battles with the same text there are between each pair of systems (the first one is the lowest
    by ID), for a given phase ID and task.
    """
    async with engine.connect() as connection:
        return [
            (system_id_a, system_id_b, int(count))
            for system_id_a, system_id_b, count in await connection.execute(
                sqlalchemy.sql.text("""
                    SELECT outputs_a.system_id AS system_id_a, outputs_b.system_id AS system_id_b, COUNT(*) AS count
                    FROM
                      prompts
                      NATURAL JOIN outputs AS outputs_a
                      JOIN outputs AS outputs_b
                        ON (
                          outputs_b.prompt_id = outputs_a.prompt_id
                          AND outputs_b.system_id > outputs_a.system_id  -- We avoid repeated battles.
                        )
                    WHERE
                      task = :task
                      AND phase_id = :phase_id
                      AND outputs_a.text = outputs_b.text
                    GROUP BY outputs_a.system_id, outputs_b.system_id
                """),
                {"task": task, "phase_id": phase_id},
            )
        ]


async def get_session_ids(engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task) -> AsyncIterator[str]:
    """Returns all the session IDs for a given phase ID and task."""
    async with engine.connect() as connection:
        for (session_id,) in await connection.execute(
            sqlalchemy.sql.text(
                "SELECT DISTINCT session_id FROM votes NATURAL JOIN prompts WHERE task = :task AND phase_id = :phase_id"
            ),
            {"task": task, "phase_id": phase_id},
        ):
            yield session_id


async def get_systems(engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task) -> AsyncIterator[str]:
    """Returns all the systems for a given phase ID and task."""
    async with engine.connect() as connection:
        for (system_id,) in await connection.execute(
            sqlalchemy.sql.text(
                "SELECT DISTINCT system_id FROM outputs NATURAL JOIN prompts"
                " WHERE task = :task AND phase_id = :phase_id"
            ),
            {"task": task, "phase_id": phase_id},
        ):
            yield system_id


async def _get_votes_per_system(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task, excluded_session_ids: Iterable[str] = ()
) -> AsyncIterator[tuple[str, int]]:
    """Returns the non-skip votes per system for a given phase ID and task. If a system has no votes, it may not be part
    of the output.
    """
    excluded_session_ids = tuple(excluded_session_ids)

    if not excluded_session_ids:  # When empty, the SQL syntax breaks, so we have to put something.
        excluded_session_ids = ("__PLACEHOLDER__",)

    async with engine.connect() as connection:
        for row in await connection.execute(
            sqlalchemy.sql.text("""
                SELECT system_id, COUNT(*) AS count
                FROM (
                  SELECT system_id_a AS system_id
                  FROM votes NATURAL JOIN prompts
                  WHERE
                    task = :task
                    AND phase_id = :phase_id
                    AND vote != 'n'
                    AND session_id NOT IN :excluded_session_ids
                  UNION ALL
                  SELECT system_id_b AS system_id
                  FROM votes NATURAL JOIN prompts
                  WHERE
                    task = :task
                    AND phase_id = :phase_id
                    AND vote != 'n'
                    AND session_id NOT IN :excluded_session_ids
                ) t
                GROUP BY system_id
                ORDER BY count DESC
            """),
            {"task": task, "phase_id": phase_id, "excluded_session_ids": excluded_session_ids},
        ):
            yield row


async def get_votes_per_system(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_id: int, task: Task, excluded_session_ids: Iterable[str] = ()
) -> dict[str, int]:
    """Returns the non-skip votes per system for a given phase ID and task."""
    system_id_to_vote_count: dict[str, int] = {}
    async for system_id, vote_count in _get_votes_per_system(engine, phase_id, task, excluded_session_ids):
        system_id_to_vote_count[system_id] = vote_count

    # Some systems may not be part of the output as there are no votes for them:
    async for system_id in get_systems(engine, phase_id, task):
        system_id_to_vote_count.setdefault(system_id, 0)

    return system_id_to_vote_count


async def get_tasks_with_outputs_from_systems(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, system_ids: Collection[str]
) -> frozenset[tuple[int, Task]]:
    """Returns the (phase ID, task) pairs that have at least one output from any of the given systems."""
    if not system_ids:
        return frozenset()
    async with engine.connect() as connection:
        return frozenset(
            (phase_id, task)
            for phase_id, task in await connection.execute(
                sqlalchemy.sql.text("""
                    SELECT DISTINCT phase_id, task
                    FROM outputs NATURAL JOIN prompts
                    WHERE system_id IN :system_ids
                """).bindparams(sqlalchemy.bindparam("system_ids", expanding=True)),
                {"system_ids": list(system_ids)},
            )
        )


async def get_votes_per_session(
    engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_ids: Collection[int]
) -> dict[str, int]:
    """Returns the non-skip votes per session for the given phase IDs."""
    async with engine.connect() as connection:
        return dict(
            iter(
                await connection.execute(
                    sqlalchemy.sql.text("""
                        SELECT session_id, COUNT(*) AS count
                        FROM votes NATURAL JOIN prompts
                        WHERE phase_id IN :phase_ids AND vote != 'n'
                        GROUP BY session_id
                        ORDER BY count DESC
                    """).bindparams(sqlalchemy.bindparam("phase_ids", expanding=True)),
                    {"phase_ids": list(phase_ids)},
                )
            )
        )


async def session_vote_count_without_skips(engine: sqlalchemy.ext.asyncio.AsyncEngine, session_id: str) -> int:
    """Returns the vote count for a given session ID for any phase, including skips."""
    async with engine.connect() as connection:
        return (
            await connection.execute(STATEMENT_SESSION_VOTE_COUNT, {"session_id": session_id, "without_skips": True})
        ).one()[0]


async def vote_count_without_skips(engine: sqlalchemy.ext.asyncio.AsyncEngine) -> int:
    """Returns the vote count for any phase, not including skips."""
    async with engine.connect() as connection:
        return (await connection.execute(STATEMENT_VOTE_COUNT, {"without_skips": True})).one()[0]


async def get_task_vote_metadata(
    engine: sqlalchemy.ext.asyncio.AsyncEngine,
    phase_id: int,
    task: Task,
    excluded_session_ids: Iterable[str] = (),
) -> tuple[int, datetime.datetime | str | None, int, int]:
    """Returns the total non-skip vote count, latest vote timestamp, vote checksum, and output count for a task."""
    excluded_session_ids = tuple(excluded_session_ids)
    if not excluded_session_ids:
        excluded_session_ids = ("__PLACEHOLDER__",)
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                sqlalchemy.sql.text("""
                    SELECT
                        COUNT(*),
                        MAX(date),
                        COALESCE(SUM(CASE vote WHEN 'a' THEN 1 WHEN 'b' THEN 2 WHEN 't' THEN 3 ELSE 4 END), 0)
                    FROM votes v
                    NATURAL JOIN prompts
                    WHERE task = :task
                      AND phase_id = :phase_id
                      AND v.vote != 'n'
                      AND session_id NOT IN :excluded_session_ids
                """),
                {"task": task, "phase_id": phase_id, "excluded_session_ids": excluded_session_ids},
            )
        ).one()
        output_count = (
            await connection.execute(
                sqlalchemy.sql.text("""
                    SELECT COUNT(*)
                    FROM outputs
                    NATURAL JOIN prompts
                    WHERE task = :task AND phase_id = :phase_id
                """),
                {"task": task, "phase_id": phase_id},
            )
        ).one()[0]
        return int(row[0]), row[1], int(row[2]), int(output_count)


async def get_votes_csv(engine: sqlalchemy.ext.asyncio.AsyncEngine, phase_ids: Collection[int]) -> str:
    """Returns the votes for the given phase IDs with all associated information formatted as CSV."""
    async with engine.connect() as connection:
        cursor = await connection.execute(
            sqlalchemy.sql.text("""
                SELECT
                  *
                FROM
                  votes
                  NATURAL JOIN prompts
                  JOIN outputs o_a ON (votes.prompt_id = o_a.prompt_id AND votes.system_id_a = o_a.system_id)
                  JOIN outputs o_b ON (votes.prompt_id = o_b.prompt_id AND votes.system_id_b = o_b.system_id)
                WHERE
                  phase_id IN :phase_ids
                ORDER BY
                  session_id,
                  date
            """).bindparams(sqlalchemy.bindparam("phase_ids", expanding=True)),
            {"phase_ids": list(phase_ids)},
        )
        rows = cursor.fetchall()
        if not rows:
            return os.linesep

        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator=os.linesep)
        writer.writerow(cursor.keys())
        writer.writerows(rows)
        return buf.getvalue()


async def prolific_consent(engine: sqlalchemy.ext.asyncio.AsyncEngine, session_id: str) -> None:
    """Sets the current time as the consent date for the prolific session ID."""
    async with engine.begin() as connection:
        await connection.execute(STATEMENT_PROLIFIC_CONSENT, {"session_id": session_id})


async def prolific_finish(engine: sqlalchemy.ext.asyncio.AsyncEngine, session_id: str, comments: str) -> None:
    """Sets the current time as the finish date and the given comments for the prolific session ID."""
    async with engine.begin() as connection:
        await connection.execute(
            STATEMENT_PROLIFIC_FINISH,
            {"session_id": session_id, "finish_date": datetime.datetime.now(datetime.UTC), "comments": comments},
        )


async def stats(engine: sqlalchemy.ext.asyncio.AsyncEngine) -> MutableMapping[str, Any]:
    """Returns the vote count, vote count without skips, vote count histogram, and votes per category.

    The results consider all phases.
    """
    async with engine.connect() as connection:
        result: dict[str, Any] = {
            "votes": (await connection.execute(STATEMENT_VOTE_COUNT, {"without_skips": False})).one()[0],
            "sessions": (await connection.execute(STATEMENT_SESSION_COUNT, {"without_skips": False})).one()[0],
            "histogram": dict(iter(await connection.execute(STATEMENT_HISTOGRAM))),
            "votes-per-category": dict(iter(await connection.execute(STATEMENT_VOTE_COUNT_PER_CATEGORY))),
            "votes-without-skips": (await connection.execute(STATEMENT_VOTE_COUNT, {"without_skips": True})).one()[0],
            "sessions-without-skips": (
                await connection.execute(STATEMENT_SESSION_COUNT, {"without_skips": True})
            ).one()[0],
        }

    for category in VOTE_CHOICES:
        result["votes-per-category"].setdefault(category, 0)

    return result
