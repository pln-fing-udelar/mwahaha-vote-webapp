#!/usr/bin/env -S uv run --script --extra scripts --env-file ../.env
"""A script that ingests all submissions from CodaBench and any submission manually set under `submissions/`.

The submissions that were already ingested are skipped.
"""

lazy import argparse
lazy import asyncio
lazy import dataclasses
lazy import datetime
lazy import logging
lazy import os
lazy import zipfile
lazy from collections.abc import Collection, Iterator

lazy import pandas as pd
lazy from tqdm.auto import tqdm

lazy import mwahahavote.database
lazy from ingestion.codabench import Submission, list_submissions
lazy from ingestion.submission import ingest_submission, list_ingested_system_tasks, print_stats
lazy from mwahahavote.config import (
    ACTIVE_COMPETITION,
    COMPETITION_CHOICES,
    CompetitionConfig,
    get_competition,
    is_only_latest_submission_per_user,
)
lazy from mwahahavote.database import Task


def available_tasks_in_file(path: str, competition: CompetitionConfig | None = None) -> Iterator[Task]:
    if competition is None:
        competition = ACTIVE_COMPETITION
    with zipfile.ZipFile(path) as zip_file:
        base_names = {os.path.basename(name) for name in zip_file.namelist()}
        for task in sorted(competition.task_choices):
            if f"task-{task}.tsv" in base_names or f"{task}.tsv" in base_names:
                yield task


def _collect_codabench_submissions(competition: CompetitionConfig | None = None) -> list[Submission]:
    if competition is None:
        competition = ACTIVE_COMPETITION
    print("Obtaining the list of all CodaBench submissions so far… ", end="")
    all_submissions = sorted(
        list_submissions(
            competition_id=competition.codabench_competition_id,
            phase_id=competition.phase_id,
            competition=competition,
        )
    )
    print("✅")

    print_stats(all_submissions, competition=competition)

    return [
        dataclasses.replace(
            submission,
            tasks=[
                task for task, test_passed in zip(submission.tasks, submission.tests_passed, strict=True) if test_passed
            ],
            tests_passed=[True] * sum(submission.tests_passed),
        )
        for submission in all_submissions
        if not submission.is_deleted and any(submission.tests_passed)
    ]


def _collect_manual_submissions(
    competition: CompetitionConfig | None = None, submissions_dir: str = "submissions"
) -> list[Submission]:
    if competition is None:
        competition = ACTIVE_COMPETITION
    if not os.path.isdir(submissions_dir):
        return []

    manual_submissions: list[Submission] = []
    for filename in sorted(os.listdir(submissions_dir)):
        path = os.path.join(submissions_dir, filename)
        if not os.path.isfile(path):
            continue
        if filename.endswith(".zip"):
            tasks = list(available_tasks_in_file(path, competition))
            if tasks:
                manual_submissions.append(
                    Submission(
                        id=len(manual_submissions),
                        user=os.path.splitext(filename)[0],
                        date=datetime.datetime.now(datetime.UTC),
                        tasks=tasks,
                        tests_passed=[True] * len(tasks),
                        is_deleted=False,
                        path_or_url=path,
                        system_id_override=os.path.splitext(filename)[0],
                    )
                )
        elif filename.endswith(".tsv"):
            manual_submissions.append(
                Submission(
                    id=len(manual_submissions),
                    user=os.path.splitext(filename)[0],
                    date=datetime.datetime.now(datetime.UTC),
                    tasks=list(competition.task_choices),
                    tests_passed=[True] * len(competition.task_choices),
                    is_deleted=False,
                    path_or_url=path,
                    system_id_override=os.path.splitext(filename)[0],
                )
            )
    return manual_submissions


def _filter_submissions_to_ingest(
    submissions: list[Submission],
    only_latest_per_user: bool,
    ignored_users: frozenset[str] = frozenset(),
) -> list[Submission]:
    if ignored_users:
        submissions = [s for s in submissions if s.user not in ignored_users and s.system_id not in ignored_users]

    if only_latest_per_user:
        submissions_to_ingest: list[Submission] = []
        users: set[str] = set()
        for submission in reversed(submissions):
            if submission.user not in users:
                users.add(submission.user)
                submissions_to_ingest.append(submission)
        print(
            f"Left only the latest submission from each user, "
            f"resulting in {len(submissions_to_ingest)} submissions to ingest.\n"
        )
        return submissions_to_ingest

    print(f"Keeping each submission for each user, resulting in {len(submissions)} submissions to ingest.\n")
    return list(submissions)


def _print_ingestion_results(
    submissions_to_ingest: list[Submission],
    skipped: set[Submission],
    successful: set[Submission],
    affected_rows: int,
    competition: CompetitionConfig | None = None,
) -> None:
    if competition is None:
        competition = ACTIVE_COMPETITION
    print()

    if skipped:
        print(
            f"{len(skipped)}/{len(submissions_to_ingest)} submissions were skipped because"
            " they were already ingested before.\n"
        )

    attempted = set(submissions_to_ingest) - skipped

    if successful:
        print(f"The following {len(successful)}/{len(attempted)} new submissions ingested successfully:")
        for submission in sorted(successful):
            print(f"- {submission}")
        print(f"\n{affected_rows} affected rows.\n")

    if failed := attempted - successful:
        print(f"The following {len(failed)}/{len(attempted)} new submissions failed to be ingested:")
        for submission in sorted(failed):
            print(f"- {submission}")
        print()

    print("Final stats after ingestion:")
    print_stats(submissions_to_ingest, competition=competition)

    print(
        pd.DataFrame(
            {
                "user": submission.user,
                **{task: (task in submission.tasks) for task in sorted(competition.task_choices)},
            }
            for submission in sorted(submissions_to_ingest, key=lambda s: s.user)
        )
    )


async def async_main(
    only_latest_per_user: bool | None = None,
    competition: CompetitionConfig | None = None,
    prompt_ids: Collection[str] | None = None,
    submissions_dir: str = "submissions",
    only_manual: bool = False,
) -> None:
    if competition is None:
        competition = ACTIVE_COMPETITION

    # We sort them so they are ingested in order
    # so that the latest submission per user per task is the one that remains.

    if only_latest_per_user is None:
        only_latest_per_user = is_only_latest_submission_per_user(competition)

    valid_submissions: list[Submission] = []

    if competition.allow_codabench and not only_manual:
        valid_submissions.extend(_collect_codabench_submissions(competition))

    manual_submissions = _collect_manual_submissions(competition, submissions_dir)
    valid_submissions.extend(manual_submissions)
    print(f"Obtained {len(manual_submissions)} manual submissions placed under `{submissions_dir}`.\n")

    submissions_to_ingest = _filter_submissions_to_ingest(
        valid_submissions, only_latest_per_user, competition.ignored_users
    )

    async with mwahahavote.database.create_engine() as engine:
        # A system can be ingested in several steps, each with different tasks. We skip the tasks already ingested.
        already_ingested_system_tasks = await list_ingested_system_tasks(engine, competition.phase_id)

        affected_rows = 0
        successful: set[Submission] = set()
        skipped: set[Submission] = set()

        for submission in tqdm(submissions_to_ingest, desc="Ingesting submissions", unit="submission"):
            pending_tasks = [
                task for task in submission.tasks if (submission.system_id, task) not in already_ingested_system_tasks
            ]
            if not pending_tasks:
                skipped.add(submission)
            else:
                # noinspection PyBroadException
                try:
                    affected_rows += await ingest_submission(
                        engine,
                        competition.phase_id,
                        dataclasses.replace(submission, tasks=pending_tasks, tests_passed=[True] * len(pending_tasks)),
                        system_exists_ok=True,
                        prompt_ids=prompt_ids,
                    )
                    successful.add(submission)
                except Exception:
                    logging.exception(f"Failed to ingest the submission '{submission}'. See below.")

        _print_ingestion_results(submissions_to_ingest, skipped, successful, affected_rows, competition)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest submissions into the database.")
    parser.add_argument(
        "--competition",
        "-c",
        choices=COMPETITION_CHOICES,
        default=None,
        help=f"Competition to target (default: {ACTIVE_COMPETITION.id}, or $COMPETITION env var).",
    )
    parser.add_argument(
        "--all-submissions",
        "--each-submission",
        action="store_true",
        default=False,
        help="Ingest each submission for each user rather than only the latest.",
    )
    parser.add_argument(
        "--only-latest",
        action="store_true",
        default=False,
        help="Ingest only the latest submission for each user.",
    )
    parser.add_argument(
        "--prompt-ids-file",
        default=None,
        help="File with the prompt IDs (one per line) that each ingested submission must cover exactly,"
        " instead of all the prompts of the task. They must already be in the database.",
    )
    parser.add_argument(
        "--submissions-dir",
        default="submissions",
        help="Directory with the manual submissions (`.tsv` or `.zip` files) to ingest (default: %(default)s).",
    )
    parser.add_argument(
        "--manual-only",
        action="store_true",
        default=False,
        help="Ingest only the manual submissions from the submissions directory, without fetching from CodaBench.",
    )
    args, _ = parser.parse_known_args()

    prompt_ids = None
    if args.prompt_ids_file is not None:
        with open(args.prompt_ids_file, encoding="utf-8-sig") as file:
            prompt_ids = frozenset(line.strip() for line in file if line.strip())

    only_latest: bool | None = None
    if args.all_submissions:
        only_latest = False
    elif args.only_latest:
        only_latest = True

    competition = None if args.competition is None else get_competition(args.competition)
    asyncio.run(
        async_main(
            only_latest_per_user=only_latest,
            competition=competition,
            prompt_ids=prompt_ids,
            submissions_dir=args.submissions_dir,
            only_manual=args.manual_only,
        )
    )


if __name__ == "__main__":
    main()
