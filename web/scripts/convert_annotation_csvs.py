#!/usr/bin/env -S uv run --script --extra scripts --env-file ../.env
"""A script that converts CSV files with systems' outputs into the files that the ingestion scripts read.

The input is a directory or a `.zip` with CSV files with the columns `prompt_id`, `headline`, and `joke`, named:

- `votes-haha2026-<system>.csv`: HAHA 2026 task 3 (`t3`) outputs.
- `test-clean-annotations-<system>-<lang>.csv`: MWAHAHA outputs for the task `a-<lang>` (e.g., `a-en`).

For each competition that has files, it writes in `<output-dir>/<competition>/`:

- `submissions/`: one file per system. HAHA has `<system>.tsv`; MWAHAHA has `<system>.zip` with a `task-<task>.tsv` file
  for each language.
- `prompts/task3_test.tsv`: only for HAHA, with the prompts (as the headlines come from the CSVs).
- `prompt_ids.txt`: the IDs of the prompts that the systems cover,
  to use with `ingest_submissions.py --prompt-ids-file`.
"""

import re
lazy import argparse
lazy import csv
lazy import io
lazy import os
lazy import zipfile
lazy from collections import defaultdict
lazy from collections.abc import Iterable, Iterator
lazy from typing import IO

HAHA_FILENAME_PATTERN = re.compile(r"votes-haha2026-(?P<system>.+)\.csv")
MWAHAHA_FILENAME_PATTERN = re.compile(r"test-clean-annotations-(?P<system>.+)-(?P<lang>[a-z]{2})\.csv")

type Rows = dict[str, tuple[str, str]]
"""The headline and the joke of each prompt ID."""


def _clean(text: str) -> str:
    """Replaces the tabs and newlines (which would break the TSV files) with a space."""
    return re.sub(r"[\t\r\n]+", " ", text).strip()


def _read_csv_files(input_: str) -> Iterator[tuple[str, IO[str]]]:
    """Yields the base name and the text content of each CSV file in a directory or a `.zip`."""
    if zipfile.is_zipfile(input_):
        with zipfile.ZipFile(input_) as zip_file:
            for name in sorted(zip_file.namelist()):
                if name.endswith(".csv"):
                    yield (
                        os.path.basename(name),
                        io.TextIOWrapper(zip_file.open(name), encoding="utf-8-sig", newline=""),
                    )
    else:
        for name in sorted(os.listdir(input_)):
            if name.endswith(".csv"):
                with open(os.path.join(input_, name), encoding="utf-8-sig", newline="") as file:
                    yield name, file


def _read_rows(file: IO[str], name: str) -> Rows:
    reader = csv.DictReader(file)
    if not reader.fieldnames or not {"prompt_id", "headline", "joke"} <= set(reader.fieldnames):
        raise ValueError(f"The file '{name}' needs the columns `prompt_id`, `headline`, and `joke`.")
    rows: Rows = {}
    for row in reader:
        if row["prompt_id"] in rows:
            raise ValueError(f"The file '{name}' has the prompt ID '{row['prompt_id']}' more than once.")
        rows[row["prompt_id"]] = (_clean(row["headline"]), _clean(row["joke"]))
    return rows


def _tsv(header: tuple[str, str], rows: Iterable[tuple[str, str]]) -> str:
    """Writes the values as they are, as `ingest_prompts.py` reads the prompt files without quoting."""
    return "".join(f"{first}\t{second}\n" for first, second in [header, *rows])


def _submission_tsv(rows: Rows) -> str:
    """Writes the submission with CSV quoting, as the submission reader parses quotes.

    Otherwise, a joke that starts with a quote (e.g., `"Quoted": at the start`) would lose its quotes.
    """
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter="\t", lineterminator="\n")
    writer.writerow(("id", "text"))
    writer.writerows((prompt_id, joke) for prompt_id, (_, joke) in sorted(rows.items()))
    return buffer.getvalue()


def _write_text(path: str, text: str) -> None:
    with open(path, "w", encoding="utf-8", newline="") as file:
        file.write(text)


def _write_prompt_ids(path: str, prompt_ids: Iterable[str]) -> None:
    _write_text(path, "".join(f"{prompt_id}\n" for prompt_id in sorted(set(prompt_ids))))


def _write_haha(output_dir: str, systems: dict[str, Rows]) -> None:
    os.makedirs(os.path.join(output_dir, "submissions"), exist_ok=True)
    os.makedirs(os.path.join(output_dir, "prompts"), exist_ok=True)

    headlines: dict[str, str] = {}
    for system_id, rows in systems.items():
        _write_text(os.path.join(output_dir, "submissions", f"{system_id}.tsv"), _submission_tsv(rows))
        for prompt_id, (headline, _) in rows.items():
            if headlines.setdefault(prompt_id, headline) != headline:
                print(f"The headline of the prompt '{prompt_id}' differs for '{system_id}'. Keeping the first one.")

    _write_text(
        os.path.join(output_dir, "prompts", "task3_test.tsv"), _tsv(("id", "headline"), sorted(headlines.items()))
    )
    _write_prompt_ids(os.path.join(output_dir, "prompt_ids.txt"), headlines)
    print(f"HAHA: {len(systems)} systems and {len(headlines)} prompts written to '{output_dir}'.")


def _write_mwahaha(output_dir: str, systems: dict[str, dict[str, Rows]]) -> None:
    os.makedirs(os.path.join(output_dir, "submissions"), exist_ok=True)

    prompt_ids: set[str] = set()
    for system_id, tasks in systems.items():
        with zipfile.ZipFile(os.path.join(output_dir, "submissions", f"{system_id}.zip"), "w") as zip_file:
            for task, rows in sorted(tasks.items()):
                zip_file.writestr(f"task-{task}.tsv", _submission_tsv(rows).encode())
                prompt_ids.update(rows)

    _write_prompt_ids(os.path.join(output_dir, "prompt_ids.txt"), prompt_ids)
    print(f"MWAHAHA: {len(systems)} systems and {len(prompt_ids)} prompts written to '{output_dir}'.")


def convert(input_: str, output_dir: str, renames: dict[str, str] | None = None) -> None:
    """Converts the CSV files in `input_`. `renames` maps the system names in the file names to their new IDs."""
    renames = renames or {}

    haha: dict[str, Rows] = {}
    mwahaha: dict[str, dict[str, Rows]] = defaultdict(dict)

    for name, file in _read_csv_files(input_):
        if match := HAHA_FILENAME_PATTERN.fullmatch(name):
            haha[renames.get(match["system"], match["system"])] = _read_rows(file, name)
        elif match := MWAHAHA_FILENAME_PATTERN.fullmatch(name):
            mwahaha[renames.get(match["system"], match["system"])][f"a-{match['lang']}"] = _read_rows(file, name)
        else:
            print(f"Skipping the file '{name}' as its name doesn't match any known pattern.")

    if not haha and not mwahaha:
        raise ValueError(f"No CSV files with known names found in '{input_}'.")

    if haha:
        _write_haha(os.path.join(output_dir, "haha"), haha)
    if mwahaha:
        _write_mwahaha(os.path.join(output_dir, "mwahaha"), mwahaha)


def _parse_renames(values: list[str]) -> dict[str, str]:
    renames: dict[str, str] = {}
    for value in values:
        old, separator, new = value.partition("=")
        if not separator or not old or not new:
            raise argparse.ArgumentTypeError(f"Invalid rename '{value}'. Use OLD=NEW.")
        renames[old] = new
    return renames


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("input", help="Directory or `.zip` file with the CSV files.")
    parser.add_argument("output_dir", help="Directory where to write the files for each competition.")
    parser.add_argument(
        "--rename",
        action="append",
        default=[],
        metavar="OLD=NEW",
        help="Use the system ID NEW instead of the system name OLD from the file names (repeatable),"
        " e.g., `--rename baseline=new_baseline` to avoid clashing with an existing system.",
    )
    args = parser.parse_args()
    convert(args.input, args.output_dir, _parse_renames(args.rename))


if __name__ == "__main__":
    main()
