#!/usr/bin/env -S python3 -I -B
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
"""Save the sources of a store before it is replaced, and name those that are silent after it.

A store registers a source with its first record, so a new store cannot name a source that stopped
sending at the replacement. `save` writes the sources of the running store to a file, each with the
interval of its received records. `compare` reads that file and the store that runs now, and names
each saved source without a record in it. Both only read the store.

README.md, "Replacing a store", describes the procedure and what the comparison can miss.

Exit 0: the list is saved, or each saved source has a record. 1: a saved source has no record, or a
list is incomplete because the store could not read all its segments; the output says which.
2: refused, or the store gave no usable answer; no file was written.
"""

import argparse
import datetime
import json
import os
import subprocess
import sys
import tomllib

FORMAT = "sparrow-source-list-v1"
# Every receipt time of a store lies in this interval. An interval lists only the sources with
# records; a listing without one also names sources that are only configured.
INTERVAL = ("1970-01-01T00:00:00Z", "2100-01-01T00:00:00Z")


class Refused(Exception):
    """The command cannot give an answer."""


def configured_socket():
    path = os.environ.get("SPARROW_CONFIG", "/etc/sparrow/server.toml")
    try:
        with open(path, "rb") as file:
            return tomllib.load(file)["socket_path"]
    except (OSError, tomllib.TOMLDecodeError, KeyError) as error:
        raise Refused(f"cannot read socket_path from {path} ({error!r}); give --socket") from error


def ask(socket, *args):
    """One answer of the installed CLI."""
    cli = os.path.join(os.environ.get("SPARROW_PREFIX", "/usr/local"), "bin/sparrow")
    limit = float(os.environ.get("SPARROW_STATUS_SECONDS", "30"))
    try:
        done = subprocess.run([cli, socket, *args], capture_output=True, text=True, timeout=limit)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise Refused(f"no answer to {args[0]}: {error}") from error
    if done.returncode != 0:
        raise Refused(f"no answer to {args[0]}: {done.stderr.strip()}")
    try:
        return json.loads(done.stdout)
    except json.JSONDecodeError as error:
        raise Refused(f"the answer to {args[0]} is not JSON: {error}") from error


def read_store(socket):
    """The sources with records in the store behind `socket`, and what the listing could not read."""
    try:
        return list_store(socket)
    except (AttributeError, KeyError, TypeError, ValueError) as error:
        raise Refused(f"an answer of the store lacks a part this command needs ({error!r})") from error


def list_store(socket):
    store = ask(socket, "status")["store_id"]
    sources, unread, cursor = {}, {}, None
    while True:
        args = ["sources", store, "--received-from", INTERVAL[0], "--received-before", INTERVAL[1]]
        # A page without rows is a listing that is still being built. Its cursor waits for it.
        page = ask(socket, *args, *(["--cursor", cursor] if cursor else []))
        for row in page["rows"]:
            sources[row["source_id"]] = row["received"]
        gaps = page["gaps"] or {}
        for name, value in (
            ("inaccessible segments", gaps.get("inaccessible_total", "0")),
            ("archive not listed, records missing before unix ms", gaps.get("unread_before", "0")),
            ("damaged segments", page["damaged_total"]),
        ):
            if int(value):
                unread[name] = int(value)
        cursor = page["next_cursor"]
        if not cursor:
            return {"store_id": store, "sources": sources, "unread": unread}


def load(path):
    try:
        with open(path, encoding="utf-8") as file:
            saved = json.load(file)
    except (OSError, ValueError) as error:
        raise Refused(f"cannot read the saved list {path}: {error}") from error
    if not isinstance(saved, dict) or saved.get("format") != FORMAT:
        raise Refused(f"{path} is not a saved source list")
    sources = saved.get("sources")
    if (
        not isinstance(saved.get("store_id"), str)
        or not isinstance(saved.get("unread"), dict)
        or not isinstance(sources, dict)
        or not all(isinstance(row, dict) and "before" in row for row in sources.values())
    ):
        raise Refused(f"{path} lacks a part of a saved source list")
    return saved


def report_unread(which, listing):
    for name, value in listing["unread"].items():
        print(f"INCOMPLETE: the list of the {which} store can lack sources: {name}: {value}")
    return bool(listing["unread"])


def save(path, socket):
    if os.path.lexists(path):
        raise Refused(f"{path} exists; a saved list is not overwritten")
    listing = read_store(socket)
    saved_at = datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds")
    text = json.dumps({"format": FORMAT, "saved_at": saved_at, **listing}, indent=1, sort_keys=True)
    try:
        with open(path, "x", encoding="utf-8") as file:
            file.write(text + "\n")
            file.flush()
            os.fsync(file.fileno())
    except OSError as error:
        raise Refused(f"cannot write {path}: {error}") from error
    print(f"saved {len(listing['sources'])} sources of {listing['store_id']} in {path}")
    return report_unread("saved", listing)


def compare(path, socket):
    saved = load(path)
    present = read_store(socket)
    if present["store_id"] == saved["store_id"]:
        raise Refused(f"the store that runs is the saved one, {saved['store_id']}")
    silent = sorted(saved["sources"].keys() - present["sources"].keys())
    for source in silent:
        # JSON quoting keeps a control character in a source name off the terminal.
        last = saved["sources"][source]["before"]
        print(f"SILENT: {json.dumps(source)}: no record in the present store; last one before {last}")
    print(f"{len(silent)} of {len(saved['sources'])} saved sources have no record in {present['store_id']}")
    incomplete = [report_unread("saved", saved), report_unread("present", present)]
    return bool(silent) or any(incomplete)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", choices=("save", "compare"))
    parser.add_argument("file", help="the saved list; keep it outside every directory of the store")
    parser.add_argument(
        "--socket", help="the store's private or query socket (default: that of the configuration)"
    )
    args = parser.parse_args()
    run = save if args.command == "save" else compare
    try:
        return int(run(args.file, args.socket or configured_socket()))
    except Refused as error:
        print(f"source-list: refused: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
