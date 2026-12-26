#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
"""Compare the events of one source in a store with the console log its producer wrote.

The producer logs through sparrow-client and writes the same events to a local file, one line for
each: `HH:MM:SS  LEVEL  target  message  name=value ...` in UTC. The command reads the source's
events received from --from on, byte for byte, renders each as that line and compares both sides
for whole seconds. It only reads.

Each event costs one read of a segment, so at most --max-events are read. When the window holds
more, the comparison ends before the second of the last event read, and the output names the
seconds compared.

Exit 0: both sides hold the same lines, and at least one. 1: they differ, or nothing is stored.
2: the command cannot compare, for example because the window has not ended.
"""

import argparse
import collections
import datetime as dt
import json
import os
import shlex
import subprocess
import sys
import tempfile
import time

UTC = dt.timezone.utc
DAY = 86400
LOG_TAIL_BYTES = 64 * 1024 * 1024
# A producer sends an event within seconds. Later arrivals are read too.
LATE = dt.timedelta(minutes=2)


def cannot(message):
    print(f"compare-source: {message}", file=sys.stderr)
    sys.exit(2)


def instant(text):
    at = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    if at.tzinfo is None or at.microsecond:
        raise argparse.ArgumentTypeError("give a whole second with its offset, such as 2026-01-02T03:04:05Z")
    return at.astimezone(UTC)


def stamp(at):
    return at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class Store:
    def __init__(self, cli, socket):
        self.cli = shlex.split(cli)
        self.socket = socket
        # The CLI writes an event to a file as its own user.
        self.root = self.cli[:1] == ["sudo"]

    def call(self, *arguments):
        run = subprocess.run([*self.cli, self.socket, *arguments], capture_output=True, text=True, timeout=120)
        if run.returncode:
            cannot(f"{arguments[0]} failed: {run.stderr[-600:].strip()}")
        return json.loads(run.stdout)

    def rows(self, source, start, before, limit):
        """At most `limit` rows, the store's identity, and whether the store holds more."""
        rows, cursor = [], None
        while True:
            size = min(100, limit - len(rows))
            arguments = ["records", "--source", source, "--received-from", stamp(start),
                         "--received-before", stamp(before), "--page-size", str(size)]
            page = self.call(*arguments, *(["--cursor", cursor] if cursor else []))
            rows += page["rows"]
            cursor = page["page"]["next_cursor"]
            more = page["page"]["has_more"]
            if not more or len(rows) >= limit:
                return rows, page["page"]["store_id"], more

    def event(self, store_id, row, path):
        size = int(row["byte_end"]) - int(row["byte_start"])
        self.call("bytes", store_id, row["record_id"], row["byte_start"], str(size), path)
        prefix = ["sudo"] if self.root else []
        raw = subprocess.run([*prefix, "cat", "--", path], capture_output=True, check=True).stdout
        subprocess.run([*prefix, "rm", "-f", "--", path], check=True)
        if len(raw) != size:
            cannot(f"{row['record_id']} has {len(raw)} bytes, not {size}")
        return json.loads(raw)


def value(field):
    held = field["value"]
    return ("true" if held else "false") if isinstance(held, bool) else str(held)


def render(event):
    at = dt.datetime.fromtimestamp(event["event_time"] / 1000, UTC)
    fields = event["fields"]
    parts = [f"{at:%H:%M:%S}", f"{event['level'].upper():<5}", event["target"]]
    parts += [value(field) for field in fields if field["name"] == "message"]
    parts += [f"{field['name']}={value(field)}" for field in fields if field["name"] not in ("message", "stream")]
    return "  ".join(parts)


def log_lines(path, start, end):
    """The lines of [start, end), and those among them that carry no time.

    A line carries only its time of day, so the days are counted back from the end of the file.
    A line without a time takes the time of the line before it.
    """
    size = os.path.getsize(path)
    with open(path, "rb") as file:
        file.seek(max(0, size - LOG_TAIL_BYTES))
        lines = file.read().decode(errors="replace").split("\n")
    if size > LOG_TAIL_BYTES:
        lines = lines[1:]
    stamped, untimed, day, last = [], [], 0, None
    for line in lines:
        try:
            clock = dt.time.fromisoformat(line[:8])
        except ValueError:
            if line and last is not None:
                untimed.append((day * DAY + last, line))
            continue
        second = clock.hour * 3600 + clock.minute * 60 + clock.second
        if last is not None and second < last - DAY // 2:
            day += 1
        last = second
        stamped.append((day * DAY + second, line))
    if not stamped:
        cannot(f"{path} holds no line with a time")
    now = dt.datetime.now(UTC)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    # The last line was written today, or yesterday when its time of day is still to come.
    if last > (now - today).total_seconds():
        today -= dt.timedelta(days=1)
    base = today.timestamp() - day * DAY
    if len(lines) and size > LOG_TAIL_BYTES and base + stamped[0][0] > start.timestamp():
        cannot(f"the last {LOG_TAIL_BYTES >> 20} MiB of {path} start after {stamp(start)}")

    def within(pairs):
        return collections.Counter(
            line for second, line in pairs if start.timestamp() <= base + second < end.timestamp()
        )

    return within(stamped), within(untimed)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cli", default="sparrow", help='the CLI, such as "sudo /usr/local/bin/sparrow"')
    parser.add_argument("--socket", required=True, help="the store's socket")
    parser.add_argument("--source", required=True)
    parser.add_argument("--log", required=True, help="the producer's console log")
    parser.add_argument("--from", dest="start", required=True, type=instant, help="the first second, RFC 3339")
    parser.add_argument("--minutes", type=int, default=10)
    parser.add_argument("--max-events", type=int, default=40)
    options = parser.parse_args()
    if not 1 <= options.minutes <= 720 or not 2 <= options.max_events <= 1000:
        cannot("--minutes is 1 to 720, and --max-events is 2 to 1000")
    start, end = options.start, options.start + dt.timedelta(minutes=options.minutes)
    if dt.datetime.now(UTC) < end + dt.timedelta(minutes=1):
        cannot(f"the window ends at {stamp(end)}; run this one minute later")

    store = Store(options.cli, options.socket)
    began = time.monotonic()
    rows, store_id, more = store.rows(options.source, start, end + LATE, options.max_events)
    print(f"search: {len(rows)} events in {time.monotonic() - began:.1f} s, more held: {'yes' if more else 'no'}")
    with tempfile.TemporaryDirectory() as scratch:
        events = [store.event(store_id, row, os.path.join(scratch, str(n))) for n, row in enumerate(rows)]
    if more and events:
        last = dt.datetime.fromtimestamp(events[-1]["event_time"] // 1000, UTC)
        end = min(end, last)
        if end <= start:
            cannot("the events read do not fill one second; raise --max-events")

    # A message with several lines leaves lines without a time in the log.
    stored, further, sequences = collections.Counter(), collections.Counter(), collections.defaultdict(list)
    for event in events:
        if event["kind"] == "log" and start.timestamp() * 1000 <= event["event_time"] < end.timestamp() * 1000:
            first, *rest = render(event).split("\n")
            stored[first] += 1
            further.update(line for line in rest if line)
            sequences[event["client_instance"]].append(event["sequence"])
    local, untimed = log_lines(options.log, start, end)
    print(f"compared [{stamp(start)}, {stamp(end)}): stored {stored.total()}, local {local.total()}, "
          f"equal {(stored & local).total()}")
    for instance, numbers in sequences.items():
        missing = max(numbers) - min(numbers) + 1 - len(numbers)
        print(f"process {instance[:8]}: sequence {min(numbers)} to {max(numbers)}, missing between {missing}")
    for title, difference in (
        ("without a time and from no event read, not compared", untimed - further),
        ("only in the log", local - stored),
        ("only in the store", (stored - local) + (further - untimed)),
    ):
        if difference:
            print(f"{title}: {difference.total()}")
            for line in list(difference)[:5]:
                print("  ", line[:240])
    same = bool(stored) and stored == local and not further - untimed
    print("SAME" if same else "DIFFERENT")
    sys.exit(0 if same else 1)


if __name__ == "__main__":
    main()
