#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
"""Compare the events of one source in a store with the console log its producer wrote.

The producer logs through sparrow-client, which stores each event and writes it to the console as
`YYYY-MM-DDTHH:MM:SSZ  LEVEL  target  message  name=value ...`. The command reads the events received
from --from on, byte for byte, renders each as the client does and compares both sides for whole
seconds. It only reads.

Lines that do not have this form, such as printed text or lines of other writers, are counted and
not compared.

A line of an earlier sparrow-client starts with the time of day in UTC only. A file can hold both
forms. The date of such a line comes from the next event line, or from the last write to the file,
so give the file the producer writes and not a later copy. The time from the line to that one must
be less than 23 hours 59 minutes.

A producer sends a batch again when the answer to it is uncertain, and the store then holds it twice.
An event with the process, sequence number and content of one already read is counted as stored
again and compared once.

An event must reach the store within --delay minutes. After an outage of the store, give the time
its delivery can take: a later event shows as missing from the store.

At most --max-events events are read, one read of a segment file for each. When the store holds
more, the comparison ends --delay minutes before the receipt of the last event read.

Exit 0: both sides hold the same lines, and at least one. 1: they differ, or nothing is stored.
2: the command cannot compare, for example because the window has not ended.
"""

import argparse
import collections
import datetime as dt
import decimal
import json
import os
import re
import shlex
import struct
import subprocess
import sys
import tempfile
import time

UTC = dt.timezone.utc
DAY = 86400
LOG_TAIL_BYTES = 64 * 1024 * 1024
# Lines can be written out of the order of their times by less than this many seconds.
DISORDER = 60
STAMPED = re.compile(r"(?:(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d)Z|(\d\d:\d\d:\d\d))  "
                     r"(?=(?:TRACE|DEBUG|INFO |WARN |ERROR)  )")
# What sparrow-client writes before each further line of a message (console/render.rs), after a
# time of day and after a date and time.
FURTHER = re.compile(r"(?: {18}| {30})\u2502 ")
CONTINUATION = "\n\u2502 "


class Cannot(Exception):
    """The comparison is not possible."""


def cannot(message):
    raise Cannot(message)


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
        self.root = os.path.basename(self.cli[0]) == "sudo" if self.cli else False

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
            gap, certainty = page["archive_coverage"]["gap"], page["receipt"]["certainty"]
            if gap or certainty != "exact":
                cannot(f"the store's answer is incomplete: certainty {certainty}, gap {gap}")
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
        os.unlink(path)
        if len(raw) != size:
            cannot(f"{row['record_id']} has {len(raw)} bytes, not {size}")
        return json.loads(raw)


def visible(text, breaks=False):
    """`text` as the client prints it: control characters escaped, and line breaks if `breaks`."""
    names = {"\t": "\\t", "\r": "\\r", "\n": "\\n"}
    shown = []
    for char in text:
        if char == "\n" and breaks:
            shown.append(CONTINUATION)
        elif ord(char) < 0x20 or 0x7F <= ord(char) < 0xA0:
            shown.append(names.get(char, f"\\u{{{ord(char):x}}}"))
        else:
            shown.append(char)
    return "".join(shown)


def value(field):
    kind = field["kind"]
    if kind in ("text", "debug", "error"):
        return visible(field["value"])
    if kind == "bytes_hex":
        return "0x" + field["value"]
    if kind == "bool":
        return "true" if field["value"] else "false"
    if kind == "f64":
        number = struct.unpack("<d", struct.pack("<Q", field["bits"]))[0]
        if number != number:
            return "NaN"
        if number in (float("inf"), float("-inf")):
            return "inf" if number > 0 else "-inf"
        return format(decimal.Decimal(repr(number)).normalize(), "f")
    if kind in ("i64", "u64", "i128", "u128"):
        return str(field["value"])
    return cannot(f"a field of the unknown kind {kind}")


def render(event):
    """The event's second, and its text as sparrow-client/src/console/render.rs writes it."""
    fields = event["fields"]
    place = next((n for n, field in enumerate(fields) if field["name"] == "message"), None)
    message = {"kind": "text", "value": event["name"]} if place is None else fields[place]
    further = None
    if message["kind"] in ("text", "debug", "error"):
        first, broken, rest = message["value"].partition("\n")
        shown = visible(first)
        further = rest if broken else None
    else:
        shown = value(message)
    line = f"{event['level'].upper():<5}  {visible(event['target'])}  {shown}"
    for n, field in enumerate(fields):
        if n != place:
            line += f"  {visible(field['name'])}={value(field)}"
    if event["context"]:
        line += f"  in {visible(event['context'][-1]['name'])}"
    if further is not None:
        line += CONTINUATION + visible(further, breaks=True)
    return event["event_time"] // 1000, line


def before(later, clock):
    """The instant with the time of day `clock` that comes before `later`, or shortly after it."""
    back = (later - clock) % DAY
    return later - back if back <= DAY - DISORDER else later + DAY - back


def log_lines(path, start, end):
    """The lines of [start, end), each with its further lines, and the lines without a time."""
    with open(path, "rb") as file:
        size = os.fstat(file.fileno()).st_size
        file.seek(max(0, size - LOG_TAIL_BYTES))
        text = file.read().decode(errors="replace")
        written = int(os.fstat(file.fileno()).st_mtime)
    lines = text.removesuffix("\n").split("\n")
    if size > LOG_TAIL_BYTES:
        lines = lines[1:]
    stamped, untimed = [], []
    for line in lines:
        if match := STAMPED.match(line):
            date, time_then, time_only = match.groups()
            try:
                clock = dt.time.fromisoformat(time_then or time_only)
                midnight = int(instant(f"{date}T00:00:00Z").timestamp()) if date else None
            except ValueError as error:
                cannot(f"{path} holds a line with an impossible time: {line[:120]!r}: {error}")
            stamped.append([midnight, clock.hour * 3600 + clock.minute * 60 + clock.second, line[match.end():]])
        elif stamped and (match := FURTHER.match(line)):
            stamped[-1][2] += CONTINUATION + line[match.end():]
        elif stamped and line:
            # It takes the time of the line before it.
            untimed.append((len(stamped) - 1, line))
    if not stamped:
        cannot(f"{path} holds no event line")
    at = written
    for n, (midnight, clock, line) in reversed(list(enumerate(stamped))):
        at = before(at, clock) if midnight is None else midnight + clock
        stamped[n] = (at, line)
    if stamped[0][0] >= start.timestamp():
        cannot(f"the part of {path} read starts at {stamp(dt.datetime.fromtimestamp(stamped[0][0], UTC))}, "
               f"not before {stamp(start)}; it is at most the last {LOG_TAIL_BYTES >> 20} MiB")

    def within(at):
        return start.timestamp() <= at < end.timestamp()

    return (collections.Counter(entry for entry in stamped if within(entry[0])),
            collections.Counter(line for place, line in untimed if within(stamped[place][0])))


def compare():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cli", default="sparrow", help='the CLI, such as "sudo /usr/local/bin/sparrow"')
    parser.add_argument("--socket", required=True, help="the store's socket")
    parser.add_argument("--source", required=True)
    parser.add_argument("--log", required=True, help="the producer's console log")
    parser.add_argument("--from", dest="start", required=True, type=instant, help="the first second, RFC 3339")
    parser.add_argument("--minutes", type=int, default=10)
    parser.add_argument("--delay", type=int, default=2, help="the minutes an event can take to the store")
    parser.add_argument("--max-events", type=int, default=200)
    options = parser.parse_args()
    if not 1 <= options.minutes <= 720 or not 1 <= options.delay <= 720 or not 2 <= options.max_events <= 5000:
        cannot("--minutes and --delay are 1 to 720, and --max-events is 2 to 5000")
    delay = dt.timedelta(minutes=options.delay)
    start, end = options.start, options.start + dt.timedelta(minutes=options.minutes)
    if dt.datetime.now(UTC) < end + delay:
        cannot(f"the events of the window can arrive until {stamp(end + delay)}; run this later")

    store = Store(options.cli, options.socket)
    began = time.monotonic()
    rows, store_id, more = store.rows(options.source, start, end + delay, options.max_events)
    print(f"search: {len(rows)} events in {time.monotonic() - began:.1f} s, more held: {'yes' if more else 'no'}")
    with tempfile.TemporaryDirectory() as scratch:
        events = [store.event(store_id, row, os.path.join(scratch, str(n))) for n, row in enumerate(rows)]
    if more:
        # Events received after the last one read can be earlier than it by the delay allowed.
        end = min(end, dt.datetime.fromisoformat(rows[-1]["received_at"]).replace(microsecond=0) - delay)
        if end <= start:
            cannot(f"the events read do not reach {options.delay} minutes past --from; raise --max-events")

    stored, printed, repeats, sequences = collections.Counter(), 0, 0, collections.defaultdict(dict)
    for event in events:
        # A batch sent again after an uncertain answer is stored twice. Its events count once.
        first = sequences[event["client_instance"]].setdefault(event["sequence"], event)
        if first is not event and first == event:
            repeats += 1
            continue
        if event["kind"] == "log" and start.timestamp() * 1000 <= event["event_time"] < end.timestamp() * 1000:
            if event["target"] == event["name"] == "stdio":
                printed += 1
            else:
                stored[render(event)] += 1
    local, untimed = log_lines(options.log, start, end)
    print(f"compared [{stamp(start)}, {stamp(end)}): stored {stored.total()}, local {local.total()}, "
          f"equal {(stored & local).total()}")
    for instance, numbers in sequences.items():
        missing = max(numbers) - min(numbers) + 1 - len(numbers)
        print(f"process {instance[:8]}: sequence {min(numbers)} to {max(numbers)}, missing between {missing}")
    print(f"stored again after a retry: {repeats} events, each counted once")
    print(f"not compared: {printed} stored events of printed text, {untimed.total()} lines without a time in the log")
    for title, difference in (("only in the log", local - stored), ("only in the store", stored - local)):
        if difference:
            print(f"{title}: {difference.total()}")
            for at, line in list(difference)[:5]:
                print("  ", f"{stamp(dt.datetime.fromtimestamp(at, UTC))}  {line}"[:240])
    same = bool(stored) and stored == local
    print("SAME" if same else "DIFFERENT")
    return 0 if same else 1


def main():
    try:
        return compare()
    except Cannot as error:
        print(f"compare-source: {error}", file=sys.stderr)
    except Exception as error:  # Exit 1 states a difference, so no other failure can use it.
        print(f"compare-source: {type(error).__name__}: {error}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
