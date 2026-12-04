#!/usr/bin/env python3
"""Word-count MAPPER for Hadoop Streaming.

Hadoop gives this script one block of the input file on standard input.
For every word it finds, it prints one line:   <word><TAB>1

Hadoop then sorts all mapper output by word, so that every line for the
same word arrives at the same reducer, one after another.

Test without Hadoop:
    cat some.txt | python3 mapper.py | head
"""
import io
import re
import sys

# A "word" = letters/digits, optionally joined by apostrophes (don't, o'clock).
WORD = re.compile(r"[^\W_]+(?:'[^\W_]+)*")


def main() -> None:
    # Read as UTF-8 and never crash on a bad byte (some text files are messy).
    stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace")
    out = sys.stdout
    for line in stdin:
        for word in WORD.findall(line.lower()):
            out.write(f"{word}\t1\n")


if __name__ == "__main__":
    main()
