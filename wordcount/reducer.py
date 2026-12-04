#!/usr/bin/env python3
"""Word-count REDUCER for Hadoop Streaming.

Input (standard input), already SORTED by word by Hadoop:
    apple   1
    apple   1
    banana  1
Output:
    apple   2
    banana  1

Because the input is sorted, all lines for one word are next to each other,
so we only need to remember the current word and its running total.

The same script also works as a COMBINER (a mini-reducer that runs on each
mapper's output before it is sent over the network), because adding up
counts gives the same answer no matter how the numbers are grouped.

Test without Hadoop:
    cat some.txt | python3 mapper.py | LC_ALL=C sort | python3 reducer.py
"""
import io
import sys


def main() -> None:
    stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace")
    out = sys.stdout
    current_word = None
    current_count = 0

    for line in stdin:
        word, _, value = line.rstrip("\n").partition("\t")
        try:
            count = int(value)
        except ValueError:
            continue  # skip malformed lines instead of failing the whole job

        if word == current_word:
            current_count += count
        else:
            if current_word is not None:
                out.write(f"{current_word}\t{current_count}\n")
            current_word, current_count = word, count

    if current_word is not None:  # don't forget the last word
        out.write(f"{current_word}\t{current_count}\n")


if __name__ == "__main__":
    main()
