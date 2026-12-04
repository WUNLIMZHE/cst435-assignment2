#!/usr/bin/env python3
"""Generate large text files for the performance comparison.

Real books (e.g. from Project Gutenberg) are only a few MB each, which is far
too small to see Hadoop's speed-up. This script writes as much English-like
text as you ask for, split across several files.

Examples:
    python3 generate_data.py --size-mb 50   --files 2  --out data/small
    python3 generate_data.py --size-mb 1024 --files 8  --out data/1gb
    python3 generate_data.py --size-mb 3072 --files 12 --out data/3gb

The same --seed always produces exactly the same files, so every group
member (and every experiment) uses identical input.
"""
import argparse
import os
import random

COMMON = (
    "the of and to a in is it you that he was for on are with as i his they be at "
    "one have this from or had by hot word but what some we can out other were all "
    "there when up use your how said an each she which do their time if will way "
    "about many then them write would like so these her long make thing see him two "
    "has look more day could go come did number sound no most people my over know "
    "water than call first who may down side been now find any new work part take "
    "get place made live where after back little only round man year came show every "
    "good me give our under name very through just form sentence great think say help "
    "low line differ turn cause much mean before move right boy old too same tell does "
    "set three want air well also play small end put home read hand port large spell "
    "add even land here must big high such follow act why ask men change went light "
    "kind off need house picture try us again animal point mother world near build "
    "self earth father head stand own page should country found answer school grow "
    "study still learn plant cover food sun four between state keep eye never last "
    "let thought city tree cross farm hard start might story saw far sea draw left "
    "late run don't while press close night real life few north cloud data cluster "
    "hadoop node server parallel cloud compute python map reduce block network"
).split()

SYLLABLES = ("ka lo mi ra te su no vi pe ta ri da ne ko ma li so ze fa ru "
             "bel dor gan hix jun kel mor nep qua rin sol tav ulm ver wix yor").split()


def build_vocabulary(rng: random.Random, extra_words: int) -> list:
    words = set(COMMON)
    while len(words) < len(COMMON) + extra_words:
        words.add("".join(rng.choice(SYLLABLES) for _ in range(rng.randint(2, 4))))
    vocab = list(COMMON) + sorted(words - set(COMMON))
    return vocab


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size-mb", type=int, required=True, help="total size in MB")
    p.add_argument("--files", type=int, default=4, help="number of files to split into")
    p.add_argument("--out", required=True, help="output directory")
    p.add_argument("--seed", type=int, default=435)
    args = p.parse_args()

    rng = random.Random(args.seed)
    vocab = build_vocabulary(rng, extra_words=20000)
    # Zipf-like weights: a few words are very common, most are rare (like real text).
    cum_weights, total = [], 0.0
    for rank in range(len(vocab)):
        total += 1.0 / (rank + 1)
        cum_weights.append(total)

    # Pre-build a pool of sentences, then sample from it (fast even for GBs).
    pool = []
    for _ in range(50000):
        n = rng.randint(6, 16)
        sentence = " ".join(rng.choices(vocab, cum_weights=cum_weights, k=n))
        pool.append(sentence.capitalize() + ".")

    os.makedirs(args.out, exist_ok=True)
    per_file = args.size_mb * 1024 * 1024 // args.files
    for i in range(args.files):
        path = os.path.join(args.out, f"part-{i:03d}.txt")
        written = 0
        with open(path, "w", encoding="utf-8") as f:
            while written < per_file:
                chunk = "\n".join(rng.choices(pool, k=5000)) + "\n"
                f.write(chunk)
                written += len(chunk)
        print(f"wrote {path} ({written / 1024 / 1024:.1f} MB)")


if __name__ == "__main__":
    main()
