#!/usr/bin/env python3
"""Build a small, valid slice of the Google Books 3-gram LZO SequenceFile.

The public corpus is one ~122 GB SequenceFile with block-level LZO compression.
A plain byte prefix is only valid up to a block boundary, and the beginning of the
file contains punctuation-first trigrams that Job 1 rejects. This script:

  1. reads and parses the file header (key/value classes, codec, sync marker),
  2. fetches a region from ``--start`` and cuts it at block boundaries
     (``SYNC_ESCAPE`` + 16-byte sync), and
  3. writes ``header + complete blocks`` as a new SequenceFile,
     optionally uploading it to S3.

Example (64 MiB from 20 GB in, where alphabetic trigrams start):

  scripts/make-corpus-slice.py --start 20000000000 --size-mib 64 \
      --output /tmp/3gram-slice.seq \
      --upload s3://<bucket>/lab-input/3gram-slice.seq
"""

import argparse
import os
import struct
import subprocess
import sys
import tempfile

DEFAULT_BUCKET = "datasets.elasticmapreduce"
DEFAULT_KEY = "ngrams/books/20090715/eng-us-all/3gram/data"
SYNC_ESCAPE = b"\xff\xff\xff\xff"


def read_vint(data, pos):
    first = data[pos]
    pos += 1
    if -112 <= first <= 127:
        return first, pos
    length = (-119 - first) if first < -120 else (-111 - first)
    value = 0
    for _ in range(length - 1):
        value = (value << 8) | data[pos]
        pos += 1
    if first <= -112:
        value ^= -1
    if value >= 1 << 31:
        value -= 1 << 32
    return value, pos


def read_string(data, pos):
    length, pos = read_vint(data, pos)
    return data[pos:pos + length], pos + length


def parse_header(data):
    if data[:3] != b"SEQ":
        raise SystemExit("not a SequenceFile: missing SEQ magic")
    pos = 4  # 3-byte magic + version byte
    key_class, pos = read_string(data, pos)
    value_class, pos = read_string(data, pos)
    compressed = data[pos]
    pos += 1
    block_compressed = data[pos]
    pos += 1
    codec = None
    if compressed:
        codec, pos = read_string(data, pos)
    metadata_count = struct.unpack(">i", data[pos:pos + 4])[0]
    pos += 4
    for _ in range(metadata_count):
        _, pos = read_string(data, pos)
        _, pos = read_string(data, pos)
    sync = data[pos:pos + 16]
    pos += 16
    if len(sync) != 16:
        raise SystemExit("truncated SequenceFile header")
    return {
        "header_end": pos,
        "sync": sync,
        "key_class": key_class.decode(),
        "value_class": value_class.decode(),
        "block_compressed": bool(block_compressed),
        "codec": codec.decode() if codec else None,
    }


def fetch(bucket, key, start, end, out):
    subprocess.run(
        ["aws", "s3api", "get-object", "--bucket", bucket, "--key", key,
         "--range", f"bytes={start}-{end}", out],
        check=True, stdout=subprocess.DEVNULL,
    )
    with open(out, "rb") as f:
        return f.read()


def fetch_temp(bucket, key, start, end, prefix):
    fd, path = tempfile.mkstemp(prefix=prefix, suffix=".bin")
    os.close(fd)
    try:
        return fetch(bucket, key, start, end, path)
    finally:
        os.unlink(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--key", default=DEFAULT_KEY)
    parser.add_argument("--start", type=int, default=20_000_000_000,
                        help="byte offset into the corpus (default: 20 GB)")
    parser.add_argument("--size-mib", type=int, default=64)
    parser.add_argument("--output", default="/tmp/3gram-slice.seq")
    parser.add_argument("--upload", default=None, help="optional s3://bucket/key")
    args = parser.parse_args()

    size_bytes = args.size_mib * 1024 * 1024
    # Extra room past the target so the last full block boundary is reachable.
    read_bytes = size_bytes + 32 * 1024 * 1024

    head = fetch_temp(args.bucket, args.key, 0, 65535, "_dsp_corpus_head_")
    header = parse_header(head)
    if not header["block_compressed"]:
        raise SystemExit("expected a block-compressed SequenceFile")
    print(f"header: {header['header_end']} bytes, codec={header['codec']}, "
          f"sync={header['sync'].hex()}, key={header['key_class']}, value={header['value_class']}")

    region = fetch_temp(args.bucket, args.key, args.start, args.start + read_bytes - 1,
                        "_dsp_corpus_region_")
    sync = header["sync"]
    boundaries = []
    pos = 0
    while True:
        found = region.find(sync, pos)
        if found < 0:
            break
        if found >= 4 and region[found - 4:found] == SYNC_ESCAPE:
            boundaries.append(found - 4)
        pos = found + 1
    if len(boundaries) < 2:
        raise SystemExit("no block boundaries found in the fetched region")
    print(f"fetched {len(region)} bytes, {len(boundaries)} block boundaries")

    first = boundaries[0]
    target = first + size_bytes
    ends = [b for b in boundaries if b <= target]
    if not ends:
        raise SystemExit("no block boundary at or before the target size")
    end = max(ends)
    if end <= first:
        raise SystemExit("slice too small: no complete block fits within the target size; "
                         "increase --size-mib")

    if args.start == 0:
        out = region[:end]
    else:
        out = head[:header["header_end"]] + region[first:end]
    with open(args.output, "wb") as f:
        f.write(out)
    print(f"wrote {args.output}: {len(out)} bytes, "
          f"blocks={len([b for b in boundaries if first <= b <= end])}, "
          f"source offset {args.start + first}..{args.start + end}")

    if args.upload:
        subprocess.run(["aws", "s3", "cp", args.output, args.upload], check=True)
        print(f"uploaded to {args.upload}")


if __name__ == "__main__":
    main()
