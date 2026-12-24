"""Authenticated, size-bounded transport for one separately reviewed 100-filing scope."""
import hashlib
import json
import lzma

from common import require

# Pin both the exact transport and the uncompressed canonical input.
WIRE = "e5d13e3c81d772b7db79cc7ee25e39fdee92cbaf85c9bbb0c8515aa1069d6115"
PLAIN = "45c2f119cd4b4b2d1e48e9ade5138ada0417296146fe9707cb570123605e99e2"
COHORT = "1dcbbfa3924e01a2fb6168e75dfc2095656d59a3aaf571a3bf6e7e527e6ed78c"
CLAIMS = "d9bdace2992b29e928269564d07e5fe1ce7027c63825ba5c1a2bf4bc1372f1b3"
MAX_WIRE = 700_000
MAX_PLAIN = 8_000_000
COUNT = 100
POSITIONS = 8985


def unpack(wire):
    require(0 < len(wire) <= MAX_WIRE and hashlib.sha256(wire).hexdigest() == WIRE,
            "Unreviewed transfer bytes")
    decoder = lzma.LZMADecompressor(format=lzma.FORMAT_XZ, memlimit=32 << 20)
    try:
        raw = decoder.decompress(wire, max_length=MAX_PLAIN + 1)
    except lzma.LZMAError as exc:
        raise ValueError("Invalid transfer compression") from exc
    require(len(raw) <= MAX_PLAIN and decoder.eof and not decoder.unused_data
            and hashlib.sha256(raw).hexdigest() == PLAIN, "Invalid expanded transfer")
    data = json.loads(raw)
    require(data["version"] == 2 and "groups" not in data and data["queue"] == CLAIMS
            and len(data["rows"]) == len(data["targets"]) == COUNT
            and all(r["cohort"] == COHORT for r in data["rows"])
            and sum(len(r["positions"]) for r in data["rows"]) == POSITIONS,
            "Unexpected continuation scope")
    return data
