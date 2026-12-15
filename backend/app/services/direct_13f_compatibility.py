"""One-way compatibility for the reviewed 13F inventory reader.

The two fingerprints pin all six parser files. Previously deployed Form 4
changes left 13F decoding, identity and serialization intact. Any future
change to those files disables reuse. Hashes retain their original version.
"""
PREVIOUS = "5dc9086009d73c572605c0a4f77686f36961ec65810cf4cbabf57dc2c904bfe7"
BOUNDED_READER = "75be6f9582dde44590f126222adc69dd1150a066d5cd5662526d6d166104ca8a"


def compatible_parse(saved: str, running: str) -> bool:
    return saved == running or (saved == PREVIOUS and running == BOUNDED_READER)
