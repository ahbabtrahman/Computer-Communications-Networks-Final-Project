import logging

# Tests deliberately serve corrupted chunks; the chunk server logs a warning for
# each one. Hide those so real failures stand out in the test output.
logging.getLogger("peer.server").setLevel(logging.ERROR)
