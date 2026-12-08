import os
import sys

# The Zerobus SDK writes its own logs to file descriptor 1. Point that at stderr, so stdout carries only Airbyte messages.
sys.stdout = os.fdopen(os.dup(1), "w", buffering=1)
os.dup2(2, 1)

from destination_zerobus import DestinationZerobus  # noqa: E402

if __name__ == "__main__":
    DestinationZerobus().run(sys.argv[1:])
