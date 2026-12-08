import os
import sys


def run() -> None:
    # As in main.py: the Zerobus SDK's own logs go to stderr, so stdout carries only Airbyte messages.
    sys.stdout = os.fdopen(os.dup(1), "w", buffering=1)
    os.dup2(2, 1)
    from .destination import DestinationZerobus

    DestinationZerobus().run(sys.argv[1:])
