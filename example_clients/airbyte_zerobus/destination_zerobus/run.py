import sys

from .destination import DestinationZerobus


def run() -> None:
    DestinationZerobus().run(sys.argv[1:])
