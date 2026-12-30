"""Offline graph inspection, shared with the standalone Rust CLI."""

import sys

from . import _native


def main() -> int:
    try:
        print(_native.cli(sys.argv[1:]))
    except ValueError as error:
        print(f"tokeiflow: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
