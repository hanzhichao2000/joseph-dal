"""Read exact contract-day rows using an explicitly trusted batch module."""

import argparse

from joseph_dal.daily import add_arguments, run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--module", required=True, help="Trusted installed batch plugin module")
    add_arguments(parser)
    return run(parser.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
