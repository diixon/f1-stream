"""Start a throwaway Postgres for the demo and print its DSN.

Used by scripts/demo.sh so the pipeline can be run on a machine with no
Postgres installed. Any real Postgres works too: export F1STREAM_PG_DSN and
the demo will use that instead.
"""

from __future__ import annotations

import argparse

import pgserver


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="/tmp/f1stream-pg")
    args = parser.parse_args()
    server = pgserver.get_server(args.data_dir, cleanup_mode=None)
    print(server.get_uri())


if __name__ == "__main__":
    main()
