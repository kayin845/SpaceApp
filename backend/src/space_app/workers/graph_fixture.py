"""Load the proposal fixture into an explicitly selected Dgraph test instance."""

import argparse

from ..config import Settings
from ..stores import dgraph


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True, help="Dgraph URI for the test instance")
    args = parser.parse_args()
    client = dgraph.get_client(Settings(dgraph_uri=args.uri))
    try:
        client.check_version(timeout=5)
        dgraph.apply_schema(client)
        print(dgraph.seed_fixture(client))
    finally:
        client.close()


if __name__ == "__main__":
    main()
