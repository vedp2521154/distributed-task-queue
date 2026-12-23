"""Initialize, submit and inspect PostgreSQL jobs from the terminal."""

import argparse
import json
import os

from postgres_queue import PostgresQueue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init")
    submit = commands.add_parser("submit")
    submit.add_argument("kind")
    submit.add_argument("payload", help="JSON payload")
    submit.add_argument("--max-retries", type=int, default=3)
    status = commands.add_parser("status")
    status.add_argument("id", type=int)
    args = parser.parse_args()
    if not args.database_url:
        parser.error("Set DATABASE_URL or pass --database-url")
    queue = PostgresQueue(args.database_url)
    if args.command == "init":
        queue.initialize()
        print("Queue initialized")
    elif args.command == "submit":
        try:
            payload = json.loads(args.payload)
            job = queue.submit(args.kind, payload, args.max_retries)
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps(job, default=str, indent=2))
    else:
        job = queue.get(args.id)
        if job is None:
            parser.exit(1, f"Job {args.id} not found\n")
        print(json.dumps(job, default=str, indent=2))


if __name__ == "__main__":
    main()
