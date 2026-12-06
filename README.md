# api-collector

Collect paginated API data into SQLite and CSV, with retries, backoff and resume.

Most public APIs paginate, rate-limit, and fail intermittently. A naive collection script
breaks on the first 429 and you cannot tell where it stopped. This handles the boring
parts properly: retries with exponential backoff, respect for Retry-After, a checkpoint
so an interrupted run continues where it left off, and structured output you can query.

## What it does

- Walks paginated endpoints (page/limit style, configurable parameter names)
- Retries on 429 and 5xx with exponential backoff, honouring Retry-After
- Stops automatically on a short or empty page
- Stores every record in SQLite (upsert on id when present) and optionally CSV
- Checkpoint per URL, so --resume continues instead of restarting
- --demo runs the whole pipeline offline with a fake transport (no network, no keys)

## Run it

~~~bash
# offline demo - proves the pipeline without touching the network
python collector.py --demo --out-sqlite demo.db --out-csv demo.csv

# real endpoint
python collector.py --url https://jsonplaceholder.typicode.com/posts \
    --out-sqlite posts.db --out-csv posts.csv --page-size 50 --max-pages 10
~~~

Resume an interrupted run:

~~~bash
python collector.py --url https://jsonplaceholder.typicode.com/posts --out-sqlite posts.db --resume
~~~

## Tests

~~~bash
python -m unittest discover -s tests -v
~~~

Tests use a fake session, so they run offline and do not depend on any API being up.

Requires: requests
