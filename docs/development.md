---
title: Development
description: Set up a local environment, run the checks CI runs, and understand the container image the repo publishes.
sidebar_position: 10
---

Use this page to run the test suite and the CI checks on your machine. The suite needs no database or broker, because `tests/conftest.py` stubs the Postgres pool before collection.

:::note[Prerequisites]
Python 3.11 matches the `python:3.11-slim` image the `Dockerfile` builds and CI uses.
:::

## How do I set up locally?

1. Create and activate a virtual environment, then install dependencies:

   ```bash
   python -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

2. Run the tests:

   ```bash
   DB_PASSWORD=test pytest tests/
   ```

`DB_PASSWORD` only silences a startup warning in `src/database.py`. No real credential is used.

On Python 3.13 or newer, some pinned packages (`pydantic-core`, `psycopg2-binary`) may fail to build. Install unpinned versions in your local venv instead of editing `requirements.txt`.

## Which checks does CI run?

The `lint-test` job in `.github/workflows/ci.yml` runs these steps in order:

| Step | Command | Blocks merge? |
|---|---|---|
| Format | `black --check .` | No. It reports drift |
| Types | `mypy src/` | No. Several dependencies lack type stubs |
| Tests | `DB_PASSWORD=test pytest tests/ -v` | Yes |
| Publish check | `bash scripts/test-check-publish-head.sh` | Yes |

CI also starts a Postgres service and sets `ACTIVITY_TEST_DSN`, which enables the `*_postgres.py` tests. Locally those tests are skipped unless you set `ACTIVITY_TEST_DSN` to a disposable database.

## How do I run the checks before each commit?

`.githooks/pre-commit` runs pytest and blocks the commit on failure. Git doesn't enable committed hooks on its own, so opt in once per clone:

```bash
git config core.hooksPath .githooks
```

Bypass it for one commit with `git commit --no-verify`.

## Why does `pip install` fail in CI but not locally?

Dependency environment markers are evaluated against the Python running pip. To see the resolution CI sees, dry-run under 3.11:

```bash
docker run --rm -v "$PWD/requirements.txt:/req.txt:ro" python:3.11-slim \
  pip install --dry-run -r /req.txt
```

## Which image does the repo publish?

A push to `main` builds `ghcr.io/cvillarr23/fantasy-core-pipeline` and publishes three tags: `main`, `latest` and an immutable `sha-<commit>` tag. The image serves the API with `uvicorn src.api.main:app` on port 8000. Deployment, including how a new digest reaches the cluster, is described in the [`fantasy-infra` README](https://github.com/cvillarr23/fantasy-infra#readme).

## How do I update the generated API docs?

After you add or change a route, regenerate `docs/openapi.json` and the endpoint tables in [API reference](./api-reference.md), and add a one-line description for the route to `DESCRIPTIONS` in `scripts/export_openapi.py`:

```bash
DB_PASSWORD=test python scripts/export_openapi.py
```

`tests/test_api_docs.py` fails when they are stale.

## Related

- [Migrations](./migrations.md)
- [Ingestion](./ingestion.md)
