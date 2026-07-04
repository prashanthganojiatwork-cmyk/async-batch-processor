# Deployment Guide: GitHub + DigitalOcean CI/CD

This guide walks through the full sequence of terminal commands to take this repository
from local code to a live deployment on DigitalOcean, using the pipeline defined in
[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) and [`Dockerfile`](../Dockerfile).

Run the commands **top to bottom** — each step assumes the previous ones have completed.
Commands are grouped into phases; each command is numbered for reference.

## Before you start: placeholders to fill in

The `deploy` job in `.github/workflows/ci.yml` ships as a template and requires two things
you'll need to fill in after creating your DigitalOcean resources (see step 15):

- `<YOUR_REGISTRY_NAME>` — replace this literal placeholder in `ci.yml`'s "Build Docker
  image" and "Push Docker image" steps with your actual DigitalOcean Container Registry
  (DOCR) name.
- `DIGITALOCEAN_APP_ID` — a GitHub Actions secret holding your DigitalOcean App Platform
  app's ID, referenced (not hardcoded) in the "Trigger rolling deploy" step.

## Phase 1: Prerequisites

Verify the required CLI tools are installed:

1. `git --version`
2. `gh --version`
3. `doctl version`
4. `docker --version`

Authenticate each CLI that requires it:

5. `gh auth login`
6. `doctl auth init`

## Phase 2: Initialize the local repository

7. `git init`
8. `git add .`
9. `git commit -m "initial commit"`

## Phase 3: Create the GitHub repository

10. `gh repo create async-batch-processor --public --source=. --push`

   This creates the GitHub repo, sets it as the `origin` remote, and pushes the initial
   commit in one step.

## Phase 4: Configure secrets

11. `gh secret set DIGITALOCEAN_ACCESS_TOKEN`

   You'll be prompted to paste a DigitalOcean API token (Personal Access Token with
   read/write scope) generated from the DigitalOcean control panel. This secret is consumed
   by the `deploy` job in `ci.yml` (via `digitalocean/action-doctl@v2`) to authenticate
   `doctl` in CI.

12. `gh secret set DIGITALOCEAN_APP_ID`

   Paste the App Platform app ID this deploy job should trigger a new deployment for (see
   step 15 for how to find/create it). Required by the "Trigger rolling deploy" step in
   `ci.yml`.

## Phase 5: Push and trigger CI/CD

13. `git push -u origin main`

   (If step 10 already pushed everything, this is a no-op / fast-forward — included here
   for completeness since it's the command that triggers the pipeline on any subsequent
   push.)

Pushing to `main` triggers the `ci` job in `.github/workflows/ci.yml`, which:

- installs dependencies (`pip install -e ".[dev]"`)
- lints with `ruff check app/`
- type-checks with `mypy app/`
- runs tests with coverage (`pytest --cov=app --cov-fail-under=80`)

If `ci` succeeds **and** the push was to `main` (not a PR), the `deploy` job then runs:

- logs in to DigitalOcean Container Registry (`doctl registry login`)
- builds the Docker image from `Dockerfile`
- pushes the image to DOCR
- triggers a rolling deployment via `doctl apps create-deployment $DIGITALOCEAN_APP_ID`

## Phase 6: One-time DigitalOcean resource setup

Before the `deploy` job above can succeed, these DigitalOcean-side resources need to exist
once:

14. `doctl registry create <YOUR_REGISTRY_NAME>` (skip if you already have a registry)

15. Create a DigitalOcean App Platform app (via the control panel or `doctl apps create`
    with an app spec), pointing its image source at
    `registry.digitalocean.com/<YOUR_REGISTRY_NAME>/async-batch-processor`. Note the app's
    ID — that's what goes into the `DIGITALOCEAN_APP_ID` secret from step 12.

16. Edit `.github/workflows/ci.yml` and replace both occurrences of `<YOUR_REGISTRY_NAME>`
    with the registry name from step 14, then commit and push the change (repeats steps
    8-9 and 13 for this one file).

## Phase 7: Verify the deployment

17. `gh run list`

   Confirm the latest workflow run for `main` completed successfully (or check the
   "Actions" tab on GitHub).

18. `curl -i https://<your-app-domain>/health`

   Confirm the deployed app responds `200 OK` with `{"status": "ok"}` (see
   `app/routers/health.py`).

19. `doctl apps list`

   Confirm the app's `Active Deployment` phase shows `ACTIVE` and matches the latest image.

## Troubleshooting

If a workflow step fails, work through these in order:

- **CI job failed (lint/type-check/tests)**: `gh run view --log-failed`
  Shows only the log output for the failed step(s) of the most recent run, without paging
  through every successful step.

- **Deploy job failed due to a missing/incorrect secret**: `gh secret list`
  Confirms `DIGITALOCEAN_ACCESS_TOKEN` and `DIGITALOCEAN_APP_ID` are present (secret
  *values* are never shown, only names — if one is missing, re-run the corresponding
  `gh secret set` command from Phase 4).

- **Deploy job failed pushing to the registry**: `doctl registry login --expiry-seconds 1200`
  Run this locally to confirm your DigitalOcean token has registry access and that the
  registry name in `ci.yml` matches an existing registry (`doctl registry get`). If this
  fails locally, the same push will fail in CI with the same credentials.

- **App Platform deployment fails to pick up the new image**: verify the app spec's image
  source matches `registry.digitalocean.com/<YOUR_REGISTRY_NAME>/async-batch-processor`
  exactly, and that `doctl apps create-deployment <APP_ID>` was called with the correct
  app ID (`doctl apps list` shows valid IDs).
