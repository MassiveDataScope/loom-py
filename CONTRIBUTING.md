# Contributing

loom-py is developed trunk-based: every change is a short pull request to
`master`, and nothing is released until the release pull request is merged.

## Pull requests

- Branch from `master` and open the pull request against `master`.
- The pull request title becomes the squash commit, and the changelog is written
  from it, so `pr-title` checks it: a Conventional Commit
  (`type(scope): summary`) whose scope is a package under `src/loom` or one of
  `logging`, `devtools`, `ci`, `docs`, `deps`, `deps-dev`.
- A breaking change (`!` after the type or scope) needs the `major` label and a
  change to its upgrade guide under `docs/migration/`.
- `ci-pr` runs the tests on the pull request and again in the merge queue.

## Releases

release-please keeps one release pull request open on `master`, titled
`chore: release X.Y.Z`. Each merged `feat`, `fix` or `perf` updates its version
and its `CHANGELOG.md` entry: `feat` bumps the minor, `fix` and `perf` the
patch, a `!` the major. Merging it is the decision to release: `release.yml`
tags `vX.Y.Z`, creates the GitHub release, checks the released guard revisions
against the previous release of the same line and publishes to PyPI.

Any other push to `master` publishes a dev build (`X.Y.Z.devN`) to TestPyPI;
the run summary of `release.yml` links it. Pushes that land while a release run
is busy are built together, as the latest of them.

A run also ships `loom-devtools` (`devtools/`), after the `loom-kernel` it pins
and under the same version. A release asks for two approvals of the `pypi`
environment, `loom-devtools`' once `loom-kernel` is published; the next run of
the branch waits for both. When only `loom-devtools` failed, re-run the run; a
later push also finishes its last release, but not one already followed by
another, nor a dev build. If its build is broken at the tag, that version stays
without `loom-devtools` and the fix goes in the next release.

If a release run fails, re-run it: a run publishes the last release in its
history whose wheel or sdist PyPI lacks, so the re-run, or the next push,
builds that tag and uploads what is missing. Until then, pushes to `master`
ship no dev build. Release tags are immutable. If release-please failed after
tagging, first label the merged release pull request `autorelease: tagged` in
place of `autorelease: pending`, so the re-run does not try to release it
again.

The version comes from the tag through `hatch-vcs`. `version.txt` and
`.release-please-manifest.json` are release-please's record of the last
release; nothing builds from them.

Outside the repository: the `periplo-release-bot` GitHub App, read through
`vars.RELEASE_APP_CLIENT_ID` and `secrets.RELEASE_APP_PRIVATE_KEY`, writes the
release pull request, the tag and the GitHub release; PyPI's and TestPyPI's
trusted publishers name `release.yml`, in the `pypi` and `testpypi`
environments; pull requests merge by squash, with the title as the commit and
an empty body.

## A fix for an older release line

When a released line needs a fix that `master` cannot ship yet, because
`master` already holds unreleased breaking changes:

1. Fix it on `master` first, with an ordinary pull request.
2. If `release/X.Y` does not exist yet, create it from the line's last tag, for
   example `git push origin v12.1.0:refs/heads/release/12.1`. Its first pull
   request sets `"make-latest": false` in its `release-please-config.json`, so
   its releases never become GitHub's latest; `release.yml` refuses to release
   from a release branch without it.
3. Cherry-pick the fix into a pull request against `release/X.Y`. The same
   checks run.
4. release-please opens `chore: release X.Y.Z` on that branch.
   Merging it publishes the patch to PyPI.

A release branch ships no TestPyPI dev builds: their versions would collide
with `master`'s.
