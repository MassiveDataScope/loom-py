# Contributing

loom-py is developed trunk-based: every change is a short pull request to
`master`, and nothing is released until the release pull request is merged.

## Pull requests

- Branch from `master` and open the pull request against `master`.
- The pull request title becomes the squash commit, and the changelog is written
  from it, so `pr-title` checks it: a Conventional Commit
  (`type(scope): summary`) whose scope is a package under `src/loom` or one of
  `logging`, `ci`, `docs`, `deps`, `deps-dev`.
- A breaking change (`!` after the type or scope) needs the `major` label and a
  change to its upgrade guide under `docs/migration/`.
- `ci-pr` runs the tests on the pull request and again in the merge queue.

## Releases

release-please keeps one release pull request open on `master`, titled
`chore(master): release X.Y.Z`. Each merged `feat` or `fix` updates its version
and its `CHANGELOG.md` entry. Merging it is the decision to release:
`release.yml` tags `vX.Y.Z`, creates the GitHub release and publishes to PyPI.

Every other commit that lands on `master` is published to TestPyPI as a dev
build (`X.Y.Z.devN`); the run summary of `release.yml` links it.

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
4. release-please opens `chore(release/X.Y): release X.Y.Z` on that branch.
   Merging it publishes the patch to PyPI.

A release branch ships no TestPyPI dev builds: their versions would collide
with `master`'s.
