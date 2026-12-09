# Release

loom-kernel is released by [release-please](https://github.com/googleapis/release-please),
the same setup as beecrawl. Everything the release writes (the release pull request, its
commits, the `vX.Y.Z` tag and the GitHub release) is written by the `periplo-release-bot`
GitHub App.

## How a release happens

1. Every pull request into `master` has a Conventional Commit title (`feat:`, `fix:`,
   `perf:`, `refactor:`, `docs:`, `chore:`, ...); the `pr-title` job in `ci-pr` refuses
   any other. The squash commit on `master` is that title alone.
2. On each push to `master`, `release.yml` runs release-please, which keeps one release
   pull request open with the next version and its `CHANGELOG.md` entry:
   `feat` bumps the minor, `fix` and `perf` the patch, a `!` after the type the major.
   `docs`, `chore`, `ci`, `test`, `build` and `refactor` release nothing on their own.
3. Merging the release pull request creates the tag and the GitHub release. The same
   workflow then builds the tag, checks the released guard revisions against the last
   wheel on PyPI, and uploads through trusted publishing.

A title with `!` also needs the `major` label (`major-bump-guard.yml`): a new major is a
team decision.

## What this repository owns

- **The version's source.** `project.version` is dynamic: `hatch-vcs` reads it from the
  tag. `version.txt` and `.release-please-manifest.json` are release-please's record of
  the last release; nothing builds from them.
- **The prereleases.** A `feat`, `fix`, `perf` or `refactor` pull request publishes
  `X.Y.Z.devN` to TestPyPI from `ci-pr`; the version is what `hatch-vcs` derives from the
  last tag.
- **The upload.** The `publish` job in `release.yml`: PyPI's trusted publisher names
  this file.

## Settings outside the repository

- The `periplo-release-bot` App is installed on this repository, and the workflow reads
  `vars.RELEASE_APP_CLIENT_ID` and `secrets.RELEASE_APP_PRIVATE_KEY`.
- Squash merge only, with the pull request title as the commit and an empty body.
