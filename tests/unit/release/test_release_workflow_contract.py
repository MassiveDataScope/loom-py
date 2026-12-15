"""Contract tests for loom-py's release: release-please through the release App.

They pin what a reader of this repository could get wrong: who writes the release,
that the build ships only the tag's version, that the upload stays in this file
for PyPI's trusted publisher, and that a pull request title is what decides it all.
"""

from __future__ import annotations

import json
import os
import subprocess
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

ROOT = Path(__file__).parents[3]
WORKFLOWS = ROOT / ".github" / "workflows"
RELEASE_PLEASE = "googleapis/release-please-action"
APP_TOKEN = "actions/create-github-app-token"
DIAGNOSTIC = {"rule": "r", "startColumn": 1, "endColumn": 2, "lineCount": 1}
RELEASE_CONFIG = json.loads((ROOT / "release-please-config.json").read_text(encoding="utf-8"))


def _workflow(name: str) -> dict[str, Any]:
    return cast(dict[str, Any], yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8")))


def _triggers(name: str) -> dict[str, Any]:
    workflow = cast(dict[Any, Any], _workflow(name))
    return cast(dict[str, Any], workflow.get("on", workflow.get(True)))


def _job(workflow: str, job: str) -> dict[str, Any]:
    return cast(dict[str, Any], cast(dict[str, Any], _workflow(workflow)["jobs"])[job])


def _steps(workflow: str, job: str) -> list[dict[str, Any]]:
    return cast(list[dict[str, Any]], _job(workflow, job)["steps"])


def _step(workflow: str, job: str, step_id: str) -> dict[str, Any]:
    return next(s for s in _steps(workflow, job) if s.get("id") == step_id)


def _steps_using(workflow: str, job: str, action: str) -> list[dict[str, Any]]:
    return [s for s in _steps(workflow, job) if str(s.get("uses", "")).startswith(action)]


def _step_using(workflow: str, job: str, action: str) -> dict[str, Any]:
    return _steps_using(workflow, job, action)[0]


def _pyproject() -> dict[str, Any]:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def _run_step(
    workflow: str,
    job: str,
    step_id: str,
    env: dict[str, str],
    tmp_path: Path,
    *,
    cwd: Path = ROOT,
) -> tuple[bool, str]:
    """Runs a step's own script, as the runner would, and returns (passed, output)."""
    step = _step(workflow, job, step_id)
    output = tmp_path / "github_output"
    run = subprocess.run(
        ["bash", "-e", "-c", step["run"]],
        env={**os.environ, **step.get("env", {}), **env, "GITHUB_OUTPUT": str(output)},
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    written = output.read_text(encoding="utf-8") if output.exists() else ""
    return run.returncode == 0, run.stdout + written


def _title_check(title: str, tmp_path: Path) -> tuple[bool, str]:
    return _run_step("pr-title.yml", "pr-title", "title", {"TITLE": title}, tmp_path)


@dataclass(frozen=True)
class GitRepository:
    """A throwaway repository a step's script runs in."""

    path: Path

    @classmethod
    def create(cls, path: Path) -> GitRepository:
        path.mkdir()
        repository = cls(path)
        repository.git("init", "-q", "-b", "master")
        return repository

    def git(self, *args: str) -> str:
        run = subprocess.run(
            ["git", *args], cwd=self.path, check=True, capture_output=True, text=True
        )
        return run.stdout.strip()

    def head(self) -> str:
        return self.git("rev-parse", "HEAD")

    def commit(self, *tags: str, files: dict[str, str] | None = None) -> None:
        for name, text in (files or {}).items():
            (self.path / name).parent.mkdir(parents=True, exist_ok=True)
            (self.path / name).write_text(text)
            self.git("add", name)
        self.git(
            "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "c"
        )
        for tag in tags:
            self.git("tag", "-f", tag)


class TestReleasePleaseWritesTheRelease:
    def test_it_runs_on_every_push_to_master_or_a_release_branch(self) -> None:
        assert _triggers("release.yml") == {"push": {"branches": ["master", "release/**"]}}

    def test_each_branch_keeps_its_own_release_pull_request(self) -> None:
        release = _step_using("release.yml", "release-please", RELEASE_PLEASE)
        assert release["with"]["target-branch"] == "${{ github.ref_name }}"
        assert _workflow("release.yml")["concurrency"]["group"] == "release-${{ github.ref_name }}"

    def test_the_action_is_pinned_to_a_commit(self) -> None:
        uses = cast(str, _step_using("release.yml", "release-please", RELEASE_PLEASE)["uses"])
        assert len(uses.partition("@")[2].split()[0]) == 40

    def test_it_writes_with_the_release_app_token(self) -> None:
        app = _step_using("release.yml", "release-please", APP_TOKEN)
        release = _step_using("release.yml", "release-please", RELEASE_PLEASE)
        assert app["with"]["client-id"] == "${{ vars.RELEASE_APP_CLIENT_ID }}"
        assert app["with"]["private-key"] == "${{ secrets.RELEASE_APP_PRIVATE_KEY }}"
        assert release["with"]["token"] == f"${{{{ steps.{app['id']}.outputs.token }}}}"

    def test_the_workflow_token_has_no_permission(self) -> None:
        assert _workflow("release.yml")["permissions"] == {}

    def test_the_manifest_and_version_file_record_the_same_release(self) -> None:
        manifest = json.loads((ROOT / ".release-please-manifest.json").read_text(encoding="utf-8"))
        version = (ROOT / "version.txt").read_text(encoding="utf-8").strip()
        assert manifest == {".": version}

    def test_tags_are_plain_versions(self) -> None:
        config = RELEASE_CONFIG
        assert config["include-component-in-tag"] is False
        assert config["packages"]["."]["release-type"] == "simple"


class TestOnlyMasterMakesTheLatestRelease:
    def test_master_leaves_the_latest_release_to_github(self) -> None:
        assert "make-latest" not in RELEASE_CONFIG
        assert _step("release.yml", "release-please", "latest")["if"] == (
            "${{ github.ref_name != 'master' }}"
        )

    @pytest.mark.parametrize(
        ("config", "releases"),
        [
            ("{}", False),
            ('{"make-latest": false}', True),
            ('{"packages": {".": {"make-latest": false}}}', True),
            ('{"make-latest": false, "packages": {".": {"make-latest": true}}}', False),
        ],
        ids=["unset", "top-level", "package", "package-overrides"],
    )
    def test_a_release_branch_releases_only_when_it_is_not_the_latest(
        self, config: str, releases: bool, tmp_path: Path
    ) -> None:
        (tmp_path / "release-please-config.json").write_text(config)
        passed, output = _run_step(
            "release.yml", "release-please", "latest", {}, tmp_path, cwd=tmp_path
        )
        assert passed is releases, output


class TestARunKnowsItsRelease:
    """A run publishes the tag release-please created or the last one PyPI lacks."""

    WHEEL_AND_SDIST = json.dumps(
        {"urls": [{"packagetype": "bdist_wheel"}, {"packagetype": "sdist"}]}
    )
    SDIST_ONLY = json.dumps({"urls": [{"packagetype": "sdist"}]})
    DEVTOOLS = {"devtools/pyproject.toml": "[project]\n"}
    KERNEL_URL = "https://pypi.org/pypi/loom-kernel/12.0.0/json"
    DEVTOOLS_URL = "https://pypi.org/pypi/loom-devtools/12.0.0/json"

    @pytest.mark.parametrize(
        ("created", "tags", "pypi", "expected"),
        [
            ("v12.0.0", ["v12.0.0"], None, "v12.0.0"),
            ("", ["v12.0.0", "v12"], ("404", "{}"), "v12.0.0"),
            ("", ["v12.0.0"], ("200", WHEEL_AND_SDIST), ""),
            ("", ["v12.0.0"], ("200", SDIST_ONLY), "v12.0.0"),
            ("", ["v12"], None, ""),
            ("", ["v12.0.0rc1"], None, ""),
            ("", [], None, ""),
        ],
        ids=[
            "just-created",
            "missing-on-pypi",
            "complete-on-pypi",
            "partial-upload",
            "major-tag-only",
            "prerelease-shaped",
            "no-release",
        ],
    )
    def test_the_release_is_the_created_tag_or_the_last_one_pypi_lacks(
        self,
        created: str,
        tags: list[str],
        pypi: tuple[str, str] | None,
        expected: str,
        tmp_path: Path,
    ) -> None:
        responses = {"loom-kernel": pypi} if pypi is not None else {}
        passed, output = self._run(created, tags, responses, tmp_path)
        assert passed, output
        assert f"tag={expected}\n" in output
        assert f"version={expected.removeprefix('v')}\n" in output
        assert "has_devtools=false\n" in output
        assert self._asked(tmp_path) == ([self.KERNEL_URL] if pypi is not None else [])

    def test_a_release_tagged_on_an_earlier_commit_is_still_found(self, tmp_path: Path) -> None:
        passed, output = self._run(
            "", ["v12.0.0"], {"loom-kernel": ("404", "{}")}, tmp_path, later_commits=1
        )
        assert passed, output
        assert "tag=v12.0.0\n" in output

    @pytest.mark.parametrize(
        "pypi", [("503", "{}"), ("fail", "")], ids=["pypi-error", "unreachable"]
    )
    def test_an_unreadable_pypi_fails_the_run(self, pypi: tuple[str, str], tmp_path: Path) -> None:
        passed, output = self._run("", ["v12.0.0"], {"loom-kernel": pypi}, tmp_path)
        assert not passed, output

    @pytest.mark.parametrize(
        ("kernel", "devtools", "tag", "devtools_tag", "has_devtools"),
        [
            (("404", "{}"), ("404", "{}"), "v12.0.0", "v12.0.0", "true"),
            (("200", WHEEL_AND_SDIST), ("404", "{}"), "", "v12.0.0", "true"),
            (("200", WHEEL_AND_SDIST), ("200", SDIST_ONLY), "", "v12.0.0", "true"),
            (("404", "{}"), ("200", WHEEL_AND_SDIST), "v12.0.0", "", "false"),
            (("200", WHEEL_AND_SDIST), ("200", WHEEL_AND_SDIST), "", "", "true"),
        ],
        ids=[
            "both-missing",
            "only-devtools-missing",
            "only-devtools-partial",
            "only-kernel-missing",
            "both-complete",
        ],
    )
    def test_loom_kernel_alone_decides_its_release_and_devtools_follows(
        self,
        kernel: tuple[str, str],
        devtools: tuple[str, str],
        tag: str,
        devtools_tag: str,
        has_devtools: str,
        tmp_path: Path,
    ) -> None:
        """A loom-kernel already on PyPI ships no release again: its dev build goes on.

        A loom-kernel release whose loom-devtools is complete builds no
        loom-devtools; a push that releases nothing builds a dev one.
        """
        passed, output = self._run(
            "",
            ["v12.0.0"],
            {"loom-kernel": kernel, "loom-devtools": devtools},
            tmp_path,
            files=self.DEVTOOLS,
        )
        assert passed, output
        assert f"tag={tag}\n" in output
        assert f"devtools_tag={devtools_tag}\n" in output
        assert f"devtools_version={devtools_tag.removeprefix('v')}\n" in output
        assert f"has_devtools={has_devtools}\n" in output
        assert self._asked(tmp_path) == [self.KERNEL_URL, self.DEVTOOLS_URL]

    @pytest.mark.parametrize(
        ("kernel", "tag"),
        [(("404", "{}"), "v12.0.0"), (("200", WHEEL_AND_SDIST), "")],
        ids=["kernel-missing", "kernel-complete"],
    )
    @pytest.mark.parametrize(
        "devtools", [("503", "{}"), ("fail", "")], ids=["pypi-error", "unreachable"]
    )
    def test_an_unreadable_pypi_for_devtools_never_holds_the_kernel_back(
        self,
        kernel: tuple[str, str],
        tag: str,
        devtools: tuple[str, str],
        tmp_path: Path,
    ) -> None:
        passed, output = self._run(
            "",
            ["v12.0.0"],
            {"loom-kernel": kernel, "loom-devtools": devtools},
            tmp_path,
            files=self.DEVTOOLS,
        )
        assert passed, output
        assert f"tag={tag}\n" in output
        assert "devtools_tag=\n" in output
        assert "::warning::" in output and "for loom-devtools 12.0.0" in output

    def test_a_created_tag_with_devtools_releases_both(self, tmp_path: Path) -> None:
        passed, output = self._run("v12.0.0", ["v12.0.0"], {}, tmp_path, files=self.DEVTOOLS)
        assert passed, output
        assert "tag=v12.0.0\n" in output
        assert "devtools_tag=v12.0.0\n" in output
        assert "has_devtools=true\n" in output
        assert self._asked(tmp_path) == []

    def test_a_tag_without_devtools_releases_as_before_on_a_commit_with_it(
        self, tmp_path: Path
    ) -> None:
        """v11.1.0 predates loom-devtools: its run neither asks for, builds nor uploads it."""
        passed, output = self._run(
            "",
            ["v12.0.0"],
            {"loom-kernel": ("404", "{}")},
            tmp_path,
            later_commits=1,
            later_files=self.DEVTOOLS,
        )
        assert passed, output
        assert "tag=v12.0.0\n" in output
        assert "devtools_tag=\n" in output
        assert "has_devtools=false\n" in output
        assert self._asked(tmp_path) == [self.KERNEL_URL]

    @pytest.mark.parametrize(
        ("files", "has_devtools"),
        [(DEVTOOLS, "true"), ({}, "false")],
        ids=["commit-with-devtools", "commit-without-devtools"],
    )
    def test_a_push_without_a_release_reads_devtools_from_its_commit(
        self, files: dict[str, str], has_devtools: str, tmp_path: Path
    ) -> None:
        passed, output = self._run("", [], {}, tmp_path, files=files)
        assert passed, output
        assert "tag=\n" in output
        assert "devtools_tag=\n" in output
        assert f"has_devtools={has_devtools}\n" in output

    def test_a_commit_that_does_not_resolve_fails_the_run(self, tmp_path: Path) -> None:
        passed, output = self._run("", [], {}, tmp_path, sha="0" * 40)
        assert not passed, output
        assert "has_devtools=" not in output

    @staticmethod
    def _asked(tmp_path: Path) -> list[str]:
        asked = tmp_path / "asked"
        if not asked.exists():
            return []
        return [line.split()[-1] for line in asked.read_text().splitlines()]

    @staticmethod
    def _run(
        created: str,
        tags: list[str],
        pypi: dict[str, tuple[str, str]],
        tmp_path: Path,
        *,
        later_commits: int = 0,
        files: dict[str, str] | None = None,
        later_files: dict[str, str] | None = None,
        sha: str = "",
    ) -> tuple[bool, str]:
        """Runs the step in a repository whose PyPI answers *pypi*, per project."""
        repository = GitRepository.create(tmp_path / "repository")
        repository.commit(*tags, files=files)
        for _ in range(later_commits):
            repository.commit(files=later_files)
        fake_bin = tmp_path / "bin"
        fake_bin.mkdir()
        responses = tmp_path / "pypi"
        responses.mkdir()
        for project, (status, body) in pypi.items():
            (responses / f"{project}.status").write_text(status)
            (responses / f"{project}.json").write_text(body)
        curl = fake_bin / "curl"
        curl.write_text(
            "#!/bin/sh\n"
            f'echo "$@" >> "{tmp_path / "asked"}"\n'
            'url=""; out=""\n'
            'while [ "$#" -gt 0 ]; do\n'
            '  case "$1" in -o) out="$2"; shift ;; https://*) url="$1" ;; esac\n'
            "  shift\n"
            "done\n"
            'project="$(echo "$url" | cut -d/ -f5)"\n'
            f'status="$(cat "{responses}/$project.status" 2>/dev/null || echo unexpected)"\n'
            '[ "$status" = fail ] && exit 7\n'
            f'cp "{responses}/$project.json" "$out" 2>/dev/null\n'
            'printf %s "$status"\n'
        )
        curl.chmod(0o755)
        return _run_step(
            "release.yml",
            "release",
            "tag",
            {
                "CREATED": created,
                "GITHUB_SHA": sha or repository.head(),
                "RUNNER_TEMP": str(tmp_path),
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
            },
            tmp_path,
            cwd=repository.path,
        )


HAS_DEVTOOLS = "needs.release.outputs.has_devtools == 'true'"


def _uploads() -> dict[str, list[dict[str, Any]]]:
    """The upload steps of each release.yml job that has any."""
    jobs = cast(dict[str, Any], _workflow("release.yml")["jobs"])
    found = {
        name: _steps_using("release.yml", name, "pypa/gh-action-pypi-publish") for name in jobs
    }
    return {name: steps for name, steps in found.items() if steps}


def _run_script(script: str, cwd: Path, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", "-e", "-c", script],
        env={**os.environ, **env},
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )


class TestTheBuildShipsTheTagOrTheCommit:
    def test_a_release_builds_its_tag_and_any_other_push_its_commit(self) -> None:
        checkout = _step_using("release.yml", "build", "actions/checkout")
        assert checkout["with"]["ref"] == "${{ needs.release.outputs.tag || github.sha }}"
        assert "if" not in _job("release.yml", "build")
        for job in ("build-devtools", "devtools-index"):
            checkout = _step_using("release.yml", job, "actions/checkout")
            assert checkout["with"]["ref"] == (
                "${{ needs.release.outputs.devtools_tag || github.sha }}"
            )

    def test_a_release_distribution_of_another_version_is_refused(self) -> None:
        commands = " ".join(str(s.get("run", "")) for s in _steps("release.yml", "build"))
        assert "dist/kernel/loom_kernel-${VERSION}-py3-none-any.whl" in commands
        assert "twine check --strict dist/kernel/*" in commands

    def test_loom_kernel_builds_without_anything_of_devtools(self) -> None:
        """A failure of loom-devtools can never hold a loom-kernel release back."""
        build = _job("release.yml", "build")
        assert build["needs"] == "release"
        assert "devtools" not in json.dumps(build)
        commands = " ".join(str(s.get("run", "")) for s in build["steps"])
        assert "uv build --out-dir dist/kernel" in commands

    def test_only_a_ref_with_devtools_builds_devtools(self) -> None:
        for job in ("devtools-index", "build-devtools"):
            assert _job("release.yml", job)["if"] == f"${{{{ {HAS_DEVTOOLS} }}}}"
        build = _job("release.yml", "build-devtools")
        assert build["needs"] == ["release", "build", "devtools-index"]
        commands = " ".join(str(s.get("run", "")) for s in build["steps"])
        assert "uv build devtools --out-dir dist/devtools" in commands
        assert "twine check --strict dist/devtools/*" in commands

    @pytest.mark.parametrize(
        ("devtools_version", "kernel_version", "passes"),
        [
            ("12.0.0", "12.0.1.dev2", True),
            ("12.0.1", "12.0.0", False),
            ("", "12.0.0", True),
            ("", "12.0.1", False),
        ],
        ids=["release-of-its-tag", "release-of-another", "dev-as-kernel", "dev-not-as-kernel"],
    )
    def test_loom_devtools_carries_its_release_or_the_kernel_build_version(
        self, devtools_version: str, kernel_version: str, passes: bool, tmp_path: Path
    ) -> None:
        """A run finishing a loom-devtools release builds its tag; any other, the commit."""
        build = _job("release.yml", "build-devtools")
        assert build["env"] == {
            "DEVTOOLS_VERSION": "${{ needs.release.outputs.devtools_version }}",
            "KERNEL_VERSION": "${{ needs.build.outputs.version }}",
        }
        step = next(s for s in build["steps"] if "KERNEL_VERSION" in str(s.get("run")))
        (tmp_path / "dist" / "devtools").mkdir(parents=True)
        (tmp_path / "dist" / "devtools" / "loom_devtools-12.0.0-py3-none-any.whl").touch()
        run = _run_script(
            step["run"],
            tmp_path,
            DEVTOOLS_VERSION=devtools_version,
            KERNEL_VERSION=kernel_version,
        )
        assert (run.returncode == 0) is passes

    def test_only_a_release_meets_the_released_guard(self) -> None:
        guard = _job("release.yml", "released-guard")
        assert guard["if"] == "${{ needs.release.outputs.tag != '' }}"


class TestTheUploadIsWhatTheBuildHashed:
    """An artifact is storage another job could write to: each upload checks the build's hashes."""

    @pytest.mark.parametrize(
        ("build", "directory"),
        [("build", "dist/kernel"), ("build-devtools", "dist/devtools")],
    )
    def test_each_build_hashes_what_it_uploads(
        self, build: str, directory: str, tmp_path: Path
    ) -> None:
        job = _job("release.yml", build)
        assert job["outputs"]["sha256sums"] == "${{ steps.built.outputs.sha256sums }}"
        upload = _step_using("release.yml", build, "actions/upload-artifact")
        assert upload["with"]["path"] == f"{directory}/"
        sums = self._hash(build, directory, tmp_path)
        assert [line.split()[1] for line in sums.splitlines()] == ["a.tar.gz", "a.whl"]

    @pytest.mark.parametrize(
        ("publisher", "build", "directory"),
        [
            ("publish", "build", "dist/kernel"),
            ("dev-publish", "build", "dist/kernel"),
            ("publish-devtools", "build-devtools", "dist/devtools"),
            ("dev-publish-devtools", "build-devtools", "dist/devtools"),
        ],
    )
    def test_each_upload_checks_the_hashes_before_uploading(
        self, publisher: str, build: str, directory: str, tmp_path: Path
    ) -> None:
        steps = _steps("release.yml", publisher)
        names = [s.get("name") for s in steps]
        upload = next(i for i, s in enumerate(steps) if "pypa/" in str(s.get("uses", "")))
        assert names.index("Verify the distributions") < upload
        verify = steps[names.index("Verify the distributions")]
        assert verify["env"]["SHA256SUMS"] == f"${{{{ needs.{build}.outputs.sha256sums }}}}"
        assert build in _job("release.yml", publisher)["needs"]
        sums = self._hash(build, directory, tmp_path)

        def verified() -> bool:
            run = _run_script(verify["run"], tmp_path, SHA256SUMS=sums, RUNNER_TEMP=str(tmp_path))
            return run.returncode == 0

        assert verified()
        (tmp_path / directory / "a.whl").write_text("tampered")
        assert not verified()
        (tmp_path / directory / "a.whl").write_text("wheel")
        (tmp_path / directory / "b.whl").write_text("slipped in")
        assert not verified()

    @staticmethod
    def _hash(build: str, directory: str, tmp_path: Path) -> str:
        """The sha256sums output the build's step writes for two files."""
        (tmp_path / directory).mkdir(parents=True, exist_ok=True)
        (tmp_path / directory / "a.whl").write_text("wheel")
        (tmp_path / directory / "a.tar.gz").write_text("sdist")
        script = str(_step("release.yml", build, "built")["run"])
        output = tmp_path / "github_output"
        output.unlink(missing_ok=True)
        run = _run_script(script, tmp_path, GITHUB_OUTPUT=str(output))
        assert run.returncode == 0, run.stderr
        text = output.read_text()
        return text.split("sha256sums<<SHA256SUMS\n")[1].split("SHA256SUMS\n")[0].strip()


class TestThePublishStaysHere:
    """PyPI's trusted publisher names this file, so the upload runs here."""

    def test_it_waits_for_the_build_and_the_released_guard(self) -> None:
        assert _job("release.yml", "publish")["needs"] == ["release", "build", "released-guard"]

    def test_the_released_guard_reads_the_kernel_wheel(self) -> None:
        script = " ".join(str(s.get("run", "")) for s in _steps("release.yml", "released-guard"))
        assert "candidate=(dist/kernel/loom_kernel-*.whl)" in script

    def test_each_job_uploads_one_project(self) -> None:
        """pypa/gh-action-pypi-publish supports one invocation per job."""
        uploads = _uploads()
        assert set(uploads) == {
            "publish",
            "publish-devtools",
            "dev-publish",
            "dev-publish-devtools",
        }
        assert all(len(steps) == 1 for steps in uploads.values())
        directories = {job: steps[0]["with"]["packages-dir"] for job, steps in uploads.items()}
        assert directories == {
            "publish": "dist/kernel/",
            "dev-publish": "dist/kernel/",
            "publish-devtools": "dist/devtools/",
            "dev-publish-devtools": "dist/devtools/",
        }

    def test_loom_devtools_uploads_only_after_loom_kernel(self) -> None:
        """Its pin needs loom-kernel on the index; a failure of its own leaves loom-kernel out."""
        publish = _job("release.yml", "publish-devtools")
        assert publish["needs"] == ["release", "build-devtools", "publish"]
        assert publish["if"] == (
            "${{ !cancelled() && needs.release.outputs.devtools_tag != ''"
            " && needs.build-devtools.result == 'success'"
            " && (needs.publish.result == 'success' || needs.release.outputs.tag == '') }}"
        )
        assert publish["environment"] == "pypi"

    def test_the_released_guard_compares_against_the_previous_release_of_its_line(
        self, tmp_path: Path
    ) -> None:
        repository = GitRepository.create(tmp_path / "repository")
        repository.commit("v11.0.0", "v11")
        repository.commit("v11.1.0", "v11")
        repository.commit("v11.1.1")
        script = next(
            str(s["run"])
            for s in _steps("release.yml", "released-guard")
            if "previous_tag" in str(s.get("run"))
        )
        lookup = next(line for line in script.splitlines() if "previous_tag=" in line)
        run = subprocess.run(
            ["bash", "-e", "-c", f'{lookup}\necho "$previous_tag"'],
            env={**os.environ, "TAG": "v11.1.1"},
            cwd=repository.path,
            capture_output=True,
            text=True,
            check=True,
        )
        assert run.stdout.strip() == "v11.1.0"
        assert '"loom-kernel==${previous_tag#v}"' in script
        assert "check_released_guard.sh wheel" in script

    def test_every_upload_carries_the_oidc_identity_and_no_password(self) -> None:
        for job, steps in _uploads().items():
            assert _job("release.yml", job)["permissions"] == {"id-token": "write"}, job
            assert "password" not in steps[0]["with"], job
        assert _job("release.yml", "publish")["environment"] == "pypi"

    def test_a_rerun_finishes_a_partial_upload(self) -> None:
        for job, steps in _uploads().items():
            assert steps[0]["with"]["skip-existing"] is True, job

    def test_no_index_token_is_read_by_any_workflow(self) -> None:
        for workflow in WORKFLOWS.glob("*.yml"):
            assert "PYPI_API_TOKEN" not in workflow.read_text(encoding="utf-8"), workflow.name


class TestTheTitleDecides:
    @pytest.mark.parametrize(
        ("title", "breaking"),
        [
            ("feat!: loom 12", "true"),
            ("refactor(http)!: x", "true"),
            ("fix(ai,prefect,etl): x", ""),
            ("perf(core,logging): x", ""),
            ("chore(deps): bump a", ""),
            ("chore(deps-dev): bump b", ""),
        ],
    )
    def test_a_conventional_title_with_known_scopes_passes(
        self, title: str, breaking: str, tmp_path: Path
    ) -> None:
        passed, output = _title_check(title, tmp_path)
        assert passed, output
        assert f"breaking={breaking}\n" in output

    @pytest.mark.parametrize(
        "title",
        [
            "Feat: x",
            "Merge branch 'a' into b",
            "wip stuff",
            "fix(logger): x",
            "feat(ai,lambda): x",
            "feat(,): x",
            "feat(core,): x",
        ],
    )
    def test_any_other_title_or_scope_is_refused(self, title: str, tmp_path: Path) -> None:
        passed, output = _title_check(title, tmp_path)
        assert not passed, output

    def test_release_please_titles_its_pull_requests_by_the_same_rules(
        self, tmp_path: Path
    ) -> None:
        pattern = RELEASE_CONFIG["pull-request-title-pattern"]
        passed, output = _title_check(pattern.replace("${version}", "12.0.1"), tmp_path)
        assert passed, output
        assert "breaking=\n" in output

    @pytest.mark.parametrize(
        ("has_major", "passes"), [("true", True), ("false", False)], ids=["labelled", "unlabelled"]
    )
    def test_a_breaking_change_needs_the_major_label(
        self, has_major: str, passes: bool, tmp_path: Path
    ) -> None:
        major = _step("pr-title.yml", "pr-title", "major")
        assert major["env"]["HAS_MAJOR"] == (
            "${{ contains(github.event.pull_request.labels.*.name, 'major') }}"
        )
        passed, output = _run_step(
            "pr-title.yml", "pr-title", "major", {"HAS_MAJOR": has_major}, tmp_path
        )
        assert passed is passes, output

    def test_a_breaking_change_must_update_the_upgrade_guide(self) -> None:
        guide = _step("pr-title.yml", "pr-title", "guide")
        assert "docs/migration/" in guide["run"]
        assert guide["if"] == "steps.title.outputs.breaking == 'true'"
        assert _job("pr-title.yml", "pr-title")["permissions"] == {
            "contents": "read",
            "pull-requests": "read",
        }

    def test_an_edited_title_or_label_is_checked_again(self) -> None:
        types = _triggers("pr-title.yml")["pull_request"]["types"]
        assert {"edited", "labeled", "unlabeled", "synchronize"} <= set(types)

    def test_no_workflow_reads_the_branch_name_calculator(self) -> None:
        for workflow in WORKFLOWS.glob("*.yml"):
            assert "versioning-branch-semantic" not in workflow.read_text(encoding="utf-8")
        assert "semantic_branch" not in _pyproject()["tool"]


class TestOneCiForEveryChange:
    def test_it_runs_on_the_pull_request_the_merge_queue_and_the_push(self) -> None:
        triggers = _triggers("ci-pr.yml")
        assert set(triggers) == {"pull_request", "merge_group", "push"}
        assert triggers["push"]["branches"] == ["master"]
        assert triggers["pull_request"]["branches"] == [
            "master",
            "release/**",
            "multifeature/hexagonal-arch",
        ]

    def test_it_is_the_only_test_workflow(self) -> None:
        assert not (WORKFLOWS / "ci-main.yml").exists()
        assert not (WORKFLOWS / "ty.yml").exists()

    def test_ty_blocks_a_new_diagnostic_against_its_baseline(self) -> None:
        baseline = _pyproject()["tool"]["ty"]["baseline"]
        assert json.loads((ROOT / baseline).read_text(encoding="utf-8"))["files"]
        assert "continue-on-error" not in _job("ci-pr.yml", "ty")

    @pytest.mark.parametrize(
        ("base", "change", "passes"),
        [
            ({"a.py": [DIAGNOSTIC]}, {}, True),
            ({"a.py": [DIAGNOSTIC]}, {"baseline": {}}, True),
            (
                {"a.py": [DIAGNOSTIC]},
                {"rename": ("a.py", "b.py"), "baseline": {"b.py": [DIAGNOSTIC]}},
                True,
            ),
            (
                {"a.py": [DIAGNOSTIC]},
                {"rename": ("a.py", "café.py"), "baseline": {"café.py": [DIAGNOSTIC]}},
                True,
            ),
            (None, {"baseline": {"a.py": [DIAGNOSTIC, DIAGNOSTIC]}}, True),
            ({"a.py": [DIAGNOSTIC]}, {"baseline": {"a.py": [DIAGNOSTIC, DIAGNOSTIC]}}, False),
            ({"a.py": [DIAGNOSTIC]}, {"baseline": {"c.py": [DIAGNOSTIC]}}, False),
            (
                {"a.py": [DIAGNOSTIC]},
                {"baseline": {"a.py": [{**DIAGNOSTIC, "startColumn": 5}]}},
                False,
            ),
        ],
        ids=[
            "unchanged",
            "fixed",
            "file-renamed",
            "file-renamed-non-ascii",
            "first-baseline",
            "grown",
            "moved-to-another-file",
            "swapped-in-the-same-file",
        ],
    )
    def test_a_pull_request_never_records_a_new_ty_diagnostic(
        self,
        base: dict[str, Any] | None,
        change: dict[str, Any],
        passes: bool,
        tmp_path: Path,
    ) -> None:
        repository = GitRepository.create(tmp_path / "repository")
        sources = {"a.py": "x = 1\n" * 20, "c.py": "y = 2\n" * 20}
        if base is not None:
            sources["ty-baseline.json"] = json.dumps({"version": 0, "files": base})
        repository.commit(files=sources)
        if "rename" in change:
            repository.git("mv", *change["rename"])
        if "baseline" in change:
            baseline = json.dumps({"version": 0, "files": change["baseline"]})
            repository.commit(files={"ty-baseline.json": baseline})
        else:
            repository.commit()
        passed, output = _run_step(
            "ci-pr.yml",
            "ty",
            "baseline",
            {"RUNNER_TEMP": str(tmp_path)},
            tmp_path,
            cwd=repository.path,
        )
        assert passed is passes, output

    def test_the_gate_needs_every_job_but_the_drift_canary(self) -> None:
        jobs = set(_workflow("ci-pr.yml")["jobs"]) - {"gate", "pydantic-ai-canary"}
        assert set(_job("ci-pr.yml", "gate")["needs"]) == jobs
        assert {"devtools-index", "devtools"} <= jobs

    def test_devtools_builds_its_index_from_the_codegraph_job(self) -> None:
        assert _job("ci-pr.yml", "devtools")["needs"] == "devtools-index"
        node = _step_using("ci-pr.yml", "devtools-index", "actions/setup-node")
        assert node["with"]["node-version"].count(".") == 2
        install = next(
            s for s in _steps("ci-pr.yml", "devtools-index") if "npm" in s.get("run", "")
        )
        assert install["run"] == "npm ci --ignore-scripts"

    def test_the_devtools_smoke_installs_dependencies_by_hash_then_its_own_wheels(self) -> None:
        for step in _steps("ci-pr.yml", "devtools"):
            if not str(step.get("name", "")).startswith("Smoke"):
                continue
            script = str(step["run"])
            hashed = script.index("--require-hashes")
            own = script.index("--no-index --no-deps --only-binary :all:")
            assert "uv pip compile" in script and "--generate-hashes" in script
            assert hashed < own
            assert "pip check" in script

    @pytest.mark.parametrize(
        ("results", "passes"),
        [("success success", True), ("success skipped", False)],
        ids=["all-passed", "one-skipped"],
    )
    def test_the_gate_passes_only_when_every_job_passed(
        self, results: str, passes: bool, tmp_path: Path
    ) -> None:
        step = _steps("ci-pr.yml", "gate")[0]
        run = subprocess.run(
            ["bash", "-e", "-c", step["run"]],
            env={**os.environ, "RESULTS": results},
            capture_output=True,
            check=False,
        )
        assert (run.returncode == 0) is passes

    def test_the_title_check_skips_only_the_merge_queue(self) -> None:
        assert "merge_group" in _triggers("pr-title.yml")
        assert (
            _job("pr-title.yml", "pr-title")["if"] == "${{ github.event_name == 'pull_request' }}"
        )

    def test_no_check_trusts_a_branch_name(self) -> None:
        for workflow in WORKFLOWS.glob("*.yml"):
            assert "head_ref, '" not in workflow.read_text(encoding="utf-8"), workflow.name


class TestEveryOtherPushShipsADevBuild:
    """TestPyPI's trusted publisher names release.yml, so the dev build uploads there."""

    def test_it_ships_only_when_a_push_to_master_created_no_release(self) -> None:
        job = _job("release.yml", "dev-publish")
        assert job["needs"] == ["release", "build"]
        assert job["if"] == "${{ needs.release.outputs.tag == '' && github.ref_name == 'master' }}"
        assert job["environment"] == "testpypi"
        assert job["outputs"]["ship"] == "${{ steps.dev.outputs.ship }}"

    def test_loom_devtools_ships_after_the_loom_kernel_dev_build(self) -> None:
        job = _job("release.yml", "dev-publish-devtools")
        assert job["needs"] == ["release", "build", "build-devtools", "dev-publish"]
        assert job["if"] == (
            f"${{{{ needs.dev-publish.outputs.ship == 'true' && {HAS_DEVTOOLS}"
            " && needs.release.outputs.devtools_tag == '' }}"
        )
        assert job["environment"] == "testpypi"

    def test_a_release_version_never_ships_as_a_dev_build(self, tmp_path: Path) -> None:
        (tmp_path / "dist" / "kernel").mkdir(parents=True)
        (tmp_path / "dist" / "kernel" / "loom_kernel-12.0.0-py3-none-any.whl").touch()
        passed, output = _run_step("release.yml", "dev-publish", "dev", {}, tmp_path, cwd=tmp_path)
        assert passed, output
        assert "ship=false\n" in output
        steps = _steps("release.yml", "dev-publish")
        after = [s.get("id") for s in steps].index("dev") + 1
        for step in steps[after:]:
            assert step["if"] == "${{ steps.dev.outputs.ship == 'true' }}", step["name"]

    def test_it_uploads_to_testpypi(self) -> None:
        for job in ("dev-publish", "dev-publish-devtools"):
            (upload,) = _steps_using("release.yml", job, "pypa/gh-action-pypi-publish")
            assert upload["with"]["repository-url"] == "https://test.pypi.org/legacy/"

    @pytest.mark.parametrize(
        ("job", "project"),
        [("dev-publish", "loom-kernel"), ("dev-publish-devtools", "loom-devtools")],
    )
    def test_the_summary_links_the_version_on_testpypi(
        self, job: str, project: str, tmp_path: Path
    ) -> None:
        summary = tmp_path / "summary.md"
        step = _steps("release.yml", job)[-1]
        run = _run_script(
            step["run"], tmp_path, VERSION="12.0.1.dev3", GITHUB_STEP_SUMMARY=str(summary)
        )
        assert run.returncode == 0, run.stderr
        url = f"https://test.pypi.org/project/{project}/12.0.1.dev3/"
        assert summary.read_text(encoding="utf-8") == (
            f"## Dev build [{project} 12.0.1.dev3]({url}) on TestPyPI\n"
        )

    def test_the_dev_version_is_read_from_the_kernel_wheel(self, tmp_path: Path) -> None:
        (tmp_path / "dist" / "kernel").mkdir(parents=True)
        (tmp_path / "dist" / "kernel" / "loom_kernel-12.0.1.dev3-py3-none-any.whl").touch()
        passed, output = _run_step("release.yml", "dev-publish", "dev", {}, tmp_path, cwd=tmp_path)
        assert passed, output
        assert "version=12.0.1.dev3\n" in output

    def test_ci_publishes_nothing(self) -> None:
        text = (WORKFLOWS / "ci-pr.yml").read_text(encoding="utf-8")
        assert "pypa/gh-action-pypi-publish" not in text
        assert "id-token" not in text


class TestOnlyDependabotIsMergedByAWorkflow:
    def test_every_workflow_merge_is_limited_to_dependabot(self) -> None:
        for workflow in WORKFLOWS.glob("*.yml"):
            for name, job in cast(dict[str, Any], _workflow(workflow.name)["jobs"]).items():
                runs = " ".join(str(step.get("run", "")) for step in job.get("steps", []))
                if "gh pr merge" in runs:
                    login = "github.event.pull_request.user.login == 'dependabot[bot]'"
                    assert login in job["if"], f"{workflow.name}:{name}"


class TestTheVersionComesFromTheTag:
    def test_the_package_declares_no_static_version(self) -> None:
        project = _pyproject()["project"]
        assert "version" not in project
        assert project["dynamic"] == ["version"]
        assert _pyproject()["tool"]["hatch"]["version"]["source"] == "vcs"

    def test_a_dev_version_carries_no_local_label(self) -> None:
        raw = _pyproject()["tool"]["hatch"]["version"]["raw-options"]
        assert raw["local_scheme"] == "no-local-version"

    def test_the_describe_pattern_matches_only_full_versions(self) -> None:
        """A floating `v1` read as a version yields 2.devN, a release that never existed."""
        raw = _pyproject()["tool"]["hatch"]["version"]["raw-options"]
        assert "--match v[0-9]*.[0-9]*.[0-9]*" in raw["git_describe_command"]

    def test_commitizen_reads_the_version_from_the_tags(self) -> None:
        commitizen = _pyproject()["tool"]["commitizen"]
        assert commitizen["version_provider"] == "scm"
        assert "version_files" not in commitizen
