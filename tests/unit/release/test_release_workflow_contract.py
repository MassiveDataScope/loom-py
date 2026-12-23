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


def _step_using(workflow: str, job: str, action: str) -> dict[str, Any]:
    return next(s for s in _steps(workflow, job) if str(s.get("uses", "")).startswith(action))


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

    def git(self, *args: str) -> None:
        subprocess.run(["git", *args], cwd=self.path, check=True, capture_output=True)

    def commit(self, *tags: str, files: dict[str, str] | None = None) -> None:
        for name, text in (files or {}).items():
            (self.path / name).write_text(text)
            self.git("add", name)
        self.git(
            "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "c"
        )
        for tag in tags:
            self.git("tag", "-f", tag)


WHEEL_AND_SDIST = json.dumps({"urls": [{"packagetype": "bdist_wheel"}, {"packagetype": "sdist"}]})
SDIST_ONLY = json.dumps({"urls": [{"packagetype": "sdist"}]})


@dataclass(frozen=True)
class FakePyPI:
    """A ``curl`` that gives one answer, or fails with the status ``fail``."""

    path: Path

    @classmethod
    def create(cls, path: Path, status: str, body: str) -> FakePyPI:
        path.mkdir()
        pypi = cls(path)
        (path / "answer.json").write_text(body)
        curl = path / "curl"
        curl.write_text(
            "#!/bin/sh\n"
            f'echo "$@" > "{pypi.asked}"\n'
            f'[ "{status}" = fail ] && exit 7\n'
            'while [ "$#" -gt 0 ]; do\n'
            f'  [ "$1" = -o ] && cp "{path / "answer.json"}" "$2"\n'
            "  shift\n"
            "done\n"
            f"printf %s {status}\n"
        )
        curl.chmod(0o755)
        return pypi

    @property
    def asked(self) -> Path:
        return self.path / "asked"

    @property
    def env(self) -> dict[str, str]:
        return {"RUNNER_TEMP": str(self.path), "PATH": f"{self.path}:{os.environ['PATH']}"}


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

    @pytest.mark.parametrize(
        ("created", "tags", "pypi", "expected"),
        [
            ("v12.0.0", [], None, "v12.0.0"),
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
        passed, output = self._run(created, tags, pypi, tmp_path)
        assert passed, output
        assert f"tag={expected}\n" in output
        assert f"version={expected.removeprefix('v')}\n" in output
        asked = tmp_path / "pypi" / "asked"
        if pypi is not None:
            assert asked.read_text().split()[-1] == "https://pypi.org/pypi/loom-kernel/12.0.0/json"
        else:
            assert not asked.exists()

    def test_a_release_tagged_on_an_earlier_commit_is_still_found(self, tmp_path: Path) -> None:
        passed, output = self._run("", ["v12.0.0"], ("404", "{}"), tmp_path, later_commits=1)
        assert passed, output
        assert "tag=v12.0.0\n" in output

    @pytest.mark.parametrize(
        "pypi", [("503", "{}"), ("fail", "")], ids=["pypi-error", "unreachable"]
    )
    def test_an_unreadable_pypi_fails_the_run(self, pypi: tuple[str, str], tmp_path: Path) -> None:
        passed, output = self._run("", ["v12.0.0"], pypi, tmp_path)
        assert not passed, output

    @staticmethod
    def _run(
        created: str,
        tags: list[str],
        pypi: tuple[str, str] | None,
        tmp_path: Path,
        *,
        later_commits: int = 0,
    ) -> tuple[bool, str]:
        repository = GitRepository.create(tmp_path / "repository")
        repository.commit(*tags)
        for _ in range(later_commits):
            repository.commit()
        fake = FakePyPI.create(tmp_path / "pypi", *(pypi or ("unexpected", "")))
        return _run_step(
            "release.yml",
            "release",
            "tag",
            {"CREATED": created, **fake.env},
            tmp_path,
            cwd=repository.path,
        )


class TestLoomDevtoolsFollowsLoomKernel:
    """loom-devtools ships after the loom-kernel it pins, and never holds it back."""

    @pytest.mark.parametrize(
        ("created", "last", "pypi", "expected"),
        [
            ("v12.1.0", "v12.1.0", ("unexpected", ""), "v12.1.0"),
            ("", "v12.1.0", ("404", "{}"), "v12.1.0"),
            ("", "v12.1.0", ("200", SDIST_ONLY), "v12.1.0"),
            ("", "v12.1.0", ("200", WHEEL_AND_SDIST), ""),
            ("", "v12.1.0", ("503", "{}"), ""),
            ("", "v12.1.0", ("fail", ""), ""),
            ("", "v12.0.0", ("404", "{}"), ""),
            ("", "", ("unexpected", ""), ""),
        ],
        ids=[
            "just-created",
            "missing-on-pypi",
            "partial-upload",
            "complete-on-pypi",
            "pypi-error",
            "unreachable",
            "older-than-devtools",
            "no-release",
        ],
    )
    def test_it_publishes_the_last_release_that_holds_it_and_pypi_lacks(
        self, created: str, last: str, pypi: tuple[str, str], expected: str, tmp_path: Path
    ) -> None:
        repository = GitRepository.create(tmp_path / "repository")
        repository.commit("v12.0.0")
        (repository.path / "devtools").mkdir()
        repository.commit("v12.1.0", files={"devtools/pyproject.toml": ""})
        fake = FakePyPI.create(tmp_path / "pypi", *pypi)
        passed, output = _run_step(
            "release.yml",
            "release",
            "devtools",
            {"CREATED": created, "LAST": last, **fake.env},
            tmp_path,
            cwd=repository.path,
        )
        assert passed, output
        assert output.endswith(f"tag={expected}\n")

    @pytest.mark.parametrize(
        ("tag", "built", "passes"),
        [
            ("v12.1.0", "12.1.0", True),
            ("v12.1.0", "12.1.1.dev1", False),
            ("", "12.1.1.dev1", True),
            ("", "12.1.0", False),
        ],
        ids=["release", "release-of-another-version", "dev-build", "dev-build-of-another-version"],
    )
    def test_it_carries_the_version_of_the_tag_or_of_its_loom_kernel(
        self, tag: str, built: str, passes: bool, tmp_path: Path
    ) -> None:
        (tmp_path / "kernel").mkdir()
        (tmp_path / "kernel" / "loom_kernel-12.1.1.dev1-py3-none-any.whl").touch()
        (tmp_path / "dist").mkdir()
        (tmp_path / "dist" / f"loom_devtools-{built}-py3-none-any.whl").touch()
        env = {"TAG": tag, "RUNNER_TEMP": str(tmp_path)}
        passed, output = _run_step(
            "release.yml", "build-devtools", "version", env, tmp_path, cwd=tmp_path
        )
        assert passed is passes, output

    @pytest.mark.parametrize("job", ["build", "released-guard", "publish", "dev-publish"])
    def test_loom_kernel_waits_for_none_of_its_jobs(self, job: str) -> None:
        assert not [need for need in _job("release.yml", job)["needs"] if "devtools" in need]

    @pytest.mark.parametrize(
        ("job", "kernel_job", "environment", "with_"),
        [
            ("publish-devtools", "publish", "pypi", {"skip-existing": True}),
            (
                "dev-publish-devtools",
                "dev-publish",
                "testpypi",
                {"repository-url": "https://test.pypi.org/legacy/", "skip-existing": True},
            ),
        ],
        ids=["pypi", "testpypi"],
    )
    def test_it_uploads_after_loom_kernel_with_the_oidc_identity(
        self, job: str, kernel_job: str, environment: str, with_: dict[str, Any]
    ) -> None:
        upload = _job("release.yml", job)
        assert upload["needs"] == ["release", "build-devtools", kernel_job]
        assert upload["environment"] == environment
        assert upload["permissions"] == {"id-token": "write"}
        assert _step_using("release.yml", job, "pypa/gh-action-pypi-publish")["with"] == with_

    def test_a_release_uploads_only_once_its_loom_kernel_is_on_pypi(self) -> None:
        assert _job("release.yml", "publish-devtools")["if"] == (
            "${{ !cancelled() && needs.release.outputs.devtools_tag != '' "
            "&& needs.build-devtools.result == 'success' "
            "&& (needs.publish.result == 'success' || needs.release.outputs.tag == '') }}"
        )


class TestTheBuildShipsTheTagOrTheCommit:
    def test_a_release_builds_its_tag_and_any_other_push_its_commit(self) -> None:
        checkout = _step_using("release.yml", "build", "actions/checkout")
        assert checkout["with"]["ref"] == "${{ needs.release.outputs.tag || github.sha }}"
        assert "if" not in _job("release.yml", "build")

    def test_a_release_distribution_of_another_version_is_refused(self) -> None:
        commands = " ".join(str(s.get("run", "")) for s in _steps("release.yml", "build"))
        assert "dist/loom_kernel-${VERSION}-py3-none-any.whl" in commands
        assert "twine check --strict" in commands

    def test_only_a_release_meets_the_released_guard(self) -> None:
        guard = _job("release.yml", "released-guard")
        assert guard["if"] == "${{ needs.release.outputs.tag != '' }}"


class TestThePublishStaysHere:
    """PyPI's trusted publisher names this file, so the upload runs here."""

    def test_it_waits_for_the_build_and_the_released_guard(self) -> None:
        assert _job("release.yml", "publish")["needs"] == ["build", "released-guard"]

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

    def test_it_carries_the_oidc_identity_and_no_password(self) -> None:
        job = _job("release.yml", "publish")
        upload = _step_using("release.yml", "publish", "pypa/gh-action-pypi-publish")
        assert job["permissions"] == {"id-token": "write"}
        assert job["environment"] == "pypi"
        assert "password" not in upload.get("with", {})

    def test_a_rerun_finishes_a_partial_upload(self) -> None:
        upload = _step_using("release.yml", "publish", "pypa/gh-action-pypi-publish")
        assert upload["with"]["skip-existing"] is True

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
            ("fix(config,rls): x", ""),
            ("feat(devtools): x", ""),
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
            "fix(invented): x",
            "fix(loom): x",
            "fix(_historify): x",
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
        assert triggers["pull_request"]["branches"] == ["master", "release/**"]

    def test_it_is_the_only_test_workflow(self) -> None:
        assert not (WORKFLOWS / "ci-main.yml").exists()
        assert not (WORKFLOWS / "ty.yml").exists()

    def test_ty_runs_with_no_baseline(self) -> None:
        step = _step("ci-pr.yml", "ty", "ty-check")
        assert "baseline" not in _pyproject()["tool"].get("ty", {})
        assert not (ROOT / "ty-baseline.json").exists()
        assert step["run"] == "uv run --frozen --group mcp-tests --with ty==1.0.0 ty check src"
        assert "continue-on-error" not in step
        assert "if" not in step
        assert "continue-on-error" not in _job("ci-pr.yml", "ty")

    def test_the_gate_needs_every_job_but_the_drift_canary(self) -> None:
        jobs = set(_workflow("ci-pr.yml")["jobs"]) - {"gate", "pydantic-ai-canary"}
        assert set(_job("ci-pr.yml", "gate")["needs"]) == jobs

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

    def test_a_release_version_never_ships_as_a_dev_build(self, tmp_path: Path) -> None:
        (tmp_path / "dist").mkdir()
        (tmp_path / "dist" / "loom_kernel-12.0.0-py3-none-any.whl").touch()
        passed, output = _run_step("release.yml", "dev-publish", "dev", {}, tmp_path, cwd=tmp_path)
        assert passed, output
        assert "ship=false\n" in output
        for step in _steps("release.yml", "dev-publish")[2:]:
            assert step["if"] == "${{ steps.dev.outputs.ship == 'true' }}", step["name"]

    def test_it_uploads_to_testpypi_with_the_oidc_identity(self) -> None:
        upload = _step_using("release.yml", "dev-publish", "pypa/gh-action-pypi-publish")
        assert upload["with"]["repository-url"] == "https://test.pypi.org/legacy/"
        assert upload["with"]["skip-existing"] is True
        assert _job("release.yml", "dev-publish")["permissions"] == {"id-token": "write"}

    def test_the_summary_links_the_version_on_testpypi(self, tmp_path: Path) -> None:
        (tmp_path / "dist").mkdir()
        (tmp_path / "dist" / "loom_kernel-12.0.1.dev3-py3-none-any.whl").touch()
        passed, output = _run_step("release.yml", "dev-publish", "dev", {}, tmp_path, cwd=tmp_path)
        assert passed, output
        assert "version=12.0.1.dev3\n" in output
        summary = tmp_path / "summary.md"
        step = _steps("release.yml", "dev-publish")[-1]
        subprocess.run(
            ["bash", "-e", "-c", step["run"]],
            env={**os.environ, "VERSION": "12.0.1.dev3", "GITHUB_STEP_SUMMARY": str(summary)},
            cwd=tmp_path,
            check=True,
        )
        url = "https://test.pypi.org/project/loom-kernel/12.0.1.dev3/"
        assert summary.read_text(encoding="utf-8") == (
            f"## Dev build [loom-kernel 12.0.1.dev3]({url}) on TestPyPI\n"
        )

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
