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
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

ROOT = Path(__file__).parents[3]
WORKFLOWS = ROOT / ".github" / "workflows"
RELEASE_PLEASE = "googleapis/release-please-action"
APP_TOKEN = "actions/create-github-app-token"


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
        config = json.loads((ROOT / "release-please-config.json").read_text(encoding="utf-8"))
        assert config["include-component-in-tag"] is False
        assert config["packages"]["."]["release-type"] == "simple"


class TestOnlyMasterMakesTheLatestRelease:
    def test_master_leaves_the_latest_release_to_github(self) -> None:
        config = json.loads((ROOT / "release-please-config.json").read_text(encoding="utf-8"))
        assert "make-latest" not in config

    def test_a_release_branch_that_would_make_the_latest_is_refused(self, tmp_path: Path) -> None:
        passed, output = _run_step("release.yml", "release-please", "latest", {}, tmp_path)
        assert not passed, output
        assert _step("release.yml", "release-please", "latest")["if"] == (
            "${{ github.ref_name != 'master' }}"
        )

    def test_a_release_branch_that_is_not_the_latest_releases(self, tmp_path: Path) -> None:
        (tmp_path / "release-please-config.json").write_text('{"make-latest": false}')
        passed, output = _run_step(
            "release.yml", "release-please", "latest", {}, tmp_path, cwd=tmp_path
        )
        assert passed, output


class TestTheBuildShipsTheTagOrTheCommit:
    def test_a_release_builds_its_tag_and_any_other_push_its_commit(self) -> None:
        checkout = _step_using("release.yml", "build", "actions/checkout")
        assert checkout["with"]["ref"] == "${{ needs.release-please.outputs.tag || github.sha }}"
        assert "if" not in _job("release.yml", "build")

    def test_a_release_distribution_of_another_version_is_refused(self) -> None:
        commands = " ".join(str(s.get("run", "")) for s in _steps("release.yml", "build"))
        assert "dist/loom_kernel-${VERSION}-py3-none-any.whl" in commands
        assert "twine check --strict" in commands

    def test_only_a_release_meets_the_released_guard(self) -> None:
        guard = _job("release.yml", "released-guard")
        assert guard["if"] == "${{ needs.release-please.outputs.created == 'true' }}"


class TestThePublishStaysHere:
    """PyPI's trusted publisher names this file, so the upload runs here."""

    def test_it_waits_for_the_build_and_the_released_guard(self) -> None:
        assert _job("release.yml", "publish")["needs"] == ["build", "released-guard"]

    def test_the_released_guard_compares_against_the_last_published_wheel(self) -> None:
        commands = " ".join(str(s.get("run", "")) for s in _steps("release.yml", "released-guard"))
        assert "pip download --no-deps --only-binary=:all:" in commands
        assert "check_released_guard.sh wheel" in commands

    def test_it_carries_the_oidc_identity_and_no_password(self) -> None:
        job = _job("release.yml", "publish")
        upload = _step_using("release.yml", "publish", "pypa/gh-action-pypi-publish")
        assert job["permissions"] == {"id-token": "write"}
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
            ("chore(master): release 12.0.0", ""),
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
        ],
    )
    def test_any_other_title_or_scope_is_refused(self, title: str, tmp_path: Path) -> None:
        passed, output = _title_check(title, tmp_path)
        assert not passed, output

    @pytest.mark.parametrize(("labels", "passes"), [("major docs", True), ("docs", False)])
    def test_a_breaking_change_needs_the_major_label(
        self, labels: str, passes: bool, tmp_path: Path
    ) -> None:
        passed, output = _run_step(
            "pr-title.yml", "pr-title", "major", {"LABELS": labels}, tmp_path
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

    def test_ty_blocks_a_new_diagnostic_against_its_baseline(self) -> None:
        baseline = _pyproject()["tool"]["ty"]["baseline"]
        assert json.loads((ROOT / baseline).read_text(encoding="utf-8"))["files"]
        assert "ty" in _job("ci-pr.yml", "gate")["needs"]
        assert "continue-on-error" not in _job("ci-pr.yml", "ty")

    def test_the_title_check_skips_the_merge_queue_and_release_please(self) -> None:
        assert "merge_group" in _triggers("pr-title.yml")
        assert _job("pr-title.yml", "pr-title")["if"] == (
            "${{ github.event_name == 'pull_request'"
            " && !startsWith(github.head_ref, 'release-please--') }}"
        )


class TestEveryOtherPushShipsADevBuild:
    """TestPyPI's trusted publisher names release.yml, so the dev build uploads there."""

    def test_it_ships_only_when_no_release_was_created(self) -> None:
        job = _job("release.yml", "dev-publish")
        assert job["needs"] == ["release-please", "build"]
        assert job["if"] == (
            "${{ needs.release-please.outputs.created != 'true' && github.ref_name == 'master' }}"
        )

    def test_it_uploads_to_testpypi_with_the_oidc_identity(self) -> None:
        upload = _step_using("release.yml", "dev-publish", "pypa/gh-action-pypi-publish")
        assert upload["with"]["repository-url"] == "https://test.pypi.org/legacy/"
        assert upload["with"]["skip-existing"] is True
        assert _job("release.yml", "dev-publish")["permissions"] == {"id-token": "write"}

    def test_the_summary_links_the_version_on_testpypi(self, tmp_path: Path) -> None:
        (tmp_path / "dist").mkdir()
        (tmp_path / "dist" / "loom_kernel-12.0.1.dev3-py3-none-any.whl").touch()
        summary = tmp_path / "summary.md"
        step = next(s for s in _steps("release.yml", "dev-publish") if "run" in s)
        subprocess.run(
            ["bash", "-e", "-c", step["run"]],
            env={**os.environ, "GITHUB_STEP_SUMMARY": str(summary)},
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
