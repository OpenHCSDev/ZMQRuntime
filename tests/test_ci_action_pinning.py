from __future__ import annotations

import re
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_ROOT = REPOSITORY_ROOT / ".github" / "workflows"
DEPENDABOT_PATH = REPOSITORY_ROOT / ".github" / "dependabot.yml"
USES_LINE = re.compile(r"^\s*(?:-\s*)?uses:\s*(?P<target>[^#\s]+)")
IMMUTABLE_ACTION = re.compile(r"[^@\s]+@[0-9a-f]{40}")
IMMUTABLE_CONTAINER = re.compile(r"docker://[^@\s]+@sha256:[0-9a-f]{64}")
FIRST_PARTY_MAIN = re.compile(r"OpenHCSDev/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_./-]+)?@main")


def test_external_workflow_dependencies_are_immutable() -> None:
    mutable_dependencies: list[str] = []
    for workflow_path in sorted(WORKFLOW_ROOT.glob("*.y*ml")):
        for line_number, line in enumerate(
            workflow_path.read_text(encoding="utf-8").splitlines(),
            start=1,
        ):
            match = USES_LINE.match(line)
            if match is None:
                continue
            target = match.group("target")
            if target.startswith("./"):
                continue
            if IMMUTABLE_ACTION.fullmatch(target) is not None:
                continue
            if IMMUTABLE_CONTAINER.fullmatch(target) is not None:
                continue
            if FIRST_PARTY_MAIN.fullmatch(target) is not None:
                continue
            relative_path = workflow_path.relative_to(REPOSITORY_ROOT)
            mutable_dependencies.append(f"{relative_path}:{line_number}: {target}")

    assert mutable_dependencies == []


def test_dependabot_owns_github_action_pin_updates() -> None:
    assert DEPENDABOT_PATH.read_text(encoding="utf-8") == (
        "version: 2\n\n"
        "updates:\n"
        "  - package-ecosystem: github-actions\n"
        "    directory: /\n"
        "    schedule:\n"
        "      interval: weekly\n"
        "    groups:\n"
        "      github-actions:\n"
        "        patterns:\n"
        '          - "*"\n'
    )


def test_release_verification_precedes_trusted_pypi_publication() -> None:
    publish_workflow = (WORKFLOW_ROOT / "publish.yml").read_text(encoding="utf-8")

    assert publish_workflow.index(
        "OpenHCSDev/release-ops/actions/verify-release-commit@"
    ) < publish_workflow.index(
        "OpenHCSDev/release-ops/actions/publish-pure-pypi@"
    )
