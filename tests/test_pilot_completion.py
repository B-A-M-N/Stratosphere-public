import json
from pathlib import Path
import subprocess

import pytest

from pilot.completion import run_to_completion
from pilot.coordinator import AgentRoster, FixtureTransportBackend, PilotCoordinator
from pilot.queue import PilotQueue
from pilot.run_pilot import FIXTURE_VALID_DIFF, create_disposable_fixture_repo


@pytest.fixture
def run(tmp_path):
    repo = tmp_path / "repo"
    base = create_disposable_fixture_repo(repo)
    queue = PilotQueue(tmp_path / "queue.db")
    queue.enqueue_task("task", "Fix add()", "Make add() pass", ["calculator.py"])
    try:
        yield tmp_path, repo, base, queue
    finally:
        queue.close()


def build(run, proposer, reviewer):
    p, repo, base, queue = run
    roster = AgentRoster("coordinator", "muse", "reviewer")
    backend = FixtureTransportBackend({
        "muse": proposer, "reviewer": reviewer, "coordinator": lambda *_: "not expected",
    })
    c = PilotCoordinator(repo_dir=repo, queue=queue, backend=backend, roster=roster,
                         require_reviewer_echo=True)
    return c, backend


def review(message, state):
    context = json.loads(message)
    return f"VERDICT: {state} {context['run_id']} {context['patch_sha256']}\nBrief findings."


def test_tests_fail_then_reviewer_requests_changes_then_approves(run):
    p, repo, base, queue = run
    requests = []
    reviews = []
    def proposer(message, corr):
        context = json.loads(message)
        requests.append(context)
        if len(requests) == 1:
            return FIXTURE_VALID_DIFF.replace("return a + b", "return a * b")
        if len(requests) == 2:
            assert "FAILED" in context["prior_attempt_data"]["test_output_tail"]
        else:
            assert "Brief findings." in context["prior_attempt_data"]["review_findings"]
            return FIXTURE_VALID_DIFF.replace("return a + b", "return b + a")
        return FIXTURE_VALID_DIFF

    def reviewer(message, corr):
        reviews.append(corr)
        return review(message, "REQUEST_CHANGES" if len(reviews) == 1 else "APPROVE")

    c, backend = build(run, proposer, reviewer)
    result = run_to_completion(c, "task", attempts_dir=p / "attempts")
    assert result["status"] == "awaiting_owner_merge_approval"
    assert result["reviewed_commit"] == result["scratch_commit"]
    assert not result["owner_approved_merge"]
    assert len(requests) == 3 and len(reviews) == 2
    assert len({x["base_commit"] for x in requests}) == 1
    assert queue.get_task("task-try-1")["status"] == "failed"
    assert queue.get_task("task-try-2")["status"] == "changes_requested"
    assert subprocess.check_output(["git", "-C", str(repo), "rev-parse", "main"], text=True).strip() == base
    assert run_to_completion(c, "task", attempts_dir=p / "attempts")["status"] == result["status"]
    assert len(backend.calls) == 5


def test_budget_exhaustion_stays_unmerged(run):
    p, _, _, queue = run
    c, backend = build(run, lambda *_: FIXTURE_VALID_DIFF,
                       lambda msg, _: review(msg, "REQUEST_CHANGES"))
    result = run_to_completion(c, "task", attempts_dir=p / "attempts", max_attempts=2)
    assert result["status"] == "repair_budget_exhausted"
    assert result["merged_commit"] is None
    assert queue.get_task("task-try-3") is None
    assert queue.get_task("task-try-2")["error_message"] == "unchanged_candidate"
    assert len(backend.calls) == 3


def test_ambiguous_transport_blocks_without_retry(run):
    p, _, _, _ = run
    c, _ = build(run, lambda *_: FIXTURE_VALID_DIFF, lambda *_: "not expected")
    class Uncertain:
        calls = 0
        def send_and_wait(self, *args, **kwargs):
            self.calls += 1
            return {"status": "indeterminate_delivery", "local_request_id": "pending"}
    backend = Uncertain()
    c.backend = backend
    result = run_to_completion(c, "task", attempts_dir=p / "attempts")
    assert result["status"] == "blocked"
    assert "indeterminate_delivery" in result["error_message"]
    assert backend.calls == 1


def test_unsettled_claim_does_not_replay(run):
    p, _, base, queue = run
    c, backend = build(run, lambda *_: FIXTURE_VALID_DIFF, lambda *_: "not expected")
    assert queue.claim_queued_task("task", base)
    assert not queue.claim_queued_task("task", base)
    result = run_to_completion(c, "task", attempts_dir=p / "attempts")
    assert result["status"] == "implementation_running"
    assert not backend.calls


def test_project_runner_sandbox_preserves_test_result(run, monkeypatch):
    from pilot.project_once import SandboxProjectCoordinator, loopback_origin, trusted_path
    _, repo, base, queue = run
    monkeypatch.setenv("STRATOSPHERE_SANDBOX_TEST_SENTINEL", "not visible")
    test = repo / "test_isolation.py"
    test.write_text(
        "import os, socket\n"
        "def test_isolation():\n"
        "    assert 'STRATOSPHERE_SANDBOX_TEST_SENTINEL' not in os.environ\n"
        "    assert not os.path.exists('/home/operator')\n"
        "    assert not os.path.exists('/project/.git')\n"
        "    assert [name for _, name in socket.if_nameindex()] == ['lo']\n"
    )
    subprocess.run(["git", "-C", str(repo), "add", "--", test.name], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "isolation check"], check=True, capture_output=True)
    head = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    if not Path("/usr/bin/bwrap").is_file():
        pytest.skip("bubblewrap is not installed")
    c = SandboxProjectCoordinator(repo_dir=repo, queue=queue, backend=None, tests=(test.name,),
                                  roster=AgentRoster("a", "b", "c"))
    assert c._run_acceptance_checks(head)["exit_code"] == 0
    c.tests = ("test_calculator.py",)
    assert c._run_acceptance_checks(base)["exit_code"] == 1
    assert trusted_path(repo, "calculator.py") == "calculator.py"
    with pytest.raises(ValueError):
        trusted_path(repo, "../calculator.py")
    with pytest.raises(ValueError):
        loopback_origin("https://example.org:443")


def test_verdict_line_cannot_include_inline_notes():
    from pilot.coordinator import UntrustedReplyEnvelope, parse_review_verdict
    digest = "a" * 64
    env = UntrustedReplyEnvelope("task", "reviewer", "dot-2", "op", f"VERDICT: APPROVE task {digest} note")
    assert parse_review_verdict(env, expected_task_id="task", expected_patch_sha256=digest,
                                require_echo=True)[0] == "INVALID_VERDICT"
