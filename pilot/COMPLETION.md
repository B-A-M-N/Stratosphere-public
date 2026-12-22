# One-goal Stratosphere completion runner

One owner-enrolled Python goal per invocation. Uses the existing Stratosphere
loopback API and the previously qualified OverlordGPT / Muse / reviewer route.
No Work, Codex, network ingress changes, pushes, merges, deployments, or agent
access to a shell. Muse proposes patches; the runner applies and tests them;
the second Dot reviews the exact hash; OverlordGPT acknowledges the final receipt.

## Run

Use an existing narrowly scoped token delivered through a protected FD or
mode-0600 file; never use an operator token or share tokens in chat. The owner
selects the commit, goal, source files allowed to go to both agents, and tests.
Use a disposable or explicitly approved Muse thread and a new private run dir.
The acceptance runtime is host /usr/bin/python3 plus its installed pytest
and packages, inside bubblewrap. Missing dependencies stop the run; it never
installs packages or enables networking.

```sh
.venv-dots-bridge/bin/python -m pilot.project_once \
  --repo /path/to/repo --base FULL_COMMIT_SHA \
  --workdir /private/path/to/new-run --run-id PROJECT_FIX_01 \
  --goal 'One concrete fix and its acceptance criterion' \
  --allow-file src/module.py --test tests/test_module.py \
  --coordinator-agent OVERLORD_AGENT --proposer-agent MUSE_AGENT \
  --reviewer-agent REVIEWER_DOT_AGENT --muse-thread-id APPROVED_THREAD \
  --token-file /private/path/to/scoped-token --max-attempts 3
```

A new local Git repository is made from the pinned source snapshot. Each
candidate gets a separate scratch branch/worktree against that original tree.
A test failure or a hash-bound REQUEST_CHANGES automatically returns bounded
evidence to Muse and tries a replacement; an unchanged candidate cannot receive
a new review. Only the exact passing and approved candidate can produce the
final handoff. The result remains unmerged. Inspect SQLite parent and child
records and the retained Git branches using the private run directory.

A timeout, authorization error, malformed verdict, or process interruption
doesn't trigger a blind resend. Inspect the child operation IDs and reconcile
existing Stratosphere results. The current runner intentionally does not
automatically recover an interrupted process or provide a background service.
