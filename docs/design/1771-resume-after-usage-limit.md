# Automatically resume agents after a provider usage limit lifts (#1771)

Closes #1771

## What this does

When a provider stops an agent at its usage limit, the agent currently stays stopped until someone notices and messages it again. With this change, Switch tracks when the limit lifts and asks the agent to carry on:

1. The room is told that the agent stopped at its usage limit and when Switch will ask it to carry on. It is also told that anyone can message the agent before then to take over.
2. Once the limit lifts (plus a 60 s grace period), Switch posts a message in the original thread, addressed to the agent on its owner's behalf. The message asks the agent to carry on from where it stopped. It is a new message in the same conversation, not a replay of the original request, so the agent continues its work instead of starting over.
3. If a person messages the agent while it waits, they take over and the wait is cancelled.
4. Switch gives up and tells the room, so a person can decide, in two cases:
   - The agent stops at the limit again after 3 resume requests in a row.
   - The limit lifts more than 7 days after the turn stopped.

## How it works

### Part 1: the host reports when the limit lifts (`console/packages/agent-providers`)

- `session-host.ts` / `shared-host.ts`: keep the provider's usage-limit reset time and attach it to the turn's end. The reset time survives a host restart.
- `activity-reporter.ts`: sends it to Core as `usage_limit_resets_at` with the rate-limited turn's end.
- Core: `activity_routes.py` accepts the new field, and `AgentSessionActivityService.report_item` takes it.

### Part 2: Core waits, then resumes (`core/switch_core`)

**New table: `agent_resume_waits`** (migration `ba933579f875`, revises `a9c4e2f7b1d3`, expand-only)

- One row per agent session. The row records the turn, room, thread, `resume_at`, `state` (`waiting` / `resumed` / `gave_up`), `attempts` and `announced`.
- Rows are deleted along with their agent or room.
- The table has the same RLS `tenant_isolation` policy as other tenant tables, written out in the migration from frozen DDL.
- A new SECURITY DEFINER lookup, `tenants_with_resume_waits_due(p_now)` (the 25th), lets the loop bind only the tenants that have something to do.

**Recording the wait.** `session_activity/service.py`, in the same transaction as the turn's end:

| Event | What happens to the wait |
|---|---|
| A turn ends `rate_limited` with a room and a reset time | The wait is recorded. Attempts count up if the previous wait was already `resumed`. |
| A new turn starts (a person took over) | A `waiting` wait for that session, or for that agent in the same room, is cancelled. |
| A turn ends any other way | The wait is closed. The next stop at the limit starts counting from 1 again. |

**The loop.** `agent_resume.py`, `AgentResumer`:

- It runs as owned work (`own_agent_resume`, kind `agent_resume`), so only one process runs it at a time. It runs every 10 s and uses the database's clock.
- Each announcement and each resume is claimed with a conditional `UPDATE` that is committed before anything is posted. If two processes overlap, only one of them posts.
- It skips archived workspaces and frozen or archived rooms.
- If the agent has left the room or has no owner, the room is told that Switch could not ask the agent to carry on.
- Waits are stored in the database, so they survive a restart.

**Registries:**
- `workspace_deletion.py` deletes the new table.
- `organization_export.py` excludes it as queue state.
- The tenant-exemption allowlist now includes `switch_core.agent_resume`.

## Tests

- `core/tests/switch_core/session_activity/test_agent_resume.py`: 13 new tests covering:
  - recording, ignoring other errors, a turn with no room, and a limit too far ahead
  - announce-then-resume timing
  - a top-level vs. a threaded resume
  - two processes resuming at once (the agent is asked once)
  - surviving a restart
  - no admin actor for the tenant
  - the agent having left the room
  - a person cancelling the wait
  - a resumed turn closing the wait
  - giving up after `MAX_RESUME_ATTEMPTS`
- `test_routes.py`: the route accepts `usage_limit_resets_at`.
- `test_tenant_lookup.py`: tests the new lookup and maps it to `ba933579f875`.
- `activity-reporter.test.ts` and `session-host.test.ts`: the reset time is reported, and it survives a host restart.

Run locally:
- Core tests:
  - Affected suites: 148 passed.
  - Wider session-activity / db / accounts suites: 1859 passed, with 1 failure that predates this change (see below).
  - Guard suites: 118 passed, with 1 failure that happens only on Windows (see below).
- mypy and ruff: clean.
- Console:
  - tsgo and oxfmt: clean.
  - vitest: 189 passed.

Known local failures, unrelated to this change:
- `test_the_archive_is_readable_by_its_owner_alone` fails on Windows only, because Windows has no `0o600` file mode. It should pass in CI.
- `test_history_reads_between_the_first_and_last_moments_of_the_calendar` also fails on `main` without this branch.

## Out of scope

- Handing a stopped task to a different agent.
- Claude Code's case where a turn succeeds but carries an error flag.
- A live test against a real provider's limit.

## Notes for review

- The resume message is posted on behalf of the agent's owner, so the agent's normal addressing policy decides whether it answers. No new bypass is added.
- A claim is committed before the post. A process that crashes in between leaves that one request unsent, rather than risking sending it twice.

ðŸ¤– Generated with [Claude Code](https://claude.com/claude-code)
