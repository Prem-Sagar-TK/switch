"""Agents stopped at their provider's usage limit are asked to carry on once it lifts (#1771)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from switch_core.agent_resume import (
    RESUME_TEXT,
    AgentResumer,
    gave_up_text,
    waiting_text,
)
from switch_core.clients.actor import SystemActor
from switch_core.clients.admin_messages import OnBehalfOf
from switch_core.db.models import Agent, AgentResumeWait, Room
from switch_core.db.stores.agent_resume_wait_store import (
    MAX_RESUME_ATTEMPTS,
    RESUME_GRACE,
    AgentResumeWaitStore,
)
from switch_core.db.stores.room_store import RoomStore
from switch_core.tenant_context import current_tenant_id

from .conftest import AGENT, make_room

SESSION = "session-demo"
STOPPED = datetime(2026, 11, 11, 3, 40, tzinfo=UTC)
LIFTS = datetime(2026, 11, 11, 8, 40, tzinfo=UTC)


class _Admin(SystemActor):
    """The platform's poster, recording what it was asked to send."""

    def __init__(self) -> None:
        self.posts: list[tuple[str, str, str | None, OnBehalfOf | None]] = []
        self.notices: list[tuple[str, str]] = []

    async def send_platform_message(  # type: ignore[override]
        self,
        room_id: str,
        body: str,
        *,
        thread_root_id: str | None = None,
        on_behalf_of: OnBehalfOf | None = None,
        **_: Any,
    ) -> str:
        self.posts.append((room_id, body, thread_root_id, on_behalf_of))
        return f"$posted-{len(self.posts)}"

    async def send_notice(self, room_id: str, body: str) -> None:
        self.notices.append((room_id, body))


class _Lifecycle:
    def __init__(self, tenant_id: str, admin: _Admin | None) -> None:
        self._tenant_id = tenant_id
        self._admin = admin

    def get_by_type(self, client_type: str, tenant_id: str) -> list[Any]:
        if client_type == "admin" and tenant_id == self._tenant_id and self._admin:
            return [self._admin]
        return []


def _resumer(session_factory, admin: _Admin | None) -> AgentResumer:
    tenant = current_tenant_id()
    assert tenant is not None
    return AgentResumer(session_factory, _Lifecycle(tenant, admin))  # type: ignore[arg-type]


def _turn(
    turn_id: str,
    revision: int,
    status: str,
    *,
    room_id: str | None,
    error_kind: str | None = None,
    resets_at: datetime | None = None,
    occurred_at: datetime = STOPPED,
    thread_id: str | None = "$thread-root",
    message_id: str | None = "$asked",
) -> dict[str, Any]:
    return dict(
        turn_id=turn_id,
        item_id="turn",
        kind="turn",
        revision=revision,
        status=status,
        title="",
        text="",
        command_id=None,
        room_id=room_id,
        thread_id=thread_id,
        message_id=message_id,
        occurred_at=occurred_at,
        usage=[],
        error_kind=error_kind,
        usage_limit_resets_at=resets_at,
    )


async def _stop_at_limit(
    service, room_id: str | None, turn_id: str = "turn-1", **overrides: Any
) -> None:
    await service.report_item(
        AGENT, SESSION, **_turn(turn_id, 1, "running", room_id=room_id)
    )
    await service.report_item(
        AGENT,
        SESSION,
        **_turn(
            turn_id,
            2,
            "error",
            room_id=room_id,
            error_kind="rate_limited",
            resets_at=overrides.pop("resets_at", LIFTS),
            **overrides,
        ),
    )


async def _room(session_factory) -> tuple[str, str]:
    """A room the agent is in: its id and its transport id."""
    async with session_factory() as db, db.begin():
        room_id = await make_room(db, member=AGENT)
        room = await db.get(Room, room_id)
        assert room is not None
        return room_id, room.transport_room_id


async def _wait(
    session_factory: async_sessionmaker[AsyncSession],
) -> AgentResumeWait | None:
    async with session_factory() as db:
        return await AgentResumeWaitStore().get(db, AGENT, SESSION)


async def _owner(session_factory) -> OnBehalfOf:
    async with session_factory() as db:
        agent = await db.get(Agent, AGENT)
        assert agent is not None and agent.owner_id is not None
        return OnBehalfOf(agent.owner_id, "Owner")


# ── Recording the wait ───────────────────────────────────────────────────────


async def test_a_turn_stopped_at_the_limit_in_a_room_waits_until_it_lifts(
    service, session_factory
):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id)

    wait = await _wait(session_factory)
    assert wait is not None
    assert (wait.state, wait.attempts, wait.announced) == ("waiting", 1, False)
    assert wait.resume_at == LIFTS + RESUME_GRACE
    assert (wait.room_id, wait.thread_id, wait.turn_id) == (
        room_id,
        "$thread-root",
        "turn-1",
    )


async def test_a_turn_that_fails_any_other_way_is_not_waited_on(
    service, session_factory
):
    room_id, _ = await _room(session_factory)
    await service.report_item(
        AGENT, SESSION, **_turn("turn-1", 1, "running", room_id=room_id)
    )
    await service.report_item(
        AGENT,
        SESSION,
        **_turn("turn-1", 2, "error", room_id=room_id, error_kind="auth"),
    )
    assert await _wait(session_factory) is None


async def test_a_turn_with_no_room_has_nowhere_to_be_resumed(service, session_factory):
    await _stop_at_limit(service, None)
    assert await _wait(session_factory) is None


async def test_a_limit_that_lifts_too_far_ahead_gives_up(service, session_factory):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id, resets_at=STOPPED + timedelta(days=8))

    wait = await _wait(session_factory)
    assert wait is not None and wait.state == "gave_up"


# ── Telling the room, and asking the agent to carry on ───────────────────────


async def test_the_room_is_told_then_the_agent_is_asked_once_the_limit_lifts(
    service, session_factory
):
    room_id, transport = await _room(session_factory)
    await _stop_at_limit(service, room_id)
    admin = _Admin()
    resumer = _resumer(session_factory, admin)

    await resumer.pass_once(STOPPED + timedelta(seconds=10))
    wait = await _wait(session_factory)
    assert wait is not None
    assert admin.notices == [(transport, waiting_text(AGENT, wait))]
    assert "2026-11-11 08:41 UTC" in admin.notices[0][1]
    assert admin.posts == []

    # Told once, and nothing is asked before the limit lifts.
    await resumer.pass_once(LIFTS)
    assert len(admin.notices) == 1
    assert admin.posts == []

    await resumer.pass_once(LIFTS + RESUME_GRACE)
    assert admin.posts == [
        (
            transport,
            f"@{AGENT} {RESUME_TEXT}",
            "$thread-root",
            await _owner(session_factory),
        )
    ]
    wait = await _wait(session_factory)
    assert wait is not None and wait.state == "resumed"

    await resumer.pass_once(LIFTS + timedelta(hours=1))
    assert len(admin.posts) == 1


async def test_a_turn_asked_at_the_top_level_is_resumed_there(service, session_factory):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id, thread_id="$asked", message_id="$asked")
    admin = _Admin()

    await _resumer(session_factory, admin).pass_once(LIFTS + RESUME_GRACE)

    [(_, _, thread_root, _)] = admin.posts
    assert thread_root is None


async def test_two_processes_resuming_at_once_ask_the_agent_once(
    service, session_factory
):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id)
    first, second = _Admin(), _Admin()

    await asyncio.gather(
        _resumer(session_factory, first).pass_once(LIFTS + RESUME_GRACE),
        _resumer(session_factory, second).pass_once(LIFTS + RESUME_GRACE),
    )

    assert len(first.posts) + len(second.posts) == 1


async def test_a_wait_survives_a_restart(service, session_factory):
    """The wait is in the database: a process that starts after the turn
    stopped, with nothing in memory, still asks the agent to carry on."""
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id)
    before_restart = _Admin()
    await _resumer(session_factory, before_restart).pass_once(STOPPED)

    after_restart = _Admin()
    await _resumer(session_factory, after_restart).pass_once(LIFTS + RESUME_GRACE)

    assert len(before_restart.notices) == 1
    assert len(after_restart.posts) == 1
    assert after_restart.notices == []


async def test_a_process_that_cannot_post_for_the_tenant_leaves_the_wait(
    service, session_factory
):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id)

    await _resumer(session_factory, None).pass_once(LIFTS + RESUME_GRACE)

    wait = await _wait(session_factory)
    assert wait is not None and wait.state == "waiting"


async def test_an_agent_that_left_the_room_is_not_asked_and_the_room_is_told(
    service, session_factory
):
    room_id, transport = await _room(session_factory)
    await _stop_at_limit(service, room_id)
    async with session_factory() as db, db.begin():
        await RoomStore().remove_agents(db, room_id, [AGENT])
    admin = _Admin()

    await _resumer(session_factory, admin).pass_once(LIFTS + RESUME_GRACE)

    assert admin.posts == []
    assert len(admin.notices) == 1
    assert "could not ask it to carry on" in admin.notices[0][1]


# ── Cancelling, closing and giving up ────────────────────────────────────────


async def test_a_person_messaging_the_agent_while_it_waits_cancels_the_wait(
    service, session_factory
):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id)

    await service.report_item(
        AGENT, SESSION, **_turn("turn-2", 3, "queued", room_id=room_id)
    )

    assert await _wait(session_factory) is None
    admin = _Admin()
    await _resumer(session_factory, admin).pass_once(LIFTS + RESUME_GRACE)
    assert admin.posts == []


async def test_a_resumed_turn_that_finishes_closes_the_wait(service, session_factory):
    room_id, _ = await _room(session_factory)
    await _stop_at_limit(service, room_id)
    await _resumer(session_factory, _Admin()).pass_once(LIFTS + RESUME_GRACE)

    # The request to carry on starts the next turn, which does not cancel it.
    await service.report_item(
        AGENT, SESSION, **_turn("turn-2", 3, "running", room_id=room_id)
    )
    wait = await _wait(session_factory)
    assert wait is not None and wait.state == "resumed"

    await service.report_item(
        AGENT, SESSION, **_turn("turn-2", 4, "completed", room_id=room_id)
    )
    assert await _wait(session_factory) is None


async def test_stopping_at_the_limit_again_and_again_gives_up(service, session_factory):
    room_id, transport = await _room(session_factory)
    admin = _Admin()
    resumer = _resumer(session_factory, admin)
    resets = LIFTS
    for attempt in range(1, MAX_RESUME_ATTEMPTS + 2):
        await _stop_at_limit(
            service,
            room_id,
            turn_id=f"turn-{attempt}",
            resets_at=resets,
            occurred_at=resets - timedelta(hours=1),
        )
        wait = await _wait(session_factory)
        assert wait is not None and wait.attempts == attempt
        await resumer.pass_once(resets + RESUME_GRACE)
        resets += timedelta(hours=5)

    wait = await _wait(session_factory)
    assert wait is not None and wait.state == "gave_up"
    assert len(admin.posts) == MAX_RESUME_ATTEMPTS
    assert admin.notices[-1] == (transport, gave_up_text(AGENT, wait))
    assert f"{MAX_RESUME_ATTEMPTS + 1} times in a row" in admin.notices[-1][1]

    # Given up stays given up: no further request, and no repeated notice.
    await resumer.pass_once(resets + timedelta(days=1))
    assert len(admin.posts) == MAX_RESUME_ATTEMPTS
    assert admin.notices[-1] == (transport, gave_up_text(AGENT, wait))
