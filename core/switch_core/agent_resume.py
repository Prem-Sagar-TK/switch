"""Asking an agent to carry on once its provider's usage limit lifts (#1771).

When a session's turn ends at its provider's usage limit and the host said
when that limit lifts, the turn's end records a wait (`AgentResumeWait`,
written in `AgentSessionActivityService.report_item`). This loop then:

- tells the turn's room that the agent stopped and when Switch will ask it to
  carry on, or, when it will not (it stopped at the limit again after
  `MAX_RESUME_ATTEMPTS` requests in a row, or the limit lifts too far
  ahead), that a person has to;
- once the limit has lifted, posts a message in the turn's thread addressed
  to the agent, on behalf of its owner, asking it to carry on from where it
  stopped. It is a new message in the same conversation, not the original
  request replayed, so the agent picks up what it already did rather than
  starting over.

A person who messages the agent while it waits takes over: the new turn
cancels the wait. Waits live in the database, so they survive a restart, and
the loop is owned work (`own_agent_resume`): one process runs it at a time,
and each wait is still claimed by a conditional update before anything is
posted, so a process taking over while the last one is stopping cannot post
twice. The claim is committed before the post, so a process that stops
between the two leaves that request unsent rather than risk sending it twice.

The agent's own addressing policy decides whether it answers, as for any
message on its owner's behalf, and a frozen or archived room, or an archived
workspace, is not posted in.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from switch_core.archived_workspace import is_archived
from switch_core.clients.actor import SystemActor
from switch_core.clients.admin_messages import OnBehalfOf
from switch_core.clients.client_lifecycle_service import ClientLifecycleService
from switch_core.db.models import AgentResumeWait
from switch_core.db.session_scope import tenant_session
from switch_core.db.stores.agent_resume_wait_store import (
    MAX_RESUME_ATTEMPTS,
    AgentResumeWaitStore,
)
from switch_core.db.stores.agent_store import AgentStore
from switch_core.db.stores.room_store import RoomStore
from switch_core.db.stores.user_store import UserStore
from switch_core.db.tenant_lookup import tenants_with_resume_waits_due
from switch_core.ownership import Fence, OwnedKind, Ownership
from switch_core.room_read_only import read_only_state
from switch_core.tenant_context import no_tenant

logger = logging.getLogger(__name__)

RESUME_INTERVAL_SECONDS = 10.0
RESUMER_KIND = "agent_resume"
RESUMER_KEY = "all"

RESUME_TEXT = (
    "Your provider's usage limit has lifted. Carry on with the task you were "
    "working on when it stopped you, from where you left off: do not start "
    "over or redo what is already done."
)


def _when(moment: datetime) -> str:
    return f"{moment.astimezone(UTC):%Y-%m-%d %H:%M} UTC"


def waiting_text(agent_name: str, wait: AgentResumeWait) -> str:
    """What the room is told when an agent stops at its usage limit."""
    return (
        f"{agent_name} stopped at its provider's usage limit. Switch will ask "
        f"it to carry on at {_when(wait.resume_at)}, when the limit lifts. "
        "Message it before then to take over instead."
    )


def gave_up_text(agent_name: str, wait: AgentResumeWait) -> str:
    """What the room is told when Switch will not ask the agent to carry on."""
    if wait.attempts > MAX_RESUME_ATTEMPTS:
        why = (
            f"it has stopped there {wait.attempts} times in a row, so Switch "
            "will not ask it to carry on again"
        )
    else:
        why = (
            f"the limit lifts only at {_when(wait.resume_at)}, too far ahead "
            "for Switch to wait"
        )
    return (
        f"{agent_name} stopped at its provider's usage limit, and {why}. "
        "Message it when you want it to continue."
    )


def thread_root_of(wait: AgentResumeWait) -> str | None:
    """Where the turn was asked: its thread, or the room's top level for a
    message asked there (whose row names the message itself)."""
    return None if wait.thread_id == wait.message_id else wait.thread_id


def own_agent_resume(
    ownership: Ownership,
    session_factory: async_sessionmaker[AsyncSession],
    client_lifecycle: ClientLifecycleService,
) -> OwnedKind:
    """Register the resume loop as owned work, wanted by this process; it
    runs here only while this process holds it. Every process has each
    tenant's admin actor, so whichever owns it can post for all of them."""
    resumer = AgentResumer(session_factory, client_lifecycle)
    running: dict[str, asyncio.Task[None]] = {}

    def launch(key: str) -> None:
        task = asyncio.create_task(resumer.run(), name="agent-resume")
        running[key] = task
        task.add_done_callback(lambda done: ended(key, done))

    def ended(key: str, task: asyncio.Task[None]) -> None:
        if task.cancelled() or running.get(key) is not task:
            return
        logger.error(
            "The agent resume loop stopped unexpectedly; restarting",
            exc_info=task.exception(),
        )
        launch(key)

    async def start(key: str, fence: Fence) -> None:
        launch(key)

    async def stop(key: str) -> None:
        task = running.pop(key, None)
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    kind = ownership.kind(RESUMER_KIND, start=start, stop=stop)
    kind.want(RESUMER_KEY)
    return kind


class AgentResumer:
    """Tells rooms about agents stopped at their usage limit, and asks each
    to carry on once its limit lifts, claiming each step in the database first."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        client_lifecycle: ClientLifecycleService,
    ) -> None:
        self._sessions = session_factory
        self._lifecycle = client_lifecycle
        self._waits = AgentResumeWaitStore()
        self._rooms = RoomStore()
        self._agents = AgentStore()
        self._users = UserStore()

    async def run(self) -> None:
        with no_tenant():
            while True:
                await asyncio.sleep(RESUME_INTERVAL_SECONDS)
                try:
                    await self.pass_once(await self._database_now())
                except Exception:
                    logger.exception("Resuming agents after usage limits failed")

    async def _database_now(self) -> datetime:
        """The database's clock, which every process shares."""
        async with self._sessions() as db:
            return (await db.execute(select(func.now()))).scalar_one()

    def _admin(self, tenant_id: str) -> SystemActor | None:
        return next(
            (
                client
                for client in self._lifecycle.get_by_type("admin", tenant_id)
                if isinstance(client, SystemActor)
            ),
            None,
        )

    async def pass_once(self, now: datetime) -> None:
        """One pass over every tenant with a wait to announce or resume by `now`."""
        for tenant_id in await tenants_with_resume_waits_due(self._sessions, now):
            admin = self._admin(tenant_id)
            # Claimed here and not posted would be a message lost, so a
            # process that cannot post for the tenant leaves it to one that can.
            if admin is None:
                continue
            async with tenant_session(self._sessions, tenant_id) as db:
                # An archived workspace's waits wait with it.
                if await is_archived(db, tenant_id):
                    continue
                unannounced = await self._waits.unannounced(db)
                due = await self._waits.due(db, now)
            due_keys = {(wait.agent_id, wait.session_id) for wait in due}
            for wait in unannounced:
                # One already due is asked to carry on below; telling the
                # room it will be, a moment before it is, says nothing.
                if wait.state == "waiting" and (wait.agent_id, wait.session_id) in (
                    due_keys
                ):
                    continue
                try:
                    await self._announce(tenant_id, admin, wait)
                except Exception:
                    logger.exception(
                        "Could not tell the room about agent %s's usage limit "
                        "in tenant %s",
                        wait.agent_id,
                        tenant_id,
                    )
            for wait in due:
                try:
                    await self._resume(tenant_id, admin, wait, now)
                except Exception:
                    # One wait's failure must not hold up the others.
                    logger.exception(
                        "Could not ask agent %s to carry on in tenant %s",
                        wait.agent_id,
                        tenant_id,
                    )

    async def _announce(
        self, tenant_id: str, admin: SystemActor, wait: AgentResumeWait
    ) -> None:
        async with tenant_session(self._sessions, tenant_id) as db:
            if not await self._waits.claim_announcement(db, wait):
                return
            room = await self._rooms.get(db, wait.room_id)
            agent = await self._agents.get(db, wait.agent_id)
            await db.commit()
        if room is None or agent is None or read_only_state(room) is not None:
            return
        text = (
            waiting_text(agent.name, wait)
            if wait.state == "waiting"
            else gave_up_text(agent.name, wait)
        )
        await admin.send_notice(room.transport_room_id, text)

    async def _resume(
        self,
        tenant_id: str,
        admin: SystemActor,
        wait: AgentResumeWait,
        now: datetime,
    ) -> None:
        async with tenant_session(self._sessions, tenant_id) as db:
            # Asked again where it is claimed: the workspace may have been
            # archived since `pass_once` read it.
            if await is_archived(db, tenant_id):
                return
            if not await self._waits.claim_resume(db, wait, now):
                return
            room = await self._rooms.get(db, wait.room_id)
            agent = await self._agents.get(db, wait.agent_id)
            owner = (
                await self._users.get(db, agent.owner_id)
                if agent is not None and agent.owner_id is not None
                else None
            )
            present = agent is not None and agent.id in await self._rooms.get_agent_ids(
                db, wait.room_id
            )
            await db.commit()
        if room is None or agent is None:
            return
        state = read_only_state(room)
        if state is not None:
            # A frozen or archived room takes no posts (`room_read_only.py`).
            logger.warning(
                "Did not ask agent %s to carry on: room %s is %s",
                agent.id,
                room.id,
                state,
            )
            return
        if not present or owner is None:
            logger.warning(
                "Did not ask agent %s to carry on in room %s: %s",
                agent.id,
                room.id,
                "it left the room" if not present else "it has no owner",
            )
            await admin.send_notice(
                room.transport_room_id,
                f"{agent.name}'s usage limit has lifted, but Switch could not ask "
                "it to carry on here. Message it when you want it to continue.",
            )
            return
        await admin.send_platform_message(
            room.transport_room_id,
            f"@{agent.name} {RESUME_TEXT}",
            thread_root_id=thread_root_of(wait),
            on_behalf_of=OnBehalfOf(owner.id, owner.name),
        )
        logger.info(
            "Asked agent %s to carry on in room %s after its usage limit lifted "
            "(attempt %d)",
            agent.id,
            room.id,
            wait.attempts,
        )
