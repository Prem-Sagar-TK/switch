"""Sessions stopped at their provider's usage limit (`AgentResumeWait`).

Written as a turn's end is recorded (`AgentSessionActivityService.report_item`),
inside that transaction, and read and claimed by the resume loop
(`switch_core/agent_resume.py`).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import and_, delete, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from switch_core.db.models import AgentResumeWait

# A session is asked to carry on at most this many times in a row; stopping at
# the limit once more after that gives up, so a limit that never really lifts
# cannot keep an agent retrying for ever.
MAX_RESUME_ATTEMPTS = 3
# Past this, the provider's reset time is not one worth holding a session
# for: a person is better placed to decide whether to carry on.
MAX_RESUME_WAIT = timedelta(days=7)
# Asked a little after the provider's own reset time, so the first request
# after it is not refused by a clock a few seconds behind.
RESUME_GRACE = timedelta(seconds=60)


class AgentResumeWaitStore:
    async def get(
        self, session: AsyncSession, agent_id: str, session_id: str
    ) -> AgentResumeWait | None:
        return (
            await session.execute(
                select(AgentResumeWait).where(
                    AgentResumeWait.agent_id == agent_id,
                    AgentResumeWait.session_id == session_id,
                )
            )
        ).scalar_one_or_none()

    async def record_limit(
        self,
        session: AsyncSession,
        *,
        tenant_id: str,
        agent_id: str,
        session_id: str,
        turn_id: str,
        room_id: str,
        thread_id: str | None,
        message_id: str | None,
        resets_at: datetime,
        stopped_at: datetime,
    ) -> AgentResumeWait:
        """Record that the session's turn stopped at its provider's usage limit.

        A session that stops again after Switch asked it to carry on counts
        one more attempt; past `MAX_RESUME_ATTEMPTS`, or for a limit that
        lifts more than `MAX_RESUME_WAIT` after the turn stopped, the wait
        gives up rather than waits. Either way the room is told anew."""
        existing = (
            await session.execute(
                select(AgentResumeWait)
                .where(
                    AgentResumeWait.agent_id == agent_id,
                    AgentResumeWait.session_id == session_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        attempts = (
            existing.attempts + 1
            if existing is not None and existing.state == "resumed"
            else 1
        )
        too_far = resets_at - stopped_at > MAX_RESUME_WAIT
        state = "gave_up" if attempts > MAX_RESUME_ATTEMPTS or too_far else "waiting"
        wait = existing or AgentResumeWait(
            tenant_id=tenant_id, agent_id=agent_id, session_id=session_id
        )
        wait.turn_id = turn_id
        wait.room_id = room_id
        wait.thread_id = thread_id
        wait.message_id = message_id
        wait.resume_at = resets_at + RESUME_GRACE
        wait.state = state
        wait.attempts = attempts
        wait.announced = False
        wait.updated_at = stopped_at
        if existing is None:
            session.add(wait)
        await session.flush()
        return wait

    async def cancel_waiting(
        self, session: AsyncSession, agent_id: str, session_id: str, room_id: str | None
    ) -> int:
        """A new turn began for the agent: whoever started it took over, so a
        wait on the session (or on the agent in the same room) is no longer
        Switch's to resume. Only waits still waiting; one already resumed is
        the turn now starting."""
        where = AgentResumeWait.session_id == session_id
        if room_id is not None:
            where = or_(where, AgentResumeWait.room_id == room_id)
        result = await session.execute(
            delete(AgentResumeWait)
            .where(
                AgentResumeWait.agent_id == agent_id,
                AgentResumeWait.state == "waiting",
                where,
            )
            .execution_options(synchronize_session=False)
        )
        return int(result.rowcount or 0)  # type: ignore[attr-defined]

    async def close(
        self, session: AsyncSession, agent_id: str, session_id: str, room_id: str | None
    ) -> int:
        """A turn of the session ended other than at the usage limit: there is
        nothing left to resume, and the next stop starts counting afresh. A
        resumed wait the agent picked up in another session of the same room
        (its host restarted) is closed too."""
        where = AgentResumeWait.session_id == session_id
        if room_id is not None:
            where = or_(
                where,
                and_(
                    AgentResumeWait.room_id == room_id,
                    AgentResumeWait.state != "waiting",
                ),
            )
        result = await session.execute(
            delete(AgentResumeWait)
            .where(AgentResumeWait.agent_id == agent_id, where)
            .execution_options(synchronize_session=False)
        )
        return int(result.rowcount or 0)  # type: ignore[attr-defined]

    async def unannounced(self, session: AsyncSession) -> list[AgentResumeWait]:
        """Waits the room has not been told about, oldest first."""
        result = await session.execute(
            select(AgentResumeWait)
            .where(
                AgentResumeWait.announced.is_(False),
                AgentResumeWait.state.in_(("waiting", "gave_up")),
            )
            .order_by(AgentResumeWait.updated_at)
        )
        return list(result.scalars())

    async def due(self, session: AsyncSession, now: datetime) -> list[AgentResumeWait]:
        """Waits whose limit has lifted by `now`, earliest first."""
        result = await session.execute(
            select(AgentResumeWait)
            .where(
                AgentResumeWait.state == "waiting",
                AgentResumeWait.resume_at <= now,
            )
            .order_by(AgentResumeWait.resume_at)
        )
        return list(result.scalars())

    async def claim_announcement(
        self, session: AsyncSession, wait: AgentResumeWait
    ) -> bool:
        """Take telling the room about `wait` as it was read. Whether this
        caller took it: of several processes, one sees the row change."""
        result = await session.execute(
            update(AgentResumeWait)
            .where(
                AgentResumeWait.agent_id == wait.agent_id,
                AgentResumeWait.session_id == wait.session_id,
                AgentResumeWait.state == wait.state,
                AgentResumeWait.turn_id == wait.turn_id,
                AgentResumeWait.announced.is_(False),
            )
            .values(announced=True)
            .execution_options(synchronize_session=False)
        )
        return int(result.rowcount or 0) == 1  # type: ignore[attr-defined]

    async def claim_resume(
        self, session: AsyncSession, wait: AgentResumeWait, now: datetime
    ) -> bool:
        """Take asking the agent to carry on, for the stop `wait` was read
        at. The update matches only while the session still waits on that
        turn, so it is asked once however many processes try, and not at all
        once a person has taken over."""
        result = await session.execute(
            update(AgentResumeWait)
            .where(
                AgentResumeWait.agent_id == wait.agent_id,
                AgentResumeWait.session_id == wait.session_id,
                AgentResumeWait.state == "waiting",
                AgentResumeWait.turn_id == wait.turn_id,
                AgentResumeWait.resume_at <= now,
            )
            .values(state="resumed", announced=True, updated_at=now)
            .execution_options(synchronize_session=False)
        )
        return int(result.rowcount or 0) == 1  # type: ignore[attr-defined]
