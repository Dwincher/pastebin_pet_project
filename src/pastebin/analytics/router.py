from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.analytics.models import AnalyticsDaily
from pastebin.db.session import get_session

router = APIRouter(prefix="/stats", tags=["stats"])


@router.get("")
async def stats_summary(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    totals = (
        await session.execute(
            select(
                func.coalesce(func.sum(AnalyticsDaily.view_count), 0),
                func.coalesce(func.sum(AnalyticsDaily.created_count), 0),
                func.coalesce(func.sum(AnalyticsDaily.deleted_count), 0),
            )
        )
    ).one()
    today = datetime.now(UTC).date()
    today_row = (
        await session.execute(select(AnalyticsDaily).where(AnalyticsDaily.day == today))
    ).scalar_one_or_none()
    return {
        "views_total": int(totals[0]),
        "pastes_created_total": int(totals[1]),
        "pastes_deleted_total": int(totals[2]),
        "today": {
            "day": today.isoformat(),
            "views": today_row.view_count if today_row else 0,
            "created": today_row.created_count if today_row else 0,
            "deleted": today_row.deleted_count if today_row else 0,
        },
    }
