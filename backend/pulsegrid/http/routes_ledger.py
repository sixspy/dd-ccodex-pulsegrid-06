"""遥测册、隔离廊、链路窗、墙上基准钟齐套看板。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from pulsegrid.http.deps import get_principal
from pulsegrid.security.hmac_session import Principal

router = APIRouter()


@router.get("/telemetry")
def telemetry(
    request: Request,
    bay: str = "",
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_telemetry(limit=limit, bay=bay.strip())}


@router.get("/quarantine")
def quarantine(
    request: Request,
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_quarantine(limit=limit)}


@router.get("/link-board")
def link_board(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    return {"rows": request.app.state.store.list_link_board()}


@router.get("/clock-board")
def clock_board(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    principal: Principal = Depends(get_principal),
) -> dict:
    """齐套看板：解析面（校时账）、墙上钟读数、拒收明细三面同源，杜绝假绿。"""
    del principal
    clock = request.app.state.wall_clock
    stats = clock.stats()
    return {
        "wall": {
            "reading": stats["reading"],
            "baseline": stats["baseline"],
            "held": stats["held"],
            "drift_ms": stats["drift_ms"],
            "policy": stats["policy"],
        },
        "tally": {
            "total": stats["total"],
            "accepted": stats["accepted"],
            "rejected": stats["rejected"],
        },
        "journal": clock.journal(limit=limit),
        "rejects": request.app.state.store.list_clock_rejects(limit=limit),
    }
