
from fastapi import APIRouter, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from services.health import readiness

router = APIRouter()


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@router.get("/health/live")
async def live():
    return {"status": "ok"}


@router.get("/health/ready", responses={503: {"description": "PostgreSQL недоступен"}})
async def ready(request: Request, response: Response):
    state = request.app.state
    result = await readiness(state.db_pool, state.prediction_cache)
    if result["status"] == "unavailable":
        response.status_code = 503
    return result
