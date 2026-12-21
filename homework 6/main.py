import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse

from database import TRANSIENT_DATABASE_ERRORS, lifespan
from observability.middleware import RequestMiddleware
from routers.health import router as health_router
from routers.moderation import router as moderation_router
from routers.predict import router as prediction_router
from schemas import ValidationErrorResponse
from services.moderation import ModelBusy, ModelError, ModelTimeout

logger = logging.getLogger(__name__)

app = FastAPI(title="Сервис модерации объявлений", version="6.0.0", lifespan=lifespan)
app.add_middleware(RequestMiddleware)
app.include_router(health_router)
app.include_router(prediction_router)
app.include_router(moderation_router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    # Do not echo request data or validator internals in the response.
    errors = [
        {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    response = ValidationErrorResponse(detail=errors)
    return JSONResponse(status_code=400, content=response.model_dump())


@app.exception_handler(ModelBusy)
async def model_busy(request: Request, exc: ModelBusy) -> JSONResponse:
    return JSONResponse(
        {"detail": "Model busy. Retry later or use /async_predict"},
        status_code=503, headers={"Retry-After": "1"},
    )


@app.exception_handler(ModelTimeout)
@app.exception_handler(ModelError)
async def model_failed(request: Request, exc: Exception) -> JSONResponse:
    reason = "Model timeout" if isinstance(exc, ModelTimeout) else "Model unavailable"
    logger.warning(reason)
    return JSONResponse({"detail": f"{reason}. Try /async_predict"}, status_code=503)


async def database_unavailable(request: Request, exc: Exception) -> JSONResponse:
    logger.warning("PostgreSQL unavailable: %s", exc)
    return JSONResponse({"detail": "Database unavailable"}, status_code=503)


for error_type in TRANSIENT_DATABASE_ERRORS:
    app.add_exception_handler(error_type, database_unavailable)


def custom_openapi() -> dict:
    if app.openapi_schema is None:
        schema = get_openapi(title=app.title, version=app.version, routes=app.routes)
        # Request validation uses 400 instead of FastAPI's default 422.
        for path in schema["paths"].values():
            for operation in path.values():
                operation.get("responses", {}).pop("422", None)
        app.openapi_schema = schema
    return app.openapi_schema


app.openapi = custom_openapi
