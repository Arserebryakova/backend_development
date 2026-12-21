import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from database import lifespan
from routers.moderation import router as moderation_router
from routers.predict import router as prediction_router
from schemas import ValidationErrorResponse

logger = logging.getLogger(__name__)

app = FastAPI(title="Сервис модерации объявлений", version="4.0.0", lifespan=lifespan)
app.include_router(prediction_router)
app.include_router(moderation_router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    # ValidationIssue exposes only loc, msg and type, never the submitted value.
    response = ValidationErrorResponse(detail=exc.errors())
    return JSONResponse(status_code=400, content=response.model_dump())


@app.exception_handler(Exception)
async def internal_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error(
        "Unhandled error for %s %s", request.method, request.url.path, exc_info=exc
    )
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


default_openapi = app.openapi


def custom_openapi() -> dict:
    if app.openapi_schema is None:
        schema = default_openapi()
        # Validation errors use HTTP 400 for every endpoint.
        for path in schema["paths"].values():
            for operation in path.values():
                if isinstance(operation, dict):
                    operation.get("responses", {}).pop("422", None)
    return app.openapi_schema


app.openapi = custom_openapi
