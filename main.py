import asyncio
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

from database import DatabaseUnavailable, get_database_url, open_connection
from repositories.cache import open_cache
from routers.predict import router
from services.metrics import RequestMetrics
from services.moderation import ModelBusy, ModelError, ModelTimeout
from services.tracing import configure_logging

configure_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        asyncpg.create_pool(get_database_url(), min_size=0, max_size=10) as pool,
        open_cache() as cache,
    ):
        app.state.pool = pool
        app.state.cache = cache
        yield


class ModerationAPI(FastAPI):
    def openapi(self):
        schema = super().openapi()
        # Общий обработчик RequestValidationError возвращает 400 на всех маршрутах.
        for path in schema["paths"].values():
            for operation in path.values():
                responses = operation.get("responses", {})
                validation = responses.pop("422", None)
                if validation is not None:
                    responses.setdefault("400", {"description": "Ошибка валидации"})
                    responses["400"]["content"] = validation["content"]
        return schema


app = ModerationAPI(title="Модерация объявлений", lifespan=lifespan)
app.add_middleware(RequestMetrics)
app.include_router(router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(0.5):
            async with open_connection(request.app.state.pool) as connection:
                await connection.fetchval("SELECT 1")
    except (DatabaseUnavailable, asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)
    try:
        async with asyncio.timeout(0.3):
            await request.app.state.cache.client.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.exception_handler(Exception)
async def unexpected_error(request: Request, exc: Exception):
    return JSONResponse({"detail": "Internal server error"}, status_code=500,
                        headers={"X-Request-ID": request.state.trace_id})


@app.exception_handler(DatabaseUnavailable)
async def unavailable(request: Request, exc: DatabaseUnavailable):
    return JSONResponse({"detail": "Нет соединения с PostgreSQL"}, status_code=503)


@app.exception_handler(ModelBusy)
async def overloaded(request: Request, exc: ModelBusy):
    return JSONResponse({"detail": "Модель занята. Повторите запрос позже."},
                        status_code=503, headers={"Retry-After": "1"})


@app.exception_handler(ModelTimeout)
@app.exception_handler(ModelError)
async def model_error(request: Request, exc: ModelError | ModelTimeout):
    if isinstance(exc, ModelTimeout):
        return JSONResponse({"detail": "Модель не ответила вовремя. Используйте /async_predict."},
                            status_code=503)
    return JSONResponse({"detail": "Ошибка модели"}, status_code=503)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})
