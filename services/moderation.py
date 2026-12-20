import asyncio
import os
import random
from collections.abc import Callable

from prometheus_client import Counter, Gauge, Histogram

from repositories.advertisements import AdvertisementRepository
from schemas import Advertisement

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))

# 0 отключает ограничение для контрольного прогона.
slots = asyncio.Semaphore(MODEL_MAX_CONCURRENCY) if MODEL_MAX_CONCURRENCY else None
in_flight = Gauge("model_in_flight", "Active model calls")
rejected = Counter("model_rejected_total", "Timed out waiting for a model slot")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
for outcome in ("violation", "ok", "error", "timeout"):
    predictions.labels(outcome)
duration = Histogram(
    "model_prediction_duration_seconds", "Model execution time without queueing",
    buckets=(.05, .1, .15, .2, .25, .3, .35, .5, 1, 2, 3, 4, 5, 6, 8),
)


class ModelError(Exception):
    pass


class ModelTimeout(TimeoutError):
    pass


class ModelBusy(Exception):
    pass


async def model_delay() -> None:
    await asyncio.sleep(random.uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S))


async def run_model(callback: Callable[[], bool], *, sync: bool = True) -> bool:
    limit = slots if sync else None
    if limit is not None:
        try:
            async with asyncio.timeout(MODEL_QUEUE_TIMEOUT_S):
                await limit.acquire()
        except TimeoutError as error:
            rejected.inc()
            raise ModelBusy from error

    try:
        with in_flight.track_inprogress(), duration.time():
            async with asyncio.timeout(MODEL_TIMEOUT_S):
                await model_delay()
                if random.random() < MODEL_FAILURE_RATE:
                    raise ModelError("Сбой модели")
                result = callback()
        predictions.labels("violation" if result else "ok").inc()
        return result
    except TimeoutError as error:
        predictions.labels("timeout").inc()
        raise ModelTimeout from error
    except Exception:
        predictions.labels("error").inc()
        raise
    finally:
        if limit is not None:
            limit.release()


class ModerationService:
    def __init__(self, repository: AdvertisementRepository) -> None:
        self._repository = repository

    def predict(self, advertisement: Advertisement) -> bool:
        self._repository.save(advertisement)
        return self.has_violation(advertisement)

    @staticmethod
    def has_violation(advertisement: Advertisement) -> bool:
        return not advertisement.is_verified_seller and advertisement.images_qty == 0
