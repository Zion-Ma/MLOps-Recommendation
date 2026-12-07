# creates FastAPI app
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.events import router as events_router
from app.api.recommendations import router as recommendations_router
from app.monitoring.metrics import metrics_endpoint, prometheus_middleware
from app.streaming.producer import EventPublisher, events_backend


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    publisher = EventPublisher() if events_backend() == "kafka" else None
    app.state.event_publisher = publisher
    try:
        yield
    finally:
        app.state.event_publisher = None
        if publisher is not None:
            publisher.close()


app = FastAPI(title="News Recommendation API", lifespan=lifespan)

app.middleware("http")(prometheus_middleware)

app.include_router(recommendations_router)
app.include_router(events_router)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics() -> object:
    return metrics_endpoint()
