from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, HttpUrl


class CrawlJobCreate(BaseModel):
    seed_url: HttpUrl


class CrawlJobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    seed_url: str
    status: str
    created_at: datetime


class CrawlJobURLResponse(BaseModel):
    id: UUID
    url: str
    status: str
    attempts: int
    last_error: str | None
