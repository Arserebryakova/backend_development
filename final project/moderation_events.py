from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict

from schemas import DatabaseId

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


class ModerationRequestEvent(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    event_id: UUID
    task_id: DatabaseId
    item_id: DatabaseId
    created_at: AwareDatetime
