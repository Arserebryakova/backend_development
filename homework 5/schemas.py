from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

DatabaseId = Annotated[int, Field(gt=0, le=2**31 - 1)]


class PredictionRequest(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        str_strip_whitespace=True,
    )

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0)
    images_qty: int = Field(ge=0)


class ItemPrediction(BaseModel):
    model_config = ConfigDict(strict=True)

    is_verified_seller: bool
    has_images: bool
    is_violation: bool
    from_catalog: bool

    def matches(self, advertisement: PredictionRequest) -> bool:
        return (self.is_verified_seller == advertisement.is_verified_seller
                and self.has_images == (advertisement.images_qty > 0))


class UserCreate(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        str_strip_whitespace=True,
    )

    first_name: str = Field(min_length=1)
    last_name: str = Field(min_length=1)
    is_verified: bool
    violations_qty: int = Field(default=0, ge=0, le=2**31 - 1)


class User(UserCreate):
    id: int = Field(gt=0, le=2**31 - 1)


class AdvertisementCreate(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        str_strip_whitespace=True,
    )

    seller_id: int = Field(gt=0, le=2**31 - 1)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0, le=2**31 - 1)
    images_qty: int = Field(ge=0, le=2**31 - 1)


class Advertisement(AdvertisementCreate):
    is_closed: bool
    id: int = Field(gt=0, le=2**31 - 1)


class AsyncPredictionRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: DatabaseId


class ModerationTaskAccepted(BaseModel):
    task_id: DatabaseId
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: DatabaseId
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class ValidationIssue(BaseModel):
    loc: list[str | int]
    msg: str
    type: str


class ValidationErrorResponse(BaseModel):
    detail: list[ValidationIssue]


class ErrorResponse(BaseModel):
    detail: str
