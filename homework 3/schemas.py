from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

DatabaseId = Annotated[int, Field(gt=0, le=2**31 - 1)]


class StrictInput(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        str_strip_whitespace=True,
    )


class PredictionRequest(StrictInput):
    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0)
    images_qty: int = Field(ge=0)


class UserCreate(StrictInput):
    first_name: str = Field(min_length=1)
    last_name: str = Field(min_length=1)
    is_verified: bool
    violations_qty: int = Field(default=0, ge=0, le=2**31 - 1)


class User(UserCreate):
    id: DatabaseId


class AdvertisementCreate(StrictInput):
    seller_id: DatabaseId
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0, le=2**31 - 1)
    images_qty: int = Field(ge=0, le=2**31 - 1)


class Advertisement(AdvertisementCreate):
    id: DatabaseId


class ValidationIssue(BaseModel):
    loc: list[str | int]
    msg: str
    type: str


class ValidationErrorResponse(BaseModel):
    detail: list[ValidationIssue]


class ErrorResponse(BaseModel):
    detail: str

