from pydantic import BaseModel, ConfigDict, Field


class Advertisement(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int = Field(ge=0)


class ModerationRequest(BaseModel):
    item_id: int = Field(strict=True, gt=0, le=2_147_483_647)
