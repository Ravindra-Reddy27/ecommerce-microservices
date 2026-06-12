from pydantic import BaseModel, UUID4, constr, Field
from typing import List, Optional
from datetime import datetime

class OrderItemCreate(BaseModel):
    productId: UUID4
    quantity: int = Field(gt=0)
    unitPrice: float = Field(gt=0)

class OrderCreate(BaseModel):
    userId: UUID4
    items: List[OrderItemCreate]
    currency: str = Field(default="USD", min_length=3, max_length=3)
    idempotencyKey: str = Field(max_length=255)

class OrderItemResponse(BaseModel):
    productId: UUID4
    quantity: int
    unitPrice: float

class OrderResponse(BaseModel):
    id: UUID4
    userId: UUID4
    status: str
    totalAmount: float
    currency: str
    idempotencyKey: str
    items: List[OrderItemResponse]
    createdAt: datetime

    class Config:
        from_attributes = True