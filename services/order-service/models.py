from sqlalchemy import Column, String, Numeric, Integer, Boolean, DateTime, ForeignKey, JSON
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import declarative_base, relationship
from datetime import datetime
import uuid

Base = declarative_base()

class Order(Base):
    __tablename__ = 'orders'
    __table_args__ = {'schema': 'order_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), nullable=False)
    status = Column(String(50), nullable=False, default='PENDING')
    total_amount = Column(Numeric(12, 2), nullable=False)
    currency = Column(String(3), nullable=False, default='USD')
    metadata_ = Column('metadata', JSON, default={})
    idempotency_key = Column(String(255), unique=True, nullable=False)
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    updated_at = Column(DateTime(timezone=True), default=datetime.utcnow, onupdate=datetime.utcnow)

    items = relationship("OrderItem", back_populates="order")
    status_history = relationship("OrderStatusHistory", back_populates="order")

class OrderItem(Base):
    __tablename__ = 'order_items'
    __table_args__ = {'schema': 'order_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id = Column(UUID(as_uuid=True), ForeignKey('order_service.orders.id'), nullable=False)
    product_id = Column(UUID(as_uuid=True), nullable=False)
    quantity = Column(Integer, nullable=False)
    unit_price = Column(Numeric(12, 2), nullable=False)
    reserved = Column(Boolean, nullable=False, default=False)

    order = relationship("Order", back_populates="items")

class OrderStatusHistory(Base):
    __tablename__ = 'order_status_history'
    __table_args__ = {'schema': 'order_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id = Column(UUID(as_uuid=True), ForeignKey('order_service.orders.id'), nullable=False)
    from_status = Column(String(50))
    to_status = Column(String(50), nullable=False)
    reason = Column(String)
    transitioned_at = Column(DateTime(timezone=True), default=datetime.utcnow)

    order = relationship("Order", back_populates="status_history")