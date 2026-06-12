from sqlalchemy import Column, String, Integer, DateTime, ForeignKey
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import declarative_base
from datetime import datetime
import uuid

Base = declarative_base()

class Product(Base):
    __tablename__ = 'products'
    __table_args__ = {'schema': 'inventory_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    sku = Column(String(100), unique=True, nullable=False)
    name = Column(String(255), nullable=False)
    total_stock = Column(Integer, nullable=False)
    reserved_stock = Column(Integer, nullable=False, default=0)
    # Note: available_stock is a generated column in DB, we don't map it for inserts
    reorder_threshold = Column(Integer, nullable=False, default=10)
    version = Column(Integer, nullable=False, default=1)
    updated_at = Column(DateTime(timezone=True), default=datetime.utcnow, onupdate=datetime.utcnow)

class StockReservation(Base):
    __tablename__ = 'stock_reservations'
    __table_args__ = {'schema': 'inventory_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id = Column(UUID(as_uuid=True), nullable=False)
    product_id = Column(UUID(as_uuid=True), ForeignKey('inventory_service.products.id'), nullable=False)
    quantity = Column(Integer, nullable=False)
    status = Column(String(50), nullable=False, default='ACTIVE')
    expires_at = Column(DateTime(timezone=True), nullable=False)
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)

class StockMovement(Base):
    __tablename__ = 'stock_movements'
    __table_args__ = {'schema': 'inventory_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    product_id = Column(UUID(as_uuid=True), ForeignKey('inventory_service.products.id'), nullable=False)
    movement_type = Column(String(50), nullable=False)
    quantity_delta = Column(Integer, nullable=False)
    reference_id = Column(UUID(as_uuid=True))
    reference_type = Column(String(100))
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)