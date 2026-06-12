from sqlalchemy import Column, String, Integer, Numeric, DateTime, JSON, BigInteger
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import declarative_base
from datetime import datetime
import uuid

Base = declarative_base()

class OrderEventLog(Base):
    __tablename__ = 'order_events_log'
    __table_args__ = {'schema': 'analytics_service'}
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    event_type = Column(String(100), nullable=False)
    order_id = Column(UUID(as_uuid=True))
    user_id = Column(UUID(as_uuid=True))
    payload = Column(JSON, nullable=False)
    kafka_offset = Column(BigInteger)
    kafka_partition = Column(Integer)
    kafka_topic = Column(String(255))
    processed_at = Column(DateTime(timezone=True), default=datetime.utcnow)

class HourlyOrderMetric(Base):
    __tablename__ = 'hourly_order_metrics'
    __table_args__ = {'schema': 'analytics_service'}
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    hour_bucket = Column(DateTime(timezone=True), nullable=False, unique=True)
    total_orders = Column(Integer, nullable=False, default=0)
    total_revenue = Column(Numeric(14,2), nullable=False, default=0)
    successful_orders = Column(Integer, nullable=False, default=0)
    failed_orders = Column(Integer, nullable=False, default=0)
    avg_order_value = Column(Numeric(12,2))
    computed_at = Column(DateTime(timezone=True), default=datetime.utcnow)

class DeadLetterMessage(Base):
    __tablename__ = 'dead_letter_messages'
    __table_args__ = {'schema': 'analytics_service'}
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    original_topic = Column(String(255), nullable=False)
    original_partition = Column(Integer, nullable=False)
    original_offset = Column(String(255), nullable=False)
    failed_at = Column(DateTime(timezone=True), nullable=False)
    error_message = Column(String, nullable=False)
    retry_count = Column(Integer, nullable=False)
    payload = Column(JSON, nullable=False)
    resolved = Column(Integer, default=0) # 0 for false, 1 for true
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)