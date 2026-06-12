from sqlalchemy import Column, String, Integer, JSON, DateTime
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import declarative_base
from datetime import datetime
import uuid

Base = declarative_base()

class NotificationLog(Base):
    __tablename__ = 'notification_logs'
    __table_args__ = {'schema': 'notification_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), nullable=False)
    order_id = Column(UUID(as_uuid=True))
    channel = Column(String(50), nullable=False)
    template_key = Column(String(100), nullable=False)
    payload = Column(JSON, nullable=False)
    status = Column(String(50), nullable=False, default='QUEUED')
    sent_at = Column(DateTime(timezone=True))
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)

# --- REQUIREMENT #17: Missing Webhook Model Added ---
class WebhookDeliveryFailure(Base):
    __tablename__ = 'webhook_delivery_failures'
    __table_args__ = {'schema': 'notification_service'}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id = Column(String(255), nullable=False) 
    target_url = Column(String, nullable=False)
    payload = Column(JSON, nullable=False)
    attempts = Column(Integer, nullable=False)
    failed_at = Column(DateTime(timezone=True), default=datetime.utcnow)