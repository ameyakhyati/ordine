import enum
import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Enum, ForeignKey, Index, func, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class OfferStatus(enum.StrEnum):
    PENDING = "PENDING"
    ACCEPTED = "ACCEPTED"
    EXPIRED = "EXPIRED"
    DECLINED = "DECLINED"
    CANCELLED = "CANCELLED"


class DispatchOffer(Base):
    __tablename__ = "dispatch_offers"
    __table_args__ = (
        CheckConstraint(
            "(status = 'PENDING' AND responded_at IS NULL) "
            "OR (status <> 'PENDING' AND responded_at IS NOT NULL)",
            name="ck_dispatch_offers_responded_at_consistency",
        ),
        Index("ix_dispatch_offers_order_id_rider_id", "order_id", "rider_id"),
        Index(
            "uq_dispatch_offers_pending_order",
            "order_id",
            unique=True,
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "uq_dispatch_offers_accepted_order",
            "order_id",
            unique=True,
            postgresql_where=text("status = 'ACCEPTED'"),
        ),
        Index(
            "uq_dispatch_offers_pending_rider",
            "rider_id",
            unique=True,
            postgresql_where=text("status = 'PENDING'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="RESTRICT"),
        nullable=False,
    )
    rider_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("rider_profiles.user_id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    status: Mapped[OfferStatus] = mapped_column(
        Enum(
            OfferStatus,
            name="ck_dispatch_offers_status",
            native_enum=False,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=OfferStatus.PENDING,
        server_default=OfferStatus.PENDING.value,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    responded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )