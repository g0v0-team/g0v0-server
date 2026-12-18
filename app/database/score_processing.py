"""Durable work created in the same transaction as a score submission."""

from datetime import datetime

from app.helpers import utcnow

from sqlmodel import JSON, BigInteger, Column, Field, ForeignKey, Index, SQLModel


def score_job_now() -> datetime:
    # MySQL DATETIME stores naive UTC values.
    return utcnow().replace(tzinfo=None)


class ScoreProcessingJob(SQLModel, table=True):
    __tablename__: str = "score_processing_jobs"
    __table_args__ = (Index("ix_score_processing_jobs_available", "available_at", "score_id", "stage"),)

    score_id: int = Field(sa_column=Column(BigInteger, ForeignKey("scores.id", ondelete="CASCADE"), primary_key=True))
    stage: str = Field(primary_key=True, max_length=16)
    available_at: datetime = Field(default_factory=score_job_now)
    attempts: int = 0
    payload: dict | None = Field(default=None, sa_column=Column(JSON))
