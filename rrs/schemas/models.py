from datetime import datetime

from sqlalchemy import Boolean, Column, DateTime, ForeignKey, ForeignKeyConstraint, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import relationship
from sqlalchemy.sql import text as sql_text

from rrs.schemas.base import RRSBase


class Subject(RRSBase):
    __tablename__ = "subjects"

    subject_id = Column(Text, primary_key=True)
    name = Column(Text, nullable=True)
    subject_title = Column(Text, nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=sql_text("(now() at time zone 'utc')")
    )
    updated_at = Column(
        DateTime(),
        default=datetime.now,
        onupdate=sql_text("now() at time zone 'Europe/Paris'"),
        nullable=True,
    )

    segments = relationship("Segment", back_populates="subject")
    cases = relationship("Case", back_populates="subject")
    clusters = relationship("Cluster", back_populates="subject")
    dictionary_entries = relationship("DictionaryEntry", back_populates="subject")
    ads = relationship("Ad", back_populates="subject")


class DictionaryEntry(RRSBase):
    __tablename__ = "dictionary"

    keyword_id = Column(String, primary_key=True)
    subject_id = Column(String, ForeignKey("subjects.subject_id"), nullable=True)
    keyword = Column(String, nullable=True)
    high_risk_false_positive = Column(Boolean, nullable=True)
    validated = Column(Boolean, nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=sql_text("(now() at time zone 'utc')")
    )
    updated_at = Column(
        DateTime(),
        default=datetime.now,
        onupdate=sql_text("now() at time zone 'Europe/Paris'"),
        nullable=True,
    )

    subject = relationship("Subject", back_populates="dictionary_entries")


class Segment(RRSBase):
    __tablename__ = "segments"

    segment_id = Column(String, primary_key=True)
    subject_id = Column(String, ForeignKey("subjects.subject_id"), primary_key=True)
    s3_uri = Column(String, nullable=True)
    n_keywords = Column(Integer, nullable=True)
    start = Column(DateTime(timezone=True), nullable=True)
    channel_name = Column(String, nullable=True)
    channel_title = Column(String, nullable=True)
    channel_program = Column(String, nullable=True)
    keywords = Column(ARRAY(Text), nullable=True)
    url_mediatree = Column(String, nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=sql_text("(now() at time zone 'utc')")
    )
    updated_at = Column(
        DateTime(),
        default=datetime.now,
        onupdate=sql_text("now() at time zone 'Europe/Paris'"),
        nullable=True,
    )

    subject = relationship("Subject", back_populates="segments")
    cases = relationship("Case", back_populates="segment", overlaps="subject,cases")


class Ad(RRSBase):
    """Advertising text found around the keywords of a subject (rrs/keyword_detection/detect_ads.py):
    a context repeated many times in the transcripts. ad_id is a hash of the subject and of the
    normalized text."""

    __tablename__ = "ads"

    ad_id = Column(String, primary_key=True)
    subject_id = Column(String, ForeignKey("subjects.subject_id"), nullable=False, index=True)
    text = Column(Text, nullable=False)
    keywords_contained = Column(ARRAY(Text), nullable=True)
    first_seen = Column(DateTime(timezone=True), nullable=True)
    last_seen = Column(DateTime(timezone=True), nullable=True)
    updated_at = Column(
        DateTime(),
        server_default=sql_text("(now() at time zone 'utc')"),
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
        nullable=True,
    )

    subject = relationship("Subject", back_populates="ads")


class Case(RRSBase):
    __tablename__ = "cases"
    __table_args__ = (
        UniqueConstraint("case_id", "segment_id", "subject_id", name="uq_cases_case_segment_subject"),
        ForeignKeyConstraint(
            ["segment_id", "subject_id"],
            ["segments.segment_id", "segments.subject_id"],
            name="cases_segment_id_subject_id_fkey",
        ),
    )

    case_id = Column(String, primary_key=True)
    segment_id = Column(String, nullable=True)
    subject_id = Column(String, ForeignKey("subjects.subject_id"), nullable=True)
    model_score = Column(String, nullable=True)
    model_reason = Column(String, nullable=True)
    start = Column(DateTime(timezone=True), nullable=True)
    text = Column(Text, nullable=True)
    url_labelstudio = Column(String, nullable=True)
    is_labeled = Column(Boolean, nullable=True)
    mesinfo_choice = Column(String, nullable=True)
    analysis = Column(Text, nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=sql_text("(now() at time zone 'utc')")
    )
    updated_at = Column(
        DateTime(),
        default=datetime.now,
        onupdate=sql_text("now() at time zone 'Europe/Paris'"),
        nullable=True,
    )

    segment = relationship("Segment", back_populates="cases", overlaps="subject,cases")
    subject = relationship("Subject", back_populates="cases", overlaps="segment,cases")
    case_to_clusters = relationship("CaseToCluster", back_populates="case")


class Cluster(RRSBase):
    __tablename__ = "clusters"

    cluster_id = Column(String, primary_key=True)
    subject_id = Column(String, ForeignKey("subjects.subject_id"), nullable=True)
    cluster_text = Column(String, nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=sql_text("(now() at time zone 'utc')")
    )
    updated_at = Column(
        DateTime(),
        default=datetime.now,
        onupdate=sql_text("now() at time zone 'Europe/Paris'"),
        nullable=True,
    )

    subject = relationship("Subject", back_populates="clusters")
    case_to_clusters = relationship("CaseToCluster", back_populates="cluster")


class CaseToCluster(RRSBase):
    __tablename__ = "case_to_clusters"

    case_id = Column(String, ForeignKey("cases.case_id"), primary_key=True)
    cluster_id = Column(String, ForeignKey("clusters.cluster_id"), primary_key=True)
    created_at = Column(
        DateTime(timezone=True), server_default=sql_text("(now() at time zone 'utc')")
    )

    case = relationship("Case", back_populates="case_to_clusters")
    cluster = relationship("Cluster", back_populates="case_to_clusters")
