from sqlalchemy import (
    ARRAY,
    JSON,
    Column,
    DateTime,
    Double,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import relationship

from postgres.schemas.advertising.base import AdvertisingBase
from quotaclimat.data_ingestion.advertising.tools.fingerprint_tools.fingerprint import (
    Fingerprint,
)


class Ad(AdvertisingBase):
    __tablename__ = "ad"
    __table_args__ = (Index("ix_ad_first_detection_date", "first_detection_date"),)
    id = Column(Text, primary_key=True)
    first_detection_date = Column(DateTime(), nullable=False)
    duration_sec = Column(Double, nullable=False)

    # Format: list of audio descriptions of the Ad. Each item of this list describe an audio (list of chunk) of the Ad.
    # Each description is a dict containing the "hash" describing the extraction of the fingerprints, and a list of audio "fingerprints" (list of dict).
    # [
    #     {
    #         "hash": chunk_hash,
    #         "fingerprints": [c.fingerprint.to_dict() for c in canonical_chunks],
    #     }
    # ]
    chunks = Column(JSON, nullable=False)

    fragment_type = Column(String, nullable=False)  # "advertising" or "jingle" ...
    transcript = Column(Text, nullable=True)
    ocr_transcript = Column(Text, nullable=True)
    prediction = Column(JSON, nullable=True)
    prediction_status = Column(String, nullable=True)
    prediction_confidence = Column(Double, nullable=True)
    predicted_sector = Column(String, nullable=True)
    predicted_product_category = Column(String, nullable=True)

    predicted_brand = Column(String, nullable=True)
    prediction_method = Column(String, nullable=True)

    # A soft deleted ad is kept for its history but left out of every step: the detection no longer matches its
    # fingerprints, the exportation, classification, screenshots and duplicate search skip it. Set by a manual
    # fusion (s04_consolidation/e02_manual_corrections), with the ad that took its occurrences.
    deleted_at = Column(DateTime(), nullable=True)
    replaced_by_ad_id = Column(Text, nullable=True)

    # Export of the ad's media (ads/<ad_id>/raw.mp3 and raw.mp4 in the advertising bucket), written by the
    # exportation (s02_exportation) so that its next runs read in the database which ads are left to export
    # instead of checking every ad in the bucket. NULL: not known yet, the exportation checks the bucket.
    # {
    #     "exported_at": "2026-11-24T09:12:03+00:00",  # upload of raw.mp4 (its LastModified when found in the bucket)
    #     "mp4_bytes": 1234567,  # size of raw.mp4
    #     "margin_sec": 0.1,  # margin of the video before and after the ad
    #     "method": "mediatree_cut" or "merged_rebuild",  # absent when found in the bucket: not known
    # }
    # Export failed for good (a mediatree part not downloaded), the ad is no longer selected:
    # {"status": "failed", "failed_at": ..., "error": ..., "missing_parts": [{"start": ..., "error": ...}]}
    # Set it back to NULL to have the ad checked (and exported if missing) again.
    media_export = Column(JSONB(none_as_null=True), nullable=True)

    def attributes(self):
        return {
            "id": self.id,
            "first_detection_date": self.first_detection_date,
            "duration_sec": self.duration_sec,
            "chunks": self.chunks,
            "fragment_type": self.fragment_type,
        }

    @classmethod
    def generate_chunk_dict(
        cls, fingerprint_hash: str, fingerprints: list[Fingerprint]
    ):
        return {
            "hash": fingerprint_hash,
            "fingerprints": [f.to_dict() for f in fingerprints],
        }


class Ad_Occurrence(AdvertisingBase):
    __tablename__ = "ad_occurrence"
    __table_args__ = (
        Index("ix_ad_occurrence_ad_id", "ad_id"),
        Index("ix_ad_occurrence_occurrence_date", "occurrence_date"),
    )
    id = Column(Text, primary_key=True)
    deleted_at = Column(DateTime(), nullable=True)

    occurrence_date = Column(DateTime(), nullable=False)
    channel_name = Column(String, nullable=False)

    ad_id = Column(Text, ForeignKey("ad.id"), nullable=True)
    ad = relationship("Ad", foreign_keys=[ad_id])

    def attributes(self):
        return {
            "id": self.id,
            "occurrence_date": self.occurrence_date,
            "channel_name": self.channel_name,
            "ad_id": self.ad_id,
            "deleted_at": self.deleted_at,
        }


class Ad_Merge(AdvertisingBase):
    """Journal of the ads built by merging several ads (pieces of one ad split by the detection).

    One row per merged ad: the merge rule, kept when the detection reprocesses a window (it deletes
    the occurrences of the window). See tools/ad_merge.py.
    """

    __tablename__ = "ad_merge"
    merged_ad_id = Column(Text, primary_key=True)
    # ids of the merged ads, in broadcast order
    source_ad_ids = Column(ARRAY(Text), nullable=False)
    # what created the merge, e.g. "auto_split_pieces" or "manual"
    method = Column(String, nullable=False)
    # "active" or "reverted"
    status = Column(String, nullable=False)
    # free context: thresholds, number of occurrences, comment...
    details = Column(JSON, nullable=True)
    created_at = Column(DateTime(), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(), nullable=False, server_default=func.now())


class Ad_Merge_Occurrence(AdvertisingBase):
    """Journal of the occurrences replaced by an occurrence of a merged ad.

    One row per (merged occurrence, source occurrence). Deleted with these occurrences (a reprocessing
    of the detection deletes the occurrences of its window): the merge is redone on the new ones.
    """

    __tablename__ = "ad_merge_occurrence"
    __table_args__ = (
        Index("ix_ad_merge_occurrence_merged_ad_id", "merged_ad_id"),
        Index("ix_ad_merge_occurrence_source_occurrence_id", "source_occurrence_id"),
    )
    merged_occurrence_id = Column(
        Text,
        ForeignKey("ad_occurrence.id", ondelete="CASCADE"),
        primary_key=True,
    )
    source_occurrence_id = Column(
        Text,
        ForeignKey("ad_occurrence.id", ondelete="CASCADE"),
        primary_key=True,
    )
    merged_ad_id = Column(Text, nullable=False)
    source_ad_id = Column(Text, nullable=True)
    # "piece": a part of the merged ad, "absorbed": a short segment between two pieces
    role = Column(String, nullable=False)
    # position of the source occurrence in the merged occurrence, in broadcast order
    position = Column(Integer, nullable=False)
    created_at = Column(DateTime(), nullable=False, server_default=func.now())
    reverted_at = Column(DateTime(), nullable=True)


class Occurrence_Transcript(AdvertisingBase):
    """What Mediatree's speech-to-text heard during a broadcast: the words of the Mediatree transcripts saved by the
    main pipeline (mediatree bucket, parquet per channel and Paris day) between its start and its end, with a margin.

    One row per broadcast (channel, start, duration), not per occurrence: an occurrence moved to another ad gets a
    new id (manual corrections, splits, merges, reprocessed detection) but stays the same broadcast, so its row is
    found again. The duration is the one of its ad, in milliseconds (round(duration_sec * 1000), computed in SQL):
    an occurrence moved to an ad of another duration is extracted again. Written by
    s04_consolidation/e03_split_ad_occs_by_transcript (see its README).
    """

    __tablename__ = "occurrence_transcript"
    channel_name = Column(String, primary_key=True)
    # start of the broadcast, naive UTC, as advertising.ad_occurrence.occurrence_date
    occurrence_date = Column(DateTime(), primary_key=True)
    duration_ms = Column(Integer, primary_key=True)
    # words heard between start - margin and end + margin, in order, as Mediatree wrote them. NULL when not covered
    transcript = Column(Text, nullable=True)
    nb_words = Column(Integer, nullable=False, default=0)
    margin_ms = Column(Integer, nullable=False)
    # "ok" (words heard), "empty" (transcribed, nothing heard: music, silence) or "not_covered" (no Mediatree
    # transcript of the whole broadcast: out of the program grid and its 5-minutes margins, or not imported)
    status = Column(String, nullable=False)
    created_at = Column(DateTime(), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(), nullable=False, server_default=func.now())


class Ad_Screenshot(AdvertisingBase):
    """Screenshots of an ad or of an occurrence, to check visually that the occurrences of an ad
    are the same ad and that its metadata (brand, sector) match what is shown.

    One row per ad or occurrence: one mosaic image of a few frames taken at the same relative
    positions in the ad, so the mosaic of an occurrence compares tile by tile with its ad's.
    See s05_enrichment/e02_screenshots/README.md.
    """

    __tablename__ = "ad_screenshot"
    __table_args__ = (Index("ix_ad_screenshot_ad_id", "ad_id"),)
    # "ad" or "occurrence"
    target_type = Column(String, primary_key=True)
    # advertising.ad.id or advertising.ad_occurrence.id
    target_id = Column(Text, primary_key=True)
    ad_id = Column(Text, nullable=False)
    # "done", "missing_source" (no video to take the frames from) or "error"
    status = Column(String, nullable=False)
    # "ad_export" (ads/<ad_id>/raw.mp4) or "mediatree_archive" (2-minutes archives of mediatree)
    source = Column(String, nullable=True)
    image_url = Column(Text, nullable=True)
    # offsets of the frames from the start of the ad, in seconds (same for an ad and its occurrences)
    frame_offsets_sec = Column(ARRAY(Double), nullable=True)
    nb_frames = Column(Integer, nullable=True)
    # free context: missing archives, error message...
    details = Column(JSON, nullable=True)
    created_at = Column(DateTime(), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(), nullable=False, server_default=func.now())
