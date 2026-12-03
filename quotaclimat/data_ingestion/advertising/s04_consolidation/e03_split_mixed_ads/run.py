"""Split of the mixed ads: ads whose occurrences are several different spots (detection matching another spot),
or whose saved video is another spot than its broadcasts.

For each ad broadcast in the window on at least MIN_PERIODS periods (channel x week), the most broadcast first:
1. representatives of each period (REPRESENTATIVE_SHARE of its occurrences, at most MAX_REPRESENTATIVES, the ones
   that already have a mosaic first);
2. their mosaic (made from the mediatree archives when missing) and transcript (read from the Mediatree transcripts of
   the main pipeline), saved in advertising.ad_screenshot;
3. groups of representatives showing the same spot (similarity.py), group of each period;
4. with SPLIT_APPLY=true, the occurrences of the ad go to new ads (one per group, one per occurrence of a period
   without majority), each with its video and fingerprints, and the old ad is soft deleted (apply.py).
A CSV report is uploaded to the advertising bucket. See README.md.

Run: poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.run
"""

import asyncio
import logging
import os
import time
from datetime import UTC, datetime

from sqlalchemy.orm import Session

from postgres.database_connection import get_db_session
from postgres.schemas.advertising.models import Ad
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    apply as split_apply,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads import (
    features as split_features,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.mediatree_transcripts import (
    MediatreeTranscripts,
    sources_from_env,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.report import (
    Report,
    upload,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.selection import (
    Candidate,
    Occurrence,
    Selection,
    Window,
    by_period,
    candidates,
    candidates_by_period,
    nb_live_occurrences,
    occurrences_of,
    screenshots_of,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_mixed_ads.similarity import (
    PERIOD_GROUP,
    PERIOD_SPLIT,
    PERIOD_UNVERIFIED,
    AdDecision,
    Representative,
    Thresholds,
    decide_ad,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.run import (
    BUCKET_NAME,
    screenshot_public_url,
    upsert_results,
)
from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import (
    get_s3_filesystem,
)
from quotaclimat.utils.logger import getLogger

logger = logging.getLogger(__name__)

# Rounds of representatives: the second one replaces the representatives that could not be read
ROUNDS = 2


def _env_bool(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    return default if not value else value.strip().lower() in ("1", "true", "yes")


def _env_float(name: str, default: float) -> float:
    value = os.environ.get(name)
    return float(value) if value else default


def _env_int(name: str, default: int | None) -> int | None:
    value = os.environ.get(name)
    return int(value) if value else default


def _env_date(name: str, default: str | None) -> datetime | None:
    value = os.environ.get(name, default)
    return datetime.fromisoformat(value) if value else None


class Config:
    def __init__(self):
        self.selection = Selection(
            window=Window(
                start=_env_date("SPLIT_START_DATE", "2026-01-01"),
                end=_env_date("SPLIT_END_DATE", None),
            ),
            ad_ids=[
                a.strip() for a in os.environ.get("AD_IDS", "").split(",") if a.strip()
            ],
            min_periods=_env_int("MIN_PERIODS", 2),
            max_ads=_env_int("MAX_ADS", 100) or None,
        )
        self.share = _env_float("REPRESENTATIVE_SHARE", 0.10)
        self.max_representatives = _env_int("MAX_REPRESENTATIVES", 5)
        self.thresholds = Thresholds(
            mosaic_same_min=_env_float("MOSAIC_SAME_MIN", Thresholds.mosaic_same_min),
            transcript_same_min=_env_float(
                "TRANSCRIPT_SAME_MIN", Thresholds.transcript_same_min
            ),
            majority_min_share=_env_float(
                "MAJORITY_MIN_SHARE", Thresholds.majority_min_share
            ),
        )
        self.transcripts = _env_bool("TRANSCRIPTS", True)
        self.transcript_sources = sources_from_env()
        self.check_ad_video = _env_bool("CHECK_AD_VIDEO", True)
        self.apply = _env_bool("SPLIT_APPLY", False)
        # 0: no limit
        self.max_new_ads_per_ad = _env_int("MAX_NEW_ADS_PER_AD", 50)
        self.concurrency = _env_int("EXTRACT_CONCURRENCY", 4)
        self.max_run_duration_min = _env_int("MAX_RUN_DURATION_MIN", 300)
        self.report_prefix = os.environ.get("REPORT_PREFIX", "split_mixed_ads")
        self.report_dir = os.environ.get("REPORT_DIR", "./split_mixed_ads_reports")

    def as_dict(self) -> dict:
        return {
            "SPLIT_APPLY": self.apply,
            "SPLIT_START_DATE": self.selection.window.start,
            "SPLIT_END_DATE": self.selection.window.end,
            "AD_IDS": ",".join(self.selection.ad_ids),
            "MIN_PERIODS": self.selection.min_periods,
            "MAX_ADS": self.selection.max_ads,
            "REPRESENTATIVE_SHARE": self.share,
            "MAX_REPRESENTATIVES": self.max_representatives,
            **{k.upper(): v for k, v in self.thresholds.as_dict().items()},
            "TRANSCRIPTS": self.transcripts,
            "TRANSCRIPT_BUCKETS": ",".join(
                f"{t.bucket}/{t.prefix}".rstrip("/") for t in self.transcript_sources
            ),
            "CHECK_AD_VIDEO": self.check_ad_video,
            "MAX_NEW_ADS_PER_AD": self.max_new_ads_per_ad,
        }


class Analysis:
    """Representatives and decision of one ad."""

    def __init__(self, ad: Ad, candidate: Candidate, occurrences: list[Occurrence]):
        self.ad = ad
        self.candidate = candidate
        self.periods = by_period(occurrences)
        self.representatives: list[Representative] = []
        self.taken: dict[str, Occurrence] = {}
        self.mosaic_urls: dict[str, str] = {}
        self.decision: AdDecision | None = None
        self.ad_mosaic_url: str | None = None


async def choose_and_read_representatives(
    session: Session, fs, analysis: Analysis, config: Config, transcripts_reader
) -> None:
    """Representatives of each period, with their mosaic and transcript. A representative that can't be read
    (archives gone, black mosaic and no transcript) is replaced by the next candidate of its period (one round)."""
    all_ids = [o.id for occurrences in analysis.periods.values() for o in occurrences]
    rows = screenshots_of(session, "occurrence", all_ids)
    has_mosaic = {i for i, r in rows.items() if r.status == "done"}
    # archives already known to be gone (and no mosaic): not taken
    dead = {i for i, r in rows.items() if r.status == "missing_source"}
    plan = candidates_by_period(
        {
            p: [o for o in occs if o.id not in dead]
            for p, occs in analysis.periods.items()
        },
        has_mosaic,
        config.share,
        config.max_representatives,
    )
    next_index = {period: 0 for period in plan}
    usable = {period: 0 for period in plan}
    transcripts = {i: r.transcript for i, r in rows.items() if r.transcript is not None}

    for _ in range(ROUNDS):
        batch: list[Occurrence] = []
        for period, (wanted, ordered) in plan.items():
            missing = wanted - usable[period]
            taken = ordered[next_index[period] : next_index[period] + max(missing, 0)]
            next_index[period] += len(taken)
            batch += taken
        if not batch:
            break
        need_mosaic = {o.id for o in batch if o.id not in has_mosaic}
        need_transcript = (
            {o.id for o in batch if o.id not in transcripts}
            if config.transcripts
            else set()
        )
        extracted = await split_features.extract(
            fs,
            batch,
            need_mosaic,
            need_transcript,
            transcripts_reader,
            config.concurrency,
        )
        split_features.save_extracted(session, extracted)
        new_rows = {s.target_id: s for s in extracted.screenshots}
        transcripts.update({i: t for i, (t, _) in extracted.transcripts.items()})
        for occurrence in batch:
            row = new_rows.get(occurrence.id) or rows.get(occurrence.id)
            if row is not None and row.status == "done":
                analysis.mosaic_urls[
                    occurrence.id
                ] = row.image_url or screenshot_public_url("occurrence", occurrence.id)
            representative = Representative(
                occurrence.id,
                occurrence.period,
                await split_features.features_of(
                    fs, row, transcripts.get(occurrence.id)
                ),
            )
            analysis.representatives.append(representative)
            analysis.taken[occurrence.id] = occurrence
            if representative.features.is_usable(config.thresholds):
                usable[occurrence.period] += 1


async def analyse(
    session: Session, fs, candidate: Candidate, config: Config, transcripts_reader
) -> Analysis:
    ad = session.get(Ad, candidate.ad_id)
    analysis = Analysis(
        ad, candidate, occurrences_of(session, ad, config.selection.window)
    )
    await choose_and_read_representatives(
        session, fs, analysis, config, transcripts_reader
    )
    ad_row = screenshots_of(session, "ad", [ad.id]).get(ad.id)
    if ad_row is not None and ad_row.status == "done":
        analysis.ad_mosaic_url = ad_row.image_url
    ad_features = await split_features.features_of(fs, ad_row, ad.transcript)
    analysis.decision = decide_ad(
        list(analysis.periods),
        {p: len(o) for p, o in analysis.periods.items()},
        analysis.representatives,
        ad_features if ad_features.is_usable(config.thresholds) else None,
        config.thresholds,
        config.check_ad_video,
    )
    return analysis


def _iso(d: datetime | None) -> str:
    return d.isoformat() if d else ""


def report_analysis(report: Report, analysis: Analysis, config: Config) -> dict:
    ad, decision = analysis.ad, analysis.decision
    kinds = [d.kind for d in decision.periods.values()]
    for representative in analysis.representatives:
        occurrence = analysis.taken[representative.occurrence_id]
        period_decision = decision.periods[representative.period]
        reference = representative.to_reference
        report.representatives.append(
            {
                "ad_id": ad.id,
                "chaine": representative.period[0],
                "semaine": representative.period[1],
                "occurrence_id": occurrence.id,
                "date_utc": _iso(occurrence.occurrence_date),
                "mosaique": analysis.mosaic_urls.get(occurrence.id),
                "transcript": representative.features.transcript,
                "lisible": representative.features.is_usable(config.thresholds),
                "groupe": representative.group,
                "decision_periode": period_decision.kind,
                "groupe_periode": period_decision.group,
                "repartition_periode": " ".join(
                    f"{g}:{n}" for g, n in sorted(period_decision.counts.items())
                ),
                "sim_mosaique_reference": reference.mosaic if reference else None,
                "sim_transcript_reference": reference.transcript if reference else None,
            }
        )
    row = {
        "ad_id": ad.id,
        "marque": ad.predicted_brand,
        "secteur": ad.predicted_sector,
        "statut_classification": ad.prediction_status,
        "type_fragment": ad.fragment_type,
        "duree_sec": ad.duration_sec,
        "nb_occurrences": analysis.candidate.nb_occurrences,
        "nb_periodes": len(analysis.periods),
        "impact_sec": analysis.candidate.impact_sec,
        "nb_representants": len(analysis.representatives),
        "nb_representants_lisibles": sum(
            r.group is not None for r in analysis.representatives
        ),
        "nb_groupes": len(decision.groups),
        "nb_periodes_groupe": kinds.count(PERIOD_GROUP),
        "nb_periodes_partagees": kinds.count(PERIOD_SPLIT),
        "nb_periodes_non_verifiees": kinds.count(PERIOD_UNVERIFIED),
        "video_pub_meme_spot": decision.video.same if decision.video else None,
        "sim_mosaique_video_pub": decision.video.mosaic if decision.video else None,
        "sim_transcript_video_pub": decision.video.transcript
        if decision.video
        else None,
        "decision": decision.decision,
        "action": "aucune",
        "mosaique_pub": analysis.ad_mosaic_url,
    }
    report.ads.append(row)
    return row


async def split(
    session: Session, fs, analysis: Analysis, config: Config, report: Report, row: dict
) -> None:
    """Plan of the split of a mixed ad; with SPLIT_APPLY, exports the new ads and applies it."""
    ad = analysis.ad
    plan = split_apply.build_plan(
        ad.id, analysis.periods, analysis.decision, analysis.representatives
    )
    row["nb_nouvelles_pubs"] = len(plan.new_ads)
    if config.max_new_ads_per_ad and len(plan.new_ads) > config.max_new_ads_per_ad:
        row["action"] = "ignoree"
        row["message"] = (
            f"{len(plan.new_ads)} nouvelles pubs prévues, plus que MAX_NEW_ADS_PER_AD "
            f"({config.max_new_ads_per_ad}) : à vérifier à la main"
        )
        return

    exports = {}
    for new_ad in plan.new_ads:
        exports[new_ad.id] = await split_apply.export_new_ad(
            fs, new_ad, ad.duration_sec, dry_run=not config.apply
        )

    applied = None
    if config.apply:
        try:
            applied = split_apply.apply_plan(session, plan, exports, report.run_id)
            if applied.error:
                session.rollback()
            else:
                # the mosaics of the new ads in the same transaction: a stopped job leaves all or nothing
                upsert_results(
                    session,
                    [
                        e.screenshot
                        for e in exports.values()
                        if e is not None and e.screenshot
                    ],
                )
                session.commit()
        except Exception as e:
            session.rollback()
            logger.exception(f"Split of the ad {ad.id} failed")
            applied = split_apply.Applied(error=repr(e)[:500])

    moved = {}
    for new_ad in plan.new_ads:
        export = exports.get(new_ad.id)
        if applied is None:
            status = "simulation" if export is not None else "pas_de_video"
        elif applied.error:
            status = "erreur"
        else:
            status = "creee" if new_ad.id in applied.moved else "pas_de_video"
        for old_id, new_id in (
            applied.moved.get(new_ad.id, {}) if applied else {}
        ).items():
            moved[old_id] = (new_ad.id, new_id)
        report.new_ads.append(
            {
                "ancienne_pub": ad.id,
                "nouvelle_pub": new_ad.id,
                "type": new_ad.kind,
                "groupe": new_ad.group,
                "nb_occurrences": len(new_ad.occurrences),
                "video_depuis_occurrence": export.occurrence.id if export else None,
                "video_depuis_chaine": export.occurrence.channel_name
                if export
                else None,
                "video_depuis_date_utc": _iso(export.occurrence.occurrence_date)
                if export
                else None,
                "nb_empreintes": export.nb_fingerprints
                if export and export.chunks
                else None,
                "mosaique": export.screenshot.image_url
                if export and export.screenshot
                else None,
                "statut": status,
            }
        )

    planned = {o.id: new_ad.id for new_ad in plan.new_ads for o in new_ad.occurrences}
    left = applied.left if applied else plan.left
    for period, occurrences in analysis.periods.items():
        for occurrence in occurrences:
            if occurrence.id in moved:
                new_ad_id, new_occurrence_id = moved[occurrence.id]
                status = "deplacee"
            else:
                new_ad_id, new_occurrence_id = planned.get(occurrence.id), None
                status = left.get(occurrence.id) or (
                    "simulation"
                    if applied is None
                    else (applied.error and "erreur") or "restee"
                )
            report.occurrences.append(
                {
                    "ancienne_pub": ad.id,
                    "occurrence_id": occurrence.id,
                    "chaine": period[0],
                    "semaine": period[1],
                    "date_utc": _iso(occurrence.occurrence_date),
                    "nouvelle_pub": new_ad_id,
                    "nouvelle_occurrence_id": new_occurrence_id,
                    "statut": status,
                }
            )

    if applied is None:
        row["action"] = "simulation"
        row["nb_occurrences_restees"] = len(plan.left)
    elif applied.error:
        row["action"] = "erreur"
        row["message"] = applied.error
    else:
        row["action"] = "appliquee" if applied.old_ad_deleted else "aucune_video"
        row["nb_occurrences_deplacees"] = sum(len(m) for m in applied.moved.values())
        # every live occurrence left on the old ad: the window's ones, and the ones out of the window
        row["nb_occurrences_restees"] = nb_live_occurrences(session, ad.id)


async def run(config: Config) -> Report:
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + (
        "_apply" if config.apply else "_analyse"
    )
    report = Report(run_id, parameters=config.as_dict())
    report_dir = os.path.join(config.report_dir, run_id)
    if config.selection.ad_ids:
        # the given ads, even with fewer periods
        config.selection.min_periods = 1
    if not config.transcripts:
        logger.warning("No transcript (TRANSCRIPTS=false): mosaics only")
    transcripts_reader = (
        MediatreeTranscripts(config.transcript_sources) if config.transcripts else None
    )
    fs = get_s3_filesystem()
    started = time.monotonic()
    try:
        with get_db_session() as session:
            ads = candidates(session, config.selection)
            logger.info(
                f"Split of the mixed ads, run {run_id}: {len(ads)} ad(s) to check, "
                f"apply={config.apply}, transcripts={config.transcripts}"
            )
            for index, candidate in enumerate(ads, 1):
                if (
                    config.max_run_duration_min
                    and time.monotonic() - started > config.max_run_duration_min * 60
                ):
                    logger.warning(
                        f"MAX_RUN_DURATION_MIN reached: {len(ads) - index + 1} ad(s) left"
                    )
                    break
                try:
                    analysis = await analyse(
                        session, fs, candidate, config, transcripts_reader
                    )
                    row = report_analysis(report, analysis, config)
                    if analysis.decision.to_split:
                        await split(session, fs, analysis, config, report, row)
                except Exception as e:
                    session.rollback()
                    logger.exception(f"Ad {candidate.ad_id} failed")
                    report.ads.append(
                        {
                            "ad_id": candidate.ad_id,
                            "action": "erreur",
                            "message": repr(e)[:500],
                        }
                    )
                logger.info(
                    f"[{index}/{len(ads)}] {candidate.ad_id}: "
                    f"{report.ads[-1].get('decision')} -> {report.ads[-1].get('action')}"
                )
                # after each ad: a job killed by its timeout still leaves a report in the bucket
                await _save_report(fs, report, report_dir, config, run_id)
    finally:
        folder = await _save_report(fs, report, report_dir, config, run_id)
        if folder:
            logger.info(f"Report uploaded to s3://{folder}/")
        else:
            logger.warning(
                f"ADVERTISING_BUCKET_NAME unset: report only in {report_dir}"
            )
    return report


async def _save_report(
    fs, report: Report, report_dir: str, config: Config, run_id: str
) -> str | None:
    paths = report.write(report_dir)
    if not BUCKET_NAME:
        return None
    try:
        return await upload(fs, paths, BUCKET_NAME, config.report_prefix, run_id)
    except Exception:
        logger.exception("Upload of the report failed")
        return None


if __name__ == "__main__":
    getLogger()
    asyncio.run(run(Config()))
