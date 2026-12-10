"""Ads whose broadcasts do not all say the same thing, told apart by the Mediatree transcripts of the broadcasts.

1. Extraction (STEPS contains "extract"): the transcript of every live broadcast of the window whose transcript is
   missing (or was extracted with another margin) is read from the Mediatree transcripts of the mediatree bucket
   and stored in advertising.occurrence_transcript (transcripts.py).
2. Analysis (STEPS contains "analyse"): for each ad with at least MIN_OCCURRENCES broadcasts in the window, the most
   broadcast first, every pair of its transcripts is scored, the transcripts are grouped, the groups compared with
   the speech-to-text of the ad's video, and the ad gets a decision (similarity.py). A CSV report is uploaded to
   the advertising bucket.
3. Split (STEPS contains "split", which implies the analysis): each ad decided melangee or video_incoherente gets
   a plan (split.py): the group of its video stays on it, every other confirmed group goes to a new ad, with a
   video cut from one of its broadcasts and its fingerprints. Without SPLIT_APPLY=true, only simulated (which
   broadcast the video would be cut from); with it, written, one transaction per ad. See README.md.

Run: poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.run
"""

import json
import logging
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime

from postgres.database_connection import connect_to_db, get_db_session
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    similarity as S,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    split as P,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import (
    transcripts as T,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.report import (
    Report,
    short,
    upload,
)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.selection import (
    AdInfo,
    Broadcast,
    Candidate,
    Selection,
    Window,
    ads_info,
    broadcasts_of,
    candidates,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e02_screenshots.run import (
    upsert_results,
)
from quotaclimat.data_ingestion.advertising.tools.ad_split_export import export_new_ad
from quotaclimat.utils.logger import getLogger

logger = logging.getLogger(__name__)

# Order of the decisions in the report: what to check first
# Shorter ads are left out: the margin of their texts weighs too much (the words of the neighbours)
DEFAULT_MIN_DURATION_SEC = 8.0
DECISION_ORDER = [
    S.MIXED,
    S.VIDEO_MISMATCH,
    S.HETEROGENEOUS,
    S.COHERENT,
    S.NOT_VERIFIABLE,
]
# Unconfirmed groups written in groupes.csv for an ad, the biggest first
MAX_UNCONFIRMED_GROUPS = 20
STEPS = {"extract", "analyse", "split"}

# What the split did to an ad (pubs.csv, action)
SPLIT_DONE = "decoupee"
SPLIT_SIMULATED = "simulation"
SPLIT_NO_VIDEO = "aucune_video"  # no new ad could get a video: nothing changed
SPLIT_SKIPPED = "ignoree"  # more new ads than MAX_NEW_ADS_PER_AD: to check by hand
SPLIT_ERROR = "erreur"
# What the split did to a broadcast (occurrences.csv, action), besides the reasons it stays (split.py)
OCC_MOVED = "deplacee"
OCC_TO_MOVE = "a_deplacer"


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
        self.steps = {
            s.strip()
            for s in (os.environ.get("STEPS") or "extract,analyse").split(",")
            if s.strip()
        }
        unknown = self.steps - STEPS
        if unknown:
            raise ValueError(
                f"STEPS: unknown {sorted(unknown)}, among {sorted(STEPS)} expected"
            )
        if "split" in self.steps:
            # the split acts on the decisions of the analysis
            self.steps.add("analyse")
        self.apply = _env_bool("SPLIT_APPLY", False)
        if self.apply and "split" not in self.steps:
            raise ValueError("SPLIT_APPLY=true needs the step split in STEPS")
        self.max_new_ads_per_ad = _env_int("MAX_NEW_ADS_PER_AD", 5)
        self.selection = Selection(
            window=Window(
                start=_env_date("SPLIT_START_DATE", "2026-01-01"),
                end=_env_date("SPLIT_END_DATE", None),
            ),
            ad_ids=[
                a.strip() for a in os.environ.get("AD_IDS", "").split(",") if a.strip()
            ],
            min_occurrences=_env_int("MIN_OCCURRENCES", 3),
            max_ads=_env_int("MAX_ADS", 0) or None,
            min_duration_sec=_env_float("MIN_DURATION_SEC", DEFAULT_MIN_DURATION_SEC)
            or None,
        )
        self.sources = [
            s.strip()
            for s in (os.environ.get("TRANSCRIPT_SOURCES") or T.DEFAULT_SOURCES).split(
                ","
            )
            if s.strip()
        ]
        self.margin_ms = _env_int("TRANSCRIPT_MARGIN_MS", 1000)
        self.retry_not_covered = _env_bool("RETRY_NOT_COVERED", False)
        self.extract_workers = _env_int("EXTRACT_WORKERS", 8)
        d = S.Thresholds()
        self.thresholds = S.Thresholds(
            same_min=_env_float("SAME_MIN", d.same_min),
            video_same_min=_env_float("VIDEO_SAME_MIN", d.video_same_min),
            min_words=_env_int("MIN_WORDS", d.min_words),
            min_group_occurrences=_env_int(
                "MIN_GROUP_OCCURRENCES", d.min_group_occurrences
            ),
            min_confirmed_share=_env_float(
                "MIN_CONFIRMED_SHARE", d.min_confirmed_share
            ),
            majority_min_share=_env_float("MAJORITY_MIN_SHARE", d.majority_min_share),
            min_usable=_env_int("MIN_USABLE", d.min_usable),
            max_cluster_texts=_env_int("MAX_CLUSTER_TEXTS", d.max_cluster_texts),
        )
        self.batch_ads = _env_int("BATCH_ADS", 1000)
        self.max_run_duration_min = _env_int("MAX_RUN_DURATION_MIN", 330)
        self.report_prefix = os.environ.get(
            "REPORT_PREFIX", "split_ad_occs_by_transcript"
        )
        self.report_dir = os.environ.get(
            "REPORT_DIR", "./split_ad_occs_by_transcript_reports"
        )
        self.bucket = os.environ.get("ADVERTISING_BUCKET_NAME")

    def as_dict(self) -> dict:
        s = self.selection
        return {
            "steps": ",".join(sorted(self.steps)),
            "start": s.window.start.isoformat() if s.window.start else "",
            "end": s.window.end.isoformat() if s.window.end else "",
            "ad_ids": ",".join(s.ad_ids),
            "min_occurrences": s.min_occurrences,
            "max_ads": s.max_ads or 0,
            "min_duration_sec": s.min_duration_sec or 0,
            "sources": ",".join(self.sources),
            "margin_ms": self.margin_ms,
            "retry_not_covered": self.retry_not_covered,
            "apply": self.apply,
            "max_new_ads_per_ad": self.max_new_ads_per_ad,
            **self.thresholds.as_dict(),
        }


def _iso(d: datetime | None) -> str:
    return d.isoformat(timespec="seconds") if d else ""


def report_ad(
    report: Report,
    candidate: Candidate,
    ad: AdInfo,
    broadcasts: list[Broadcast],
    analysis: S.AdAnalysis,
    outcome: "SplitOutcome | None" = None,
) -> None:
    outcome = outcome or SplitOutcome()
    confirmed = analysis.confirmed_groups
    main = analysis.main_group
    second = confirmed[1] if len(confirmed) > 1 else None
    nb_isolated = sum(1 for o in analysis.occurrences if o.status == S.ISOLATED)
    repartition = "|".join(f"{g.label}:{g.nb_occurrences}" for g in confirmed)
    if nb_isolated:
        repartition += ("|" if repartition else "") + f"isolees:{nb_isolated}"
    out_of_main = sum(
        1
        for o in analysis.occurrences
        if o.status in (S.IN_GROUP, S.ISOLATED, S.PERIOD_MAJORITY)
        and (main is None or o.group != main.label)
    )
    report.ads.append(
        {
            "ad_id": ad.id,
            "decision": analysis.decision,
            "marque": ad.predicted_brand,
            "secteur": ad.predicted_sector,
            "statut_classification": ad.prediction_status,
            "type_fragment": ad.fragment_type,
            "duree_sec": ad.duration_sec,
            "nb_occurrences": len(broadcasts),
            "impact_sec": candidate.impact_sec,
            "nb_occurrences_avec_texte": analysis.nb_usable,
            "nb_occurrences_non_couvertes": sum(
                1 for b in broadcasts if b.status in (None, T.STATUS_NOT_COVERED)
            ),
            "nb_groupes": len(analysis.groups),
            "nb_groupes_confirmes": len(confirmed),
            "part_occurrences_confirmees": analysis.confirmed_share,
            "repartition_groupes": repartition,
            "nb_occurrences_hors_groupe_principal": out_of_main,
            "groupe_video": analysis.video_group,
            "sim_video": analysis.video_score,
            "texte_video": short(ad.transcript),
            "texte_groupe_principal": short(main.representative if main else None),
            "texte_groupe_2": short(second.representative if second else None),
            "action": outcome.action,
            "nb_nouvelles_pubs": outcome.nb_new_ads,
            "message": outcome.message,
        }
    )
    if analysis.decision in (S.COHERENT, S.NOT_VERIFIABLE):
        return

    # groups and broadcasts of the ads to check
    members: dict[str, list[Broadcast]] = {}
    for broadcast, result in zip(broadcasts, analysis.occurrences):
        if result.group is not None and result.status != S.PERIOD_MAJORITY:
            members.setdefault(result.group, []).append(broadcast)
    unconfirmed = [g for g in analysis.groups if not g.confirmed][
        :MAX_UNCONFIRMED_GROUPS
    ]
    for group in confirmed + unconfirmed:
        group_broadcasts = members.get(group.label, [])
        report.groups.append(
            {
                "ad_id": ad.id,
                "decision": analysis.decision,
                "groupe": group.label,
                "confirme": group.confirmed,
                "nb_occurrences": group.nb_occurrences,
                "nb_chaines": len({b.channel_name for b in group_broadcasts}),
                "premiere_diffusion_utc": _iso(
                    min((b.occurrence_date for b in group_broadcasts), default=None)
                ),
                "derniere_diffusion_utc": _iso(
                    max((b.occurrence_date for b in group_broadcasts), default=None)
                ),
                "sim_interne": group.internal_score,
                "sim_video": group.video_score,
                "est_groupe_video": group.label == analysis.video_group,
                "texte_representatif": short(group.representative),
            }
        )
    for broadcast, result in zip(broadcasts, analysis.occurrences):
        action, new_ad, new_occurrence = outcome.occurrences.get(
            broadcast.id, (None, None, None)
        )
        report.occurrences.append(
            {
                "ad_id": ad.id,
                "decision": analysis.decision,
                "occurrence_id": broadcast.id,
                "chaine": broadcast.channel_name,
                "semaine": broadcast.period[1],
                "date_utc": _iso(broadcast.occurrence_date),
                "statut_texte": broadcast.status or "non_extrait",
                "groupe": result.group,
                "statut": result.status,
                "action": action,
                "nouvelle_pub": new_ad,
                "nouvelle_occurrence": new_occurrence,
                "texte": short(broadcast.transcript),
            }
        )


@dataclass
class SplitOutcome:
    action: str | None = None
    nb_new_ads: int = 0
    message: str | None = None
    # broadcast id -> (action, new ad id, new occurrence id)
    occurrences: dict[str, tuple[str, str | None, str | None]] = field(
        default_factory=dict
    )


def split_ad(
    session,
    report: Report,
    ad: AdInfo,
    broadcasts: list[Broadcast],
    analysis: S.AdAnalysis,
    config: Config,
) -> SplitOutcome | None:
    """Plan of the split of the ad, None when its decision is not one to split. Without SPLIT_APPLY, only finds
    the broadcast each video would be cut from; with it, exports the videos and writes the split (committed)."""
    plan = P.build_plan(ad.id, broadcasts, analysis)
    if plan is None:
        return None
    outcome = SplitOutcome(nb_new_ads=len(plan.new_ads))
    if not plan.new_ads:
        outcome.action = SPLIT_NO_VIDEO
        outcome.message = "aucun groupe avec texte à déplacer"
        return outcome
    if config.max_new_ads_per_ad and len(plan.new_ads) > config.max_new_ads_per_ad:
        outcome.action = SPLIT_SKIPPED
        outcome.message = (
            f"{len(plan.new_ads)} nouvelles pubs prévues, plus que MAX_NEW_ADS_PER_AD "
            f"({config.max_new_ads_per_ad}) : à vérifier à la main"
        )
        return outcome

    exports = {
        new_ad.id: export_new_ad(
            new_ad.id,
            new_ad.video_candidates,
            ad.duration_sec,
            dry_run=not config.apply,
        )
        for new_ad in plan.new_ads
    }

    applied = None
    if config.apply:
        try:
            applied = P.apply_plan(session, plan, exports, report.run_id)
            if applied.error:
                session.rollback()
            else:
                # the mosaics of the new ads in the same transaction: a stopped job leaves all or nothing
                upsert_results(
                    session,
                    [e.screenshot for e in exports.values() if e and e.screenshot],
                )
                session.commit()
        except Exception as e:
            session.rollback()
            logger.exception(f"Split of the ad {ad.id} failed")
            applied = P.Applied(error=repr(e)[:500])

    left = applied.left if applied and not applied.error else plan.left
    for broadcast_id, reason in left.items():
        outcome.occurrences[broadcast_id] = (reason, None, None)
    for new_ad in plan.new_ads:
        export = exports.get(new_ad.id)
        has_video = export is not None and (not config.apply or export.chunks)
        if applied is None:
            status = SPLIT_SIMULATED if has_video else P.LEFT_NO_VIDEO
            for o in new_ad.occurrences:
                outcome.occurrences[o.id] = (
                    (OCC_TO_MOVE, new_ad.id, None)
                    if has_video
                    else (P.LEFT_NO_VIDEO, None, None)
                )
        elif applied.error:
            status = SPLIT_ERROR
        else:
            moved = applied.moved.get(new_ad.id, {})
            status = "creee" if moved else P.LEFT_NO_VIDEO
            for old_id, new_id in moved.items():
                outcome.occurrences[old_id] = (OCC_MOVED, new_ad.id, new_id)
        report.new_ads.append(
            {
                "ancienne_pub": ad.id,
                "decision": analysis.decision,
                "groupe": new_ad.group,
                "nouvelle_pub": new_ad.id,
                "statut": status,
                "nb_occurrences": len(new_ad.occurrences),
                "occurrence_video": export.occurrence.id if export else None,
                "chaine_video": export.occurrence.channel_name if export else None,
                "date_video_utc": _iso(export.occurrence.occurrence_date)
                if export
                else None,
                "nb_empreintes": export.nb_fingerprints if export else None,
                "texte_representatif": short(new_ad.representative),
            }
        )

    if applied is None:
        has_any = any(exports.values())
        outcome.action = SPLIT_SIMULATED if has_any else SPLIT_NO_VIDEO
    elif applied.error:
        outcome.action = SPLIT_ERROR
        outcome.message = applied.error
    else:
        outcome.action = SPLIT_DONE if applied.moved else SPLIT_NO_VIDEO
        outcome.nb_new_ads = len(applied.moved)
    return outcome


def analyse_batch(
    session, report: Report, batch: list[Candidate], config: Config
) -> Counter:
    ids = [c.ad_id for c in batch]
    infos = ads_info(session, ids)
    by_ad = broadcasts_of(session, ids, config.selection.window)
    decisions = Counter()
    for candidate in batch:
        ad = infos.get(candidate.ad_id)
        broadcasts = by_ad.get(candidate.ad_id, [])
        if ad is None or not broadcasts:
            continue
        analysis = S.analyse_ad(
            [b.transcript for b in broadcasts],
            [b.period for b in broadcasts],
            ad.transcript,
            config.thresholds,
        )
        outcome = None
        if "split" in config.steps:
            outcome = split_ad(session, report, ad, broadcasts, analysis, config)
        report_ad(report, candidate, ad, broadcasts, analysis, outcome)
        decisions[analysis.decision] += 1
        if outcome and outcome.action:
            decisions[f"action:{outcome.action}"] += 1
    return decisions


def _save_report(report: Report, config: Config) -> str:
    """Write the report locally and upload it; the folder it is in."""
    directory = os.path.join(config.report_dir, report.run_id)
    rank = {d: i for i, d in enumerate(DECISION_ORDER)}
    report.ads.sort(
        key=lambda r: (rank.get(r["decision"], 99), -(r["impact_sec"] or 0))
    )
    paths = report.write(directory)
    if not config.bucket:
        logger.warning(f"ADVERTISING_BUCKET_NAME unset: report only in {directory}")
        return directory
    from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import (
        get_s3_filesystem,
    )

    return upload(
        get_s3_filesystem(), paths, config.bucket, config.report_prefix, report.run_id
    )


def run(config: Config, engine=None) -> dict:
    started = time.monotonic()
    engine = engine or connect_to_db()
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + (
        "_apply" if config.apply else ""
    )
    report = Report(run_id, parameters=config.as_dict())
    result: dict = {"run_id": run_id, "parametres": config.as_dict()}

    if "extract" in config.steps:
        start, end = config.selection.window.utc_bounds()
        stats = T.run_extraction(
            lambda: get_db_session(engine),
            start,
            end,
            config.margin_ms,
            config.sources,
            retry_not_covered=config.retry_not_covered,
            workers=config.extract_workers,
        )
        result["extraction"] = {
            "nb_diffusions": stats.nb_broadcasts,
            "nb_dossiers_lus": stats.nb_folders_read,
            "statuts": stats.statuses,
        }
        logger.info(f"Extraction done: {result['extraction']}")

    if "analyse" in config.steps:
        with get_db_session(engine) as session:
            ads = candidates(session, config.selection)
            logger.info(f"Analysis of {len(ads)} ad(s)")
            decisions = Counter()
            done = 0
            for i in range(0, len(ads), config.batch_ads):
                if (time.monotonic() - started) / 60 > config.max_run_duration_min:
                    logger.warning(
                        f"MAX_RUN_DURATION_MIN reached: {len(ads) - done} ad(s) left out of the report"
                    )
                    result["interrompu"] = True
                    break
                batch = ads[i : i + config.batch_ads]
                decisions += analyse_batch(session, report, batch, config)
                done += len(batch)
                logger.info(f"{done}/{len(ads)} ad(s) analysed: {dict(decisions)}")
        result["nb_pubs"] = done
        result["decisions"] = {
            k: v for k, v in decisions.items() if not k.startswith("action:")
        }
        if "split" in config.steps:
            result["actions"] = {
                k.removeprefix("action:"): v
                for k, v in decisions.items()
                if k.startswith("action:")
            }
        result["rapport"] = _save_report(report, config)
        logger.info(f"Report: {result['rapport']}")
    return result


if __name__ == "__main__":
    getLogger()
    outcome = run(Config())
    # shown on the run page of the Windmill flow (f/shared/docker_run)
    print("::windmill-result::" + json.dumps(outcome, ensure_ascii=False, default=str))
