"""Ads whose broadcasts do not all say the same thing, told apart by the Mediatree transcripts of the broadcasts.

1. Extraction (STEPS contains "extract"): the transcript of every live broadcast of the window whose transcript is
   missing (or was extracted with another margin) is read from the Mediatree transcripts of the mediatree bucket
   and stored in advertising.occurrence_transcript (transcripts.py).
2. Analysis (STEPS contains "analyse"): for each ad with at least MIN_OCCURRENCES broadcasts in the window, the most
   broadcast first, every pair of its transcripts is scored, the transcripts are grouped, the groups compared with
   the speech-to-text of the ad's video, and the ad gets a decision (similarity.py). Nothing is changed: a CSV
   report is uploaded to the advertising bucket. See README.md.

Run: poetry run python -m quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.run
"""

import json
import logging
import os
import time
from collections import Counter
from datetime import UTC, datetime

from postgres.database_connection import connect_to_db, get_db_session
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import \
    similarity as S
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript import \
    transcripts as T
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.report import (
    Report, short, upload)
from quotaclimat.data_ingestion.advertising.s04_consolidation.e03_split_ad_occs_by_transcript.selection import (
    AdInfo, Broadcast, Candidate, Selection, Window, ads_info, broadcasts_of,
    candidates)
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
        if _env_bool("SPLIT_APPLY", False):
            raise ValueError(
                "SPLIT_APPLY: the split is not written yet, this job only reports (README.md)"
            )
        self.steps = {
            s.strip()
            for s in (os.environ.get("STEPS") or "extract,analyse").split(",")
            if s.strip()
        }
        unknown = self.steps - {"extract", "analyse"}
        if unknown:
            raise ValueError(
                f"STEPS: unknown {sorted(unknown)}, extract and/or analyse expected"
            )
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
            min_group_words=_env_int("MIN_GROUP_WORDS", d.min_group_words),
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
) -> None:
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
                "texte": short(broadcast.transcript),
            }
        )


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
        report_ad(report, candidate, ad, broadcasts, analysis)
        decisions[analysis.decision] += 1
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
    from quotaclimat.data_ingestion.advertising.tools.mediatree.bucket_mediatree import \
        get_s3_filesystem

    return upload(
        get_s3_filesystem(), paths, config.bucket, config.report_prefix, report.run_id
    )


def run(config: Config, engine=None) -> dict:
    started = time.monotonic()
    engine = engine or connect_to_db()
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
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
        result["decisions"] = dict(decisions)
        result["rapport"] = _save_report(report, config)
        logger.info(f"Report: {result['rapport']}")
    return result


if __name__ == "__main__":
    getLogger()
    outcome = run(Config())
    # shown on the run page of the Windmill flow (f/shared/docker_run)
    print("::windmill-result::" + json.dumps(outcome, ensure_ascii=False, default=str))
