import json
import logging
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from functools import partial

from ..tools.fingerprint_tools.compare import FingerprintsCompare
from ..tools.fingerprints import fingerprinter
from ..tools.interactive_tqdm import interactive_tqdm
from .e00_download_audio import (
    DOWNLOAD_BATCH_SIZE,
    delete_audio,
    download_jobs_audio,
    list_audio_jobs,
)
from .e01_check_partition_cover import check_partition_cover
from .e02_split_in_chunks import ChunkCreator, ChunkCreatorJob
from .e03_already_identified_advertising import run_chunk_identification
from .e04_group_chunks import group_chunks
from .e05_classify_fragments import FragmentsClassifier
from .e06_export_classification import (
    clean_pre_existing_detections,
    database_storage_save,
)
from .e07_export_raw_data import Report, TimingCollector, export_chunks_to_s3
from .tools.cache import LocalCache
from .tools.common_objects import Chunk
from .tools.parallel import frozen_gc

logger = logging.getLogger(__name__)


chunk_creator = ChunkCreator(
    fingerprinter=fingerprinter,
    seconds_reserved_for_previous_segment=5,
    margin_extracted_from_next_segment=30,
)
fingerprints_compare = FingerprintsCompare(
    min_matching_pairs=10,
    similarity_threshold=0.05,  # C'est bas, mais les tol ci-dessous font un pré filtre très éfficace déjà
    freq_tol=2,  # ~15.6 Hz per bin tolerance
    dt_tol=1,  # ~64 ms per frame tolerance
    offset_tol=2,  # ~128 ms temporal coherence tolerance
    duration_tol=1.0,  # C'est relativement haut, mais les autres filtres affinent bien. 1 = durée minimum d'un segment, pour que l'absorption ou non d'un micro segment ne soit pas discriminant
    rms_tol=0.1,
    centroid_tol=0.05,
    zcr_tol=0.1,
)


def process_audio(
    job: ChunkCreatorJob,
    cache: LocalCache,
    chunk_creator: ChunkCreator,
) -> bool:
    """Returns True if processing was cached (skipped), False if actually processed."""
    file_name = job.segment.identifier + ".json"

    if cache.exists(file_name):
        return True
    else:
        chunks = chunk_creator.run(job)
        cache.set(file_name, json.dumps([c.to_dict() for c in chunks]))
        return False


async def processor(
    channel: str,
    start_date: datetime,
    end_date: datetime,
    operation_name: str,
    report_folder: str | None,
    annotations: list[dict] = [],
    num_workers: int = 1,
):
    timings = TimingCollector()

    fingerprint_hash = fingerprinter.params_hash()
    chunk_creator_hash = chunk_creator.params_hash()
    logger.info(
        f"Process is run with fingerprint_hash={fingerprint_hash} chunk_creator_hash={chunk_creator_hash}"
    )

    #### List the week's audio segments (downloaded later, batch by batch)

    with timings.measure("audio_listing"):
        week_audio = await list_audio_jobs(channel=channel, start_date=start_date)
        chunks_creator_jobs = week_audio.jobs

    #### Check partition cover

    missing_segments = check_partition_cover(
        segments=[job.segment for job in chunks_creator_jobs],
        start_date=start_date.isoformat(),
        channel=channel,
    )

    #### Audio processing
    # The job's disk cannot hold a whole week of audio: each batch of files is
    # downloaded, split in chunks (kept in the cache), then deleted.

    with timings.measure("audio_download_and_processing"):
        with LocalCache(
            name="chunks", version=f"{fingerprint_hash}_{chunk_creator_hash}"
        ) as chunk_cache:
            progress = interactive_tqdm(
                total=len(chunks_creator_jobs), desc="Processing audio segments"
            )

            worker = partial(
                process_audio, cache=chunk_cache, chunk_creator=chunk_creator
            )
            with frozen_gc(), ProcessPoolExecutor(max_workers=num_workers) as executor:
                for i in range(0, len(chunks_creator_jobs), DOWNLOAD_BATCH_SIZE):
                    batch = chunks_creator_jobs[i : i + DOWNLOAD_BATCH_SIZE]
                    to_compute = [
                        job
                        for job in batch
                        if not chunk_cache.exists(job.segment.identifier + ".json")
                    ]
                    progress.count("cached", len(batch) - len(to_compute))
                    ready, downloaded = await download_jobs_audio(
                        week_audio, to_compute
                    )
                    progress.count("failed", len(to_compute) - len(ready))
                    try:
                        for was_cached in executor.map(worker, ready):
                            progress.count("cached" if was_cached else "computed")
                    finally:
                        delete_audio(downloaded)
                    progress.update(len(batch))

            progress.close()

            chunks: list[Chunk] = [
                chunk
                for job in chunks_creator_jobs
                if chunk_cache.exists(job.segment.identifier + ".json")
                for chunk in (
                    Chunk.from_dict(d)
                    for d in json.loads(
                        chunk_cache.get(job.segment.identifier + ".json")
                    )
                )
            ]

            # Sort by start time. Should already be the case, but ensure it.
            chunks.sort(key=lambda c: c.start_sec)
            logger.info(
                f"{len(chunks)} chunks in the {len(chunks_creator_jobs)} audio files"
            )

    #### Identification of known chunks

    with timings.measure("chunk_identification"):
        previously_known_fragments, unknown_chunks = await run_chunk_identification(
            chunks,
            params_hash=fingerprint_hash,
            compare=fingerprints_compare,
            reference_date=start_date,
            num_workers=num_workers,
        )

    #### Chunk grouping

    with timings.measure("chunk_grouping"):
        groups = group_chunks(
            unknown_chunks, compare=fingerprints_compare, num_workers=num_workers
        )

    #### Fragment classification

    with timings.measure("fragment_classification"):
        fragment_classifier = FragmentsClassifier.from_channel(channel)
        fragments = fragment_classifier.run(
            groups, already_known_fragments=previously_known_fragments
        )
        logger.info(
            f"{len(fragments)} fragments classified from {len(groups)} groups of chunks "
            f"and {len(previously_known_fragments)} fragments of known ads"
        )

    #### Database storage

    with timings.measure("clean_pre_existing_occurrences"):
        clean_pre_existing_detections(start_date, end_date, channel)

    with timings.measure("database_storage"):
        database_storage_save(fragments, fingerprint_hash=fingerprint_hash)

    #### Results exportation

    with LocalCache(name="reports", version=fingerprint_hash) as reports_cache:
        reports = Report(
            reports_name=f"{datetime.now().strftime('%Y%m%d_%H%M%S')}_{channel}_{operation_name}",
            params={
                "channel": channel,
                "operation_name": operation_name,
                "date": datetime.now().strftime("%d/%m/%Y %H:%M"),
                "chunk_creator": chunk_creator.params(),
                "fingerprints_compare": fingerprints_compare.params(),
                "fragment_classifier": fragment_classifier.params(),
            },
            local_path=reports_cache.cache_folder,
        )
        reports.generate(
            fragments=fragments,
            annotations=annotations,
            timings=timings,
            missing_segments=missing_segments,
            chunks=chunks,
        )

        print(f"""Reports generated:
            HTML: {reports.html_report_path.absolute()}
            Text: {reports.text_report_path.absolute()}
        """)

        if report_folder:
            reports.save_to_s3(report_folder)
            export_chunks_to_s3(
                chunks,
                channel=channel,
                week_start=start_date.date(),
                fingerprint_hash=fingerprint_hash,
                chunk_creator_hash=chunk_creator_hash,
            )

    return fragments
