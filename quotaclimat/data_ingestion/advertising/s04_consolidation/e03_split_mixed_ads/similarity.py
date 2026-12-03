"""Do two broadcasts show the same spot? Score of their mosaics and transcripts, and the decisions of the
split of a mixed ad (pure functions, no database nor bucket).

Mosaic: the screenshots of s05_enrichment/e02_screenshots, `SCREENSHOT_NB_FRAMES` tiles at the same relative
positions of the ad, so tile i of a broadcast compares with tile i of another one. Each tile is cropped to its
non-black part (a channel that broadcasts the spot with black bands, as LCI does, must match the channel that
broadcasts it full screen), reduced to a difference hash (dHash, 16 x 16 bits), and the similarity of two
mosaics is the mean share of equal bits over the tiles that are not black in both.

Transcript: the words (lower case, without accents nor punctuation) compared in order
(difflib.SequenceMatcher ratio).

Two broadcasts are different spots when one of the two scores is under its threshold, the same spot when no
available score is under it, unknown when no score can be computed (black mosaics, transcripts too short).
"""

import difflib
import math
import re
import unicodedata
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field

import numpy as np

# Layout of the mosaics (s05_enrichment/e02_screenshots/frames.py: tile filter, padding=4:margin=4)
TILE_PADDING = 4
TILE_MARGIN = 4

# A row or column of a tile darker than this (mean, 0-255) is a black band, cropped before hashing
BLACK_BAND_MAX_MEAN = 20.0
# A tile this dark and flat is a missing frame (black tile of the mosaic), left out of the comparison
BLACK_TILE_MAX_MEAN = 12.0
BLACK_TILE_MAX_STD = 6.0
HASH_SIZE = 16


@dataclass(frozen=True)
class Thresholds:
    """Thresholds of the decisions. Mosaic: calibrated on the mosaics of 6 mixed ads (same spot >= 0.85,
    other spot <= 0.77, see the README). Transcript: not calibrated yet."""

    mosaic_same_min: float = 0.80
    transcript_same_min: float = 0.50
    # fewer common non-black tiles, or fewer words: the score is unknown
    min_common_tiles: int = 3
    min_transcript_words: int = 5
    # share of the representatives of a period in one group for the period to go to this group (4 against 1)
    majority_min_share: float = 0.8

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def mosaic_size(
    nb_frames: int, columns: int, tile_width: int, tile_height: int
) -> tuple[int, int]:
    """(width, height) of a mosaic."""
    rows = -(-nb_frames // columns)
    width = 2 * TILE_MARGIN + columns * tile_width + (columns - 1) * TILE_PADDING
    height = 2 * TILE_MARGIN + rows * tile_height + (rows - 1) * TILE_PADDING
    return width, height


def split_tiles(
    mosaic: np.ndarray, nb_frames: int, columns: int, tile_width: int, tile_height: int
) -> list[np.ndarray]:
    """The tiles of a grey mosaic (2D array), in order."""
    tiles = []
    for i in range(nb_frames):
        row, column = divmod(i, columns)
        x = TILE_MARGIN + column * (tile_width + TILE_PADDING)
        y = TILE_MARGIN + row * (tile_height + TILE_PADDING)
        tiles.append(mosaic[y : y + tile_height, x : x + tile_width])
    return tiles


def _crop_black_bands(tile: np.ndarray) -> np.ndarray:
    rows = np.where(tile.mean(axis=1) > BLACK_BAND_MAX_MEAN)[0]
    columns = np.where(tile.mean(axis=0) > BLACK_BAND_MAX_MEAN)[0]
    if len(rows) < HASH_SIZE + 1 or len(columns) < HASH_SIZE + 1:
        return tile
    return tile[rows[0] : rows[-1] + 1, columns[0] : columns[-1] + 1]


def _resize_area(image: np.ndarray, height: int, width: int) -> np.ndarray:
    """Mean of the pixels of each cell of a height x width grid (image at least that big)."""
    row_edges = np.linspace(0, image.shape[0], height + 1).astype(int)[:-1]
    column_edges = np.linspace(0, image.shape[1], width + 1).astype(int)[:-1]
    sums = np.add.reduceat(
        np.add.reduceat(image, row_edges, axis=0), column_edges, axis=1
    )
    counts = np.outer(
        np.diff([*row_edges, image.shape[0]]), np.diff([*column_edges, image.shape[1]])
    )
    return sums / counts


def tile_hash(tile: np.ndarray) -> np.ndarray | None:
    """Difference hash of a tile (HASH_SIZE x HASH_SIZE booleans), None for a black tile."""
    tile = tile.astype(np.float64)
    if tile.mean() < BLACK_TILE_MAX_MEAN and tile.std() < BLACK_TILE_MAX_STD:
        return None
    small = _resize_area(_crop_black_bands(tile), HASH_SIZE, HASH_SIZE + 1)
    return (small[:, 1:] > small[:, :-1]).flatten()


def mosaic_hashes(
    mosaic: np.ndarray, nb_frames: int, columns: int, tile_width: int, tile_height: int
) -> list[np.ndarray | None]:
    return [
        tile_hash(t)
        for t in split_tiles(mosaic, nb_frames, columns, tile_width, tile_height)
    ]


def mosaic_similarity(
    a: Sequence[np.ndarray | None] | None,
    b: Sequence[np.ndarray | None] | None,
    min_common_tiles: int,
) -> float | None:
    """Mean share of equal bits of the tiles not black in both mosaics, None with too few of them."""
    if not a or not b or len(a) != len(b):
        return None
    scores = [
        float(np.mean(x == y)) for x, y in zip(a, b) if x is not None and y is not None
    ]
    if len(scores) < min_common_tiles:
        return None
    return float(np.mean(scores))


def transcript_words(text: str | None) -> list[str]:
    if not text:
        return []
    text = unicodedata.normalize("NFKD", text.lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    return re.findall(r"[a-z0-9]+", text)


def transcript_similarity(a: str | None, b: str | None, min_words: int) -> float | None:
    words_a, words_b = transcript_words(a), transcript_words(b)
    if len(words_a) < min_words or len(words_b) < min_words:
        return None
    return difflib.SequenceMatcher(None, words_a, words_b, autojunk=False).ratio()


@dataclass
class Features:
    """What is known of a broadcast (an occurrence, or the ad's own video)."""

    hashes: list[np.ndarray | None] | None = None
    transcript: str | None = None

    def is_usable(self, thresholds: Thresholds) -> bool:
        has_mosaic = (
            self.hashes is not None
            and sum(h is not None for h in self.hashes) >= thresholds.min_common_tiles
        )
        has_words = (
            len(transcript_words(self.transcript)) >= thresholds.min_transcript_words
        )
        return has_mosaic or has_words


@dataclass(frozen=True)
class Comparison:
    mosaic: float | None
    transcript: float | None
    # True: same spot, False: other spot, None: nothing to compare
    same: bool | None


def compare(a: Features, b: Features, thresholds: Thresholds) -> Comparison:
    mosaic = mosaic_similarity(a.hashes, b.hashes, thresholds.min_common_tiles)
    transcript = transcript_similarity(
        a.transcript, b.transcript, thresholds.min_transcript_words
    )
    if mosaic is None and transcript is None:
        return Comparison(None, None, None)
    different = (mosaic is not None and mosaic < thresholds.mosaic_same_min) or (
        transcript is not None and transcript < thresholds.transcript_same_min
    )
    return Comparison(mosaic, transcript, not different)


@dataclass
class Representative:
    occurrence_id: str
    period: tuple[str, str]  # (channel, Monday of the week, Paris time, ISO)
    features: Features
    # set by cluster_representatives
    group: int | None = None
    # comparison with the first representative of its group (None for this one)
    to_reference: Comparison | None = None


def _mean_score(comparisons: list[Comparison]) -> float:
    scores = [c.mosaic if c.mosaic is not None else c.transcript for c in comparisons]
    scores = [s for s in scores if s is not None]
    return float(np.mean(scores)) if scores else 0.0


def cluster_representatives(
    representatives: list[Representative], thresholds: Thresholds
) -> list[list[Representative]]:
    """Groups of representatives showing the same spot (complete linkage, greedy): a representative joins the
    group none of whose members is another spot, the one it looks the most like; otherwise it starts a group.
    Sets `group` and `to_reference` of each representative."""
    groups: list[list[Representative]] = []
    for representative in representatives:
        best, best_score = None, -1.0
        for index, members in enumerate(groups):
            comparisons = [
                compare(representative.features, m.features, thresholds)
                for m in members
            ]
            if any(c.same is False for c in comparisons):
                continue
            score = _mean_score(comparisons)
            if score > best_score:
                best, best_score = index, score
        if best is None:
            groups.append([representative])
            representative.group = len(groups) - 1
        else:
            groups[best].append(representative)
            representative.group = best
            representative.to_reference = compare(
                representative.features, groups[best][0].features, thresholds
            )
    return groups


PERIOD_GROUP = "groupe"  # every representative, or the majority, in one group
PERIOD_SPLIT = "partagee"  # no majority: one ad per occurrence
PERIOD_UNVERIFIED = "non_verifiee"  # no usable representative


@dataclass
class PeriodDecision:
    period: tuple[str, str]
    kind: str
    group: int | None = None
    counts: dict[int, int] = field(default_factory=dict)


def decide_periods(
    periods: Sequence[tuple[str, str]],
    representatives: list[Representative],
    thresholds: Thresholds,
) -> dict[tuple[str, str], PeriodDecision]:
    """Group of each period, from its (clustered) representatives."""
    by_period: dict[tuple[str, str], Counter] = {p: Counter() for p in periods}
    for representative in representatives:
        if representative.group is not None:
            by_period[representative.period][representative.group] += 1
    decisions = {}
    for period, counts in by_period.items():
        total = sum(counts.values())
        if total == 0:
            decisions[period] = PeriodDecision(period, PERIOD_UNVERIFIED)
            continue
        group, count = max(sorted(counts.items()), key=lambda item: item[1])
        if count / total >= thresholds.majority_min_share - 1e-9:
            decisions[period] = PeriodDecision(
                period, PERIOD_GROUP, group, dict(counts)
            )
        else:
            decisions[period] = PeriodDecision(period, PERIOD_SPLIT, None, dict(counts))
    return decisions


DECISION_CONSISTENT = "coherente"
DECISION_MIXED = "melangee"
DECISION_VIDEO_MISMATCH = "video_incoherente"
DECISION_UNVERIFIABLE = "non_verifiable"


@dataclass
class AdDecision:
    decision: str
    groups: list[list[Representative]]
    periods: dict[tuple[str, str], PeriodDecision]
    # comparison of the ad's own video with the first representative of its main group (None: unknown)
    video: Comparison | None = None

    @property
    def to_split(self) -> bool:
        return self.decision in (DECISION_MIXED, DECISION_VIDEO_MISMATCH)


def main_group(
    periods: dict[tuple[str, str], PeriodDecision], nb_occurrences: dict
) -> int | None:
    """Group holding the most occurrences (periods assigned to it)."""
    totals: Counter = Counter()
    for period, decision in periods.items():
        if decision.kind == PERIOD_GROUP:
            totals[decision.group] += nb_occurrences.get(period, 0)
    if not totals:
        return None
    return max(sorted(totals.items()), key=lambda item: item[1])[0]


def decide_ad(
    periods: Sequence[tuple[str, str]],
    nb_occurrences: dict[tuple[str, str], int],
    representatives: list[Representative],
    ad_features: Features | None,
    thresholds: Thresholds,
    check_ad_video: bool,
) -> AdDecision:
    """Decision for an ad, from the representatives of its periods:
    - non_verifiable: no usable representative;
    - melangee: the representatives are not all the same spot;
    - video_incoherente: they are, but the ad's own video (its mosaic and transcript) is another spot;
    - coherente: nothing to do."""
    usable = [r for r in representatives if r.features.is_usable(thresholds)]
    groups = cluster_representatives(usable, thresholds)
    decisions = decide_periods(periods, usable, thresholds)
    if not groups:
        return AdDecision(DECISION_UNVERIFIABLE, groups, decisions)
    video = None
    reference = main_group(decisions, nb_occurrences)
    if ad_features is not None and reference is not None:
        video = compare(ad_features, groups[reference][0].features, thresholds)
    if len(groups) > 1:
        decision = DECISION_MIXED
    elif check_ad_video and video is not None and video.same is False:
        decision = DECISION_VIDEO_MISMATCH
    else:
        decision = DECISION_CONSISTENT
    return AdDecision(decision, groups, decisions, video)


def nb_representatives(nb_occurrences: int, share: float, maximum: int) -> int:
    """`share` of the occurrences of a period (rounded up), at least 1, at most `maximum`."""
    return max(1, min(maximum, math.ceil(nb_occurrences * share - 1e-9)))


def spread(items: list, count: int) -> list:
    """`count` items evenly spread over the list (in order)."""
    if count >= len(items):
        return list(items)
    if count <= 0:
        return []
    step = len(items) / count
    return [items[int(i * step + step / 2)] for i in range(count)]


def order_candidates(occurrences: list, has_mosaic: set[str], count: int) -> list:
    """Candidate representatives of a period (occurrences sorted by date), in the order they are taken: `count`
    of them spread over the period, the ones that already have a mosaic first, then the others (taken when a
    representative can't be read)."""
    with_mosaic = [o for o in occurrences if o.id in has_mosaic]
    without = [o for o in occurrences if o.id not in has_mosaic]
    first = spread(with_mosaic, count)
    first += spread(without, count - len(first))
    taken = {o.id for o in first}
    return first + [o for o in with_mosaic + without if o.id not in taken]
