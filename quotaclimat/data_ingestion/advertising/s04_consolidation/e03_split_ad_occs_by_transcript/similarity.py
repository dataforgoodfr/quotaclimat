"""Do the broadcasts of an ad say the same thing? Scores of their transcripts, groups and decision of an ad (pure
functions, no database nor bucket).

Score of two texts: rapidfuzz `partial_ratio` (0 to 100) of their normalized words (lower case, without accents
nor punctuation), i.e. the best alignment of the shorter text in the longer one, compared letter by letter. It
tolerates the errors of the speech-to-text (a letter, a word cut differently), and the words of the show caught at
the edges of a broadcast (margin of the extraction) do not lower it: they only lengthen the longer text. First
measures, one day of LCI (97 ads, 395 broadcasts): a broadcast against the speech-to-text of its own ad's video,
median 95; against another ad's, 46, 99 % under 70.

Texts are cleaned first (`clean_text`): the known hallucinations of the speech-to-text on music or silence and the
unknown words of mediatree's former model are removed, else they would make groups of their own.

Groups: average linkage on the scores of every pair of texts of the ad, cut at `same_min` (a text joins a group
when its mean score with the members reaches it). Identical texts are compared once. A group is confirmed from
`min_group_occurrences` broadcasts: a text heard once or twice is no spot of its own.
"""

import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field

import numpy as np
from rapidfuzz import fuzz, process
from scipy.cluster.hierarchy import fcluster, linkage
from scipy.spatial.distance import squareform

# Decisions of an ad
COHERENT = (
    "coherente"  # one confirmed group, which the ad's video says too (or unknown)
)
MIXED = "melangee"  # several confirmed groups
VIDEO_MISMATCH = (
    "video_incoherente"  # one confirmed group, the ad's video says something else
)
HETEROGENEOUS = "heterogene"  # under min_confirmed_share of the texts in confirmed groups: no spot dominates
NOT_VERIFIABLE = "non_verifiable"  # fewer than min_usable broadcasts with enough words

# Status of an occurrence
IN_GROUP = "groupe"  # its text is in a confirmed group
ISOLATED = "isolee"  # its text is in no confirmed group
PERIOD_MAJORITY = (
    "periode_majoritaire"  # no usable text, follows the group of most of its period
)
PERIOD_SHARED = "periode_partagee"  # no usable text, its period has no clear majority
UNVERIFIED = "non_verifiee"  # no usable text, nor any in its period

# Hallucinations of the speech-to-text on music or silence, normalized: removed from every text, the broadcasts' (mediatree's
# speech-to-text writes them too) as the ads' videos' (Whisper)
ASR_HALLUCINATIONS = re.compile(
    r"\b(sous titrage (?:societe )?(?:radio canada|st 501|fr)|sous titres? (?:par|realises par)? ?[a-z ]{0,30}?amara org"
    r"|sous titrage|sous titres|societe radio canada|radio canada|amara org|st 501"
    r"|merci d avoir regarde(?: cette video)?|abonnez vous(?: a la chaine)?)\b"
)
# Unknown word of mediatree's speech-to-text before its change of model of August 2026 ("<unk>")
UNKNOWN_WORD = "unk"
# Scores between a text and a group are computed against at most this many texts of the group
MAX_GROUP_SAMPLE = 200


@dataclass(frozen=True)
class Thresholds:
    # same spot when the score reaches it (pairs of broadcasts, and the ad's video against a group)
    same_min: float = 70.0
    video_same_min: float = 70.0
    # fewer words: the text is not used (score unknown)
    min_words: int = 3
    # broadcasts for a group to be confirmed
    min_group_occurrences: int = 3
    # words of its representative text for a group to be confirmed (0: no minimum): a group of fragments (a
    # greeting of the show, a few words of a spot) is no spot of its own, while short texts still join the long
    # spot they are part of
    min_group_words: int = 0
    # under this share of the usable broadcasts in confirmed groups, the ad is heterogeneous
    min_confirmed_share: float = 0.5
    # share of the usable broadcasts of a period in one group for the broadcasts without text to follow it
    majority_min_share: float = 0.8
    # fewer usable broadcasts: the ad is not verifiable
    min_usable: int = 3
    # distinct texts clustered together; the others are assigned to the groups found
    max_cluster_texts: int = 4000

    def as_dict(self) -> dict:
        return dict(self.__dict__)


def normalize(text: str | None) -> str:
    """Lower case words without accents nor punctuation, separated by one space."""
    if not text:
        return ""
    text = unicodedata.normalize("NFKD", text.lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    return " ".join(re.findall(r"[a-z0-9]+", text))


def clean_text(text: str | None) -> str:
    """Normalized text without the known hallucinations of the speech-to-text nor its unknown words."""
    words = ASR_HALLUCINATIONS.sub(" ", normalize(text)).split()
    return " ".join(w for w in words if w != UNKNOWN_WORD)


def usable(text: str, thresholds: Thresholds) -> bool:
    return len(text.split()) >= thresholds.min_words


def clean_ad_transcript(text: str | None, thresholds: Thresholds) -> str | None:
    """Cleaned speech-to-text of the ad's video, None when unusable (too short once cleaned)."""
    words = clean_text(text)
    return words if usable(words, thresholds) else None


def score_matrix(a: Sequence[str], b: Sequence[str]) -> np.ndarray:
    """Scores (0 to 100) of every text of a against every text of b."""
    workers = -1 if len(a) * len(b) > 40_000 else 1
    return process.cdist(
        a, b, scorer=fuzz.partial_ratio, dtype=np.float32, workers=workers
    )


@dataclass
class Group:
    label: str
    # indexes in the distinct texts of the ad
    texts: list[int]
    nb_occurrences: int
    confirmed: bool
    # median score of the pairs of its texts (sampled), None for a single text
    internal_score: float | None = None
    # its most central text
    representative: str = ""
    # median score of the ad's video against its texts
    video_score: float | None = None


@dataclass
class OccurrenceResult:
    group: str | None
    status: str


@dataclass
class AdAnalysis:
    decision: str
    groups: list[Group] = field(default_factory=list)
    occurrences: list[OccurrenceResult] = field(default_factory=list)
    nb_usable: int = 0
    confirmed_share: float | None = None
    # confirmed group the ad's video says, and its score; None when unknown
    video_group: str | None = None
    video_score: float | None = None

    @property
    def confirmed_groups(self) -> list[Group]:
        return [g for g in self.groups if g.confirmed]

    @property
    def main_group(self) -> Group | None:
        confirmed = self.confirmed_groups
        return confirmed[0] if confirmed else None


def _labels(n: int) -> list[str]:
    letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    return [letters[i] if i < len(letters) else f"G{i + 1}" for i in range(n)]


def cluster(texts: Sequence[str], same_min: float) -> list[int]:
    """Cluster id of each text (average linkage, cut at same_min)."""
    if len(texts) == 1:
        return [0]
    scores = score_matrix(texts, texts).astype(np.float64)
    scores = (scores + scores.T) / 2
    distances = 100.0 - scores
    np.fill_diagonal(distances, 0.0)
    tree = linkage(squareform(distances, checks=False), method="average")
    return [
        int(c) - 1 for c in fcluster(tree, t=100.0 - same_min, criterion="distance")
    ]


def _spread(items: list[int], maximum: int) -> list[int]:
    if len(items) <= maximum:
        return items
    step = len(items) / maximum
    return [items[int(i * step)] for i in range(maximum)]


def _median_scores(text: str, group_texts: list[str]) -> float:
    return float(np.median(score_matrix([text], group_texts)[0]))


def _describe(group: Group, distinct: list[str]) -> None:
    """Internal score and most central text of a group, on a sample of its texts."""
    sample = _spread(group.texts, 50)
    texts = [distinct[i] for i in sample]
    if len(texts) == 1:
        group.representative = texts[0]
        return
    scores = score_matrix(texts, texts)
    upper = scores[np.triu_indices(len(texts), k=1)]
    group.internal_score = float(np.median(upper))
    group.representative = texts[int(np.argmax(scores.mean(axis=1)))]


def group_texts(
    distinct: list[str], counts: list[int], thresholds: Thresholds
) -> tuple[list[Group], list[int | None]]:
    """Groups of the distinct texts (most broadcast first) and the group index of each text."""
    order = sorted(range(len(distinct)), key=lambda i: (-counts[i], distinct[i]))
    clustered = order[: thresholds.max_cluster_texts]
    rest = order[thresholds.max_cluster_texts :]
    ids = cluster([distinct[i] for i in clustered], thresholds.same_min)
    members: dict[int, list[int]] = defaultdict(list)
    for text_index, cluster_id in zip(clustered, ids):
        members[cluster_id].append(text_index)
    groups_texts = sorted(
        members.values(), key=lambda m: (-sum(counts[i] for i in m), min(m))
    )
    groups = [
        Group(
            label="",
            texts=texts,
            nb_occurrences=sum(counts[i] for i in texts),
            confirmed=False,
        )
        for texts in groups_texts
    ]
    # texts left out of the clustering (very broadcast ads): to the group they look the most like
    if rest:
        samples = [
            [distinct[i] for i in _spread(g.texts, MAX_GROUP_SAMPLE)] for g in groups
        ]
        for text_index in rest:
            means = [
                float(score_matrix([distinct[text_index]], s)[0].mean())
                for s in samples
            ]
            best = int(np.argmax(means))
            if means[best] >= thresholds.same_min:
                groups[best].texts.append(text_index)
                groups[best].nb_occurrences += counts[text_index]
            else:
                # a new group, that the next texts can join
                groups.append(
                    Group("", [text_index], counts[text_index], confirmed=False)
                )
                samples.append([distinct[text_index]])
        groups.sort(key=lambda g: (-g.nb_occurrences, min(g.texts)))
    for group, label in zip(groups, _labels(len(groups))):
        group.label = label
        _describe(group, distinct)
        group.confirmed = (
            group.nb_occurrences >= thresholds.min_group_occurrences
            and len(group.representative.split()) >= thresholds.min_group_words
        )
    text_group: list[int | None] = [None] * len(distinct)
    for g_index, group in enumerate(groups):
        for i in group.texts:
            text_group[i] = g_index
    return groups, text_group


def analyse_ad(
    texts: Sequence[str | None],
    periods: Sequence[tuple[str, str]],
    ad_transcript: str | None,
    thresholds: Thresholds,
) -> AdAnalysis:
    """Analysis of an ad from the transcript of each of its broadcasts (None or too short: unusable), the period
    (channel, week) of each, and the speech-to-text of its own video."""
    normalized = [clean_text(t) for t in texts]
    is_usable = [usable(t, thresholds) for t in normalized]
    nb_usable = sum(is_usable)
    if nb_usable < thresholds.min_usable:
        return AdAnalysis(
            decision=NOT_VERIFIABLE,
            occurrences=[OccurrenceResult(None, UNVERIFIED) for _ in texts],
            nb_usable=nb_usable,
        )

    counter = Counter(t for t, u in zip(normalized, is_usable) if u)
    distinct = sorted(counter)
    index_of = {t: i for i, t in enumerate(distinct)}
    groups, text_group = group_texts(
        distinct, [counter[t] for t in distinct], thresholds
    )

    analysis = AdAnalysis(decision=COHERENT, groups=groups, nb_usable=nb_usable)
    confirmed = analysis.confirmed_groups
    in_confirmed = sum(g.nb_occurrences for g in confirmed)
    analysis.confirmed_share = in_confirmed / nb_usable

    video_text = clean_ad_transcript(ad_transcript, thresholds)
    if video_text is not None and confirmed:
        for group in confirmed:
            sample = [distinct[i] for i in _spread(group.texts, MAX_GROUP_SAMPLE)]
            group.video_score = _median_scores(video_text, sample)
        best = max(confirmed, key=lambda g: g.video_score)
        analysis.video_score = best.video_score
        if best.video_score >= thresholds.video_same_min:
            analysis.video_group = best.label

    # each broadcast: its group, or the majority of its period
    results: list[OccurrenceResult] = []
    period_groups: dict[tuple[str, str], Counter] = defaultdict(Counter)
    for text, ok, period in zip(normalized, is_usable, periods):
        if not ok:
            results.append(OccurrenceResult(None, UNVERIFIED))
            continue
        group = groups[text_group[index_of[text]]]
        if group.confirmed:
            results.append(OccurrenceResult(group.label, IN_GROUP))
            period_groups[period][group.label] += 1
        else:
            results.append(OccurrenceResult(group.label, ISOLATED))
            period_groups[period][None] += 1
    for i, (ok, period) in enumerate(zip(is_usable, periods)):
        if ok:
            continue
        counts = period_groups.get(period)
        if not counts:
            continue
        label, count = max(
            ((k, v) for k, v in counts.items() if k is not None),
            key=lambda kv: kv[1],
            default=(None, 0),
        )
        if (
            label is not None
            and count / sum(counts.values()) >= thresholds.majority_min_share
        ):
            results[i] = OccurrenceResult(label, PERIOD_MAJORITY)
        else:
            results[i] = OccurrenceResult(None, PERIOD_SHARED)
    analysis.occurrences = results

    if analysis.confirmed_share < thresholds.min_confirmed_share or not confirmed:
        analysis.decision = HETEROGENEOUS
    elif len(confirmed) > 1:
        analysis.decision = MIXED
    elif video_text is not None and analysis.video_group is None:
        analysis.decision = VIDEO_MISMATCH
    else:
        analysis.decision = COHERENT
    return analysis
