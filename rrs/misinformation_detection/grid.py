"""Grid scoring: the model answers narrow questions, the score is computed here.

The model has no reference data, so it never decides that a claim is false: it flags
the claims that need an external fact-check, and the score is their priority.

Used instead of the model's self-reported confidence for the subjects of GRID_SUBJECTS.
Kept lean (mistralai + stdlib), like classifier.py.
"""

import asyncio
import logging
from dataclasses import dataclass
from difflib import SequenceMatcher
from re import findall
from statistics import median
from typing import Literal
from unicodedata import normalize

from mistralai.client.types import BaseModel

from rrs.misinformation_detection.classifier import RANDOM_SEED, classify_one

GRID_SUBJECTS = ("purchase_power",)
DEFAULT_GRID_RUNS = 3  # maximum number of passes: two, and a third to arbitrate

# Points of the grid (total 100)
POINTS_QUOTED = 15
POINTS_CHECKABLE = 15
POINTS_GENERAL_FACT = 15
POINTS_CENTRAL = 15
POINTS_DOUBT = {"forte": 40, "moyenne": 20, "faible": 0}
# Bonus when the extract cites a French or EU law (score capped at 100): a law is a
POINTS_LAW = 10  # precise, checkable reference that is often misdescribed
MAX_SCORE = 100

# Labels and their thresholds
LABEL_PRIORITY = "prioritaire"
LABEL_CHECK = "à vérifier"
LABEL_NO = "non"
THRESHOLD_PRIORITY = 80
THRESHOLD_CHECK = 30

# Share of the claim's words that must be found, close together, in the transcript
QUOTE_MIN_RATIO = 0.8


class GridResult(BaseModel):
    # analysis comes first so that the model reasons before answering the fields
    analysis: str
    on_theme: bool
    is_advert: bool
    claim: str
    claim_type: Literal[
        "fait", "témoignage", "opinion", "prévision", "conseil", "prix_local", "aucune"
    ]
    corrected_in_extract: bool
    media_investigation: bool
    needs_factcheck: bool
    checkable_element: bool
    law_mentioned: Literal["française", "européenne", "les deux", "aucune"]
    law_reference: str
    presented_as_general_fact: bool
    central_to_extract: bool
    doubt: Literal["forte", "moyenne", "faible"]
    doubt_reason: Literal[
        "ordre_de_grandeur",
        "généralisation",
        "incohérence_interne",
        "cause_attribuée",
        "comparaison",
        "règle_ou_droit",
        "donnée_récente",
        "aucune",
    ]
    check_question: str
    suggested_source: str
    justification: str


@dataclass
class RunScore:
    score: int
    detail: str  # exclusion reason, or the points of each criterion


def _words(text: str) -> list[str]:
    return findall(r"\w+", normalize("NFKC", str(text)).lower())


def quote_found(claim: str, text: str) -> bool:
    """True if the claim is quoted from the text, tolerating transcription noise."""
    claim_words, text_words = _words(claim), _words(text)
    if not claim_words:
        return False
    vocabulary = set(claim_words)
    size = int(len(claim_words) * 1.3) + 1
    for start, word in enumerate(text_words):
        if word not in vocabulary:
            continue
        matcher = SequenceMatcher(
            None, claim_words, text_words[start : start + size], autojunk=False
        )
        matched = sum(block.size for block in matcher.get_matching_blocks())
        if matched / len(claim_words) >= QUOTE_MIN_RATIO:
            return True
    return False


def exclusion_reason(r: GridResult) -> str | None:
    if not r.on_theme:
        return "hors thème"
    if r.is_advert:
        return "publicité"
    if not r.claim.strip() or r.claim_type == "aucune":
        return "aucune affirmation factuelle précise"
    if r.claim_type != "fait":
        return r.claim_type.replace("_", " ")
    if r.corrected_in_extract:
        return "corrigée dans l'extrait"
    if r.media_investigation:
        return "enquête du média sur un problème"
    if not r.needs_factcheck:
        return "rien à vérifier"
    return None


def score_run(r: GridResult, text: str) -> RunScore:
    reason = exclusion_reason(r)
    if reason:
        return RunScore(0, f"exclu : {reason}")
    points = {
        "citation": POINTS_QUOTED if quote_found(r.claim, text) else 0,
        "vérifiable": POINTS_CHECKABLE if r.checkable_element else 0,
        "fait général": POINTS_GENERAL_FACT if r.presented_as_general_fact else 0,
        "central": POINTS_CENTRAL if r.central_to_extract else 0,
        f"doute {r.doubt} ({r.doubt_reason.replace('_', ' ')})": POINTS_DOUBT[r.doubt],
        f"loi {r.law_mentioned}": POINTS_LAW if r.law_mentioned != "aucune" else 0,
    }
    detail = ", ".join(f"{name} {value}" for name, value in points.items())
    return RunScore(min(sum(points.values()), MAX_SCORE), detail)


def label_for(score: float) -> str:
    if score >= THRESHOLD_PRIORITY:
        return LABEL_PRIORITY
    if score >= THRESHOLD_CHECK:
        return LABEL_CHECK
    return LABEL_NO


@dataclass
class GridOutcome:
    label: str
    score: int  # median of the runs (mean of two), 0 to 100
    run_scores: list[int]
    on_theme: bool  # majority of the runs
    justification: str  # what to check, when the segment is flagged
    law: str  # law cited in the extract (French or EU), empty if none
    analysis: str


def _law(r: GridResult) -> str:
    if r.law_mentioned == "aucune":
        return ""
    return f"{r.law_reference.strip() or 'non précisée'} ({r.law_mentioned})"


def aggregate(results: list[GridResult], text: str) -> GridOutcome:
    runs = [score_run(r, text) for r in results]
    score = round(median(run.score for run in runs))
    label = label_for(score)
    # Explain the segment with the run closest to its score; a flagged segment is
    # explained by a run that flagged it
    candidates = [i for i, run in enumerate(runs) if label == LABEL_NO or run.score > 0]
    shown = results[min(candidates, key=lambda i: abs(runs[i].score - score))]
    justification = shown.justification
    law = _law(shown)
    if label != LABEL_NO:
        justification = (
            f"À vérifier : {shown.check_question} "
            f"(source suggérée : {shown.suggested_source or 'non précisée'}). {justification}"
        )
        if law:
            justification += f" Loi citée : {law}."
    details = "\n".join(
        f"Passage {i + 1} : {run.score}/100 ({run.detail})"
        for i, run in enumerate(runs)
    )
    analysis = (
        f"{details}\n\nAffirmation : {shown.claim or 'aucune'}\n"
        f"À vérifier : {shown.check_question or 'rien'}\n"
        f"Source suggérée : {shown.suggested_source or 'aucune'}\n"
        f"Loi citée : {law or 'aucune'}\n\n{shown.analysis}"
    )
    return GridOutcome(
        label,
        score,
        [run.score for run in runs],
        sum(r.on_theme for r in results) * 2 > len(results),
        justification,
        law,
        analysis,
    )


def two_agree(results: list[GridResult], text: str) -> bool:
    """True once two passes give the same label."""
    labels = [label_for(score_run(r, text).score) for r in results]
    return len(set(labels)) < len(labels)


async def classify_with_grid(
    client,
    semaphore: asyncio.Semaphore,
    system_prompt: str,
    index: int,
    total: int,
    text: str,
    model: str,
    runs: int = DEFAULT_GRID_RUNS,
) -> tuple[GridOutcome, int, int]:
    """Grade one segment. Off-theme segments and adverts (first pass) are graded once.
    The others are graded until two passes give the same label, in at most `runs`
    passes. Returns (outcome, input_tokens_est, output_tokens_est)."""

    async def one(run: int):
        return await classify_one(
            client,
            semaphore,
            system_prompt,
            index,
            total,
            text,
            model,
            output_format=GridResult,
            seed=RANDOM_SEED + run,
        )

    first = await one(0)
    answers = [first]
    if first[0].on_theme and not first[0].is_advert:
        for run in range(1, runs):
            if two_agree([a[0] for a in answers], text):
                break
            try:
                answers.append(await one(run))
            except Exception as e:
                logging.warning(f"  Segment {index + 1}: one grid pass failed: {e}")

    outcome = aggregate([a[0] for a in answers], text)
    return outcome, sum(a[1] for a in answers), sum(a[2] for a in answers)
