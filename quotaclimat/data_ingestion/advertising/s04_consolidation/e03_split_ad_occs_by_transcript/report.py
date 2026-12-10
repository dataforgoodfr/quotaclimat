"""Report of a run: CSV files written locally, then uploaded to the advertising bucket,
<ADVERTISING_BUCKET_NAME>/<REPORT_PREFIX>/<run id>/ (see the README for their columns)."""

import csv
import logging
import os
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

ADS_FILE = "pubs.csv"
GROUPS_FILE = "groupes.csv"
OCCURRENCES_FILE = "occurrences.csv"
NEW_ADS_FILE = "nouvelles_pubs.csv"
PARAMETERS_FILE = "parametres.csv"

ADS_COLUMNS = [
    "ad_id",
    "decision",
    "marque",
    "secteur",
    "statut_classification",
    "type_fragment",
    "duree_sec",
    "nb_occurrences",
    "impact_sec",
    "nb_occurrences_avec_texte",
    "nb_occurrences_non_couvertes",
    "nb_groupes",
    "nb_groupes_confirmes",
    "part_occurrences_confirmees",
    "repartition_groupes",
    "nb_occurrences_hors_groupe_principal",
    "groupe_video",
    "sim_video",
    "texte_video",
    "texte_groupe_principal",
    "texte_groupe_2",
    "action",
    "nb_nouvelles_pubs",
    "message",
]
GROUPS_COLUMNS = [
    "ad_id",
    "decision",
    "groupe",
    "confirme",
    "nb_occurrences",
    "nb_chaines",
    "premiere_diffusion_utc",
    "derniere_diffusion_utc",
    "sim_interne",
    "sim_video",
    "est_groupe_video",
    "texte_representatif",
]
OCCURRENCES_COLUMNS = [
    "ad_id",
    "decision",
    "occurrence_id",
    "chaine",
    "semaine",
    "date_utc",
    "statut_texte",
    "groupe",
    "statut",
    "action",
    "nouvelle_pub",
    "nouvelle_occurrence",
    "texte",
]
NEW_ADS_COLUMNS = [
    "ancienne_pub",
    "decision",
    "groupe",
    "nouvelle_pub",
    "statut",
    "nb_occurrences",
    "occurrence_video",
    "chaine_video",
    "date_video_utc",
    "nb_empreintes",
    "texte_representatif",
]

# Longest text written in a cell
MAX_TEXT = 300


@dataclass
class Report:
    run_id: str
    ads: list[dict] = field(default_factory=list)
    groups: list[dict] = field(default_factory=list)
    occurrences: list[dict] = field(default_factory=list)
    new_ads: list[dict] = field(default_factory=list)
    parameters: dict = field(default_factory=dict)

    def files(self) -> dict[str, tuple[list[str], list[dict]]]:
        return {
            ADS_FILE: (ADS_COLUMNS, self.ads),
            GROUPS_FILE: (GROUPS_COLUMNS, self.groups),
            OCCURRENCES_FILE: (OCCURRENCES_COLUMNS, self.occurrences),
            NEW_ADS_FILE: (NEW_ADS_COLUMNS, self.new_ads),
            PARAMETERS_FILE: (
                ["parametre", "valeur"],
                [{"parametre": k, "valeur": v} for k, v in self.parameters.items()],
            ),
        }

    def write(self, directory: str) -> list[str]:
        os.makedirs(directory, exist_ok=True)
        paths = []
        for name, (columns, rows) in self.files().items():
            path = os.path.join(directory, name)
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
                writer.writeheader()
                writer.writerows(_format(row) for row in rows)
            paths.append(path)
        return paths


def short(text: str | None) -> str:
    if not text:
        return ""
    return text if len(text) <= MAX_TEXT else text[: MAX_TEXT - 1] + "…"


def _format(row: dict) -> dict:
    return {
        k: (round(v, 3) if isinstance(v, float) else ("" if v is None else v))
        for k, v in row.items()
    }


def upload(fs, paths: list[str], bucket: str, prefix: str, run_id: str) -> str:
    """Upload the files to <bucket>/<prefix>/<run id>/ and return this folder."""
    folder = f"{bucket}/{prefix}/{run_id}"
    for path in paths:
        fs.put_file(path, f"{folder}/{os.path.basename(path)}", ContentType="text/csv")
    return folder
