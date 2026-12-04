"""Report of a run: CSV files written locally, then uploaded to the advertising bucket,
<ADVERTISING_BUCKET_NAME>/<REPORT_PREFIX>/<run id>/ (see the README for their columns)."""

import csv
import logging
import os
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

ADS_FILE = "pubs.csv"
REPRESENTATIVES_FILE = "representants.csv"
NEW_ADS_FILE = "nouvelles_pubs.csv"
OCCURRENCES_FILE = "occurrences.csv"
PARAMETERS_FILE = "parametres.csv"

ADS_COLUMNS = [
    "ad_id",
    "marque",
    "secteur",
    "statut_classification",
    "type_fragment",
    "duree_sec",
    "nb_occurrences",
    "nb_periodes",
    "impact_sec",
    "nb_representants",
    "nb_representants_lisibles",
    "nb_groupes",
    "nb_groupes_confirmes",
    "part_representants_confirmes",
    "nb_periodes_groupe",
    "nb_periodes_partagees",
    "nb_periodes_isolees",
    "nb_periodes_non_verifiees",
    "video_pub_meme_spot",
    "sim_mosaique_video_pub",
    "decision",
    "action",
    "nb_nouvelles_pubs",
    "nb_occurrences_deplacees",
    "nb_occurrences_supprimees",
    "nb_occurrences_restees",
    "mosaique_pub",
    "message",
]
REPRESENTATIVES_COLUMNS = [
    "ad_id",
    "chaine",
    "semaine",
    "occurrence_id",
    "date_utc",
    "mosaique",
    "lisible",
    "groupe",
    "groupe_confirme",
    "decision_periode",
    "groupe_periode",
    "repartition_periode",
    "sim_mosaique_reference",
]
NEW_ADS_COLUMNS = [
    "ancienne_pub",
    "nouvelle_pub",
    "type",
    "groupe",
    "nb_occurrences",
    "video_depuis_occurrence",
    "video_depuis_chaine",
    "video_depuis_date_utc",
    "nb_empreintes",
    "mosaique",
    "statut",
]
OCCURRENCES_COLUMNS = [
    "ancienne_pub",
    "occurrence_id",
    "chaine",
    "semaine",
    "date_utc",
    "nouvelle_pub",
    "nouvelle_occurrence_id",
    "statut",
]


@dataclass
class Report:
    run_id: str
    ads: list[dict] = field(default_factory=list)
    representatives: list[dict] = field(default_factory=list)
    new_ads: list[dict] = field(default_factory=list)
    occurrences: list[dict] = field(default_factory=list)
    parameters: dict = field(default_factory=dict)

    def files(self) -> dict[str, tuple[list[str], list[dict]]]:
        return {
            ADS_FILE: (ADS_COLUMNS, self.ads),
            REPRESENTATIVES_FILE: (REPRESENTATIVES_COLUMNS, self.representatives),
            NEW_ADS_FILE: (NEW_ADS_COLUMNS, self.new_ads),
            OCCURRENCES_FILE: (OCCURRENCES_COLUMNS, self.occurrences),
            PARAMETERS_FILE: (
                ["parametre", "valeur"],
                [{"parametre": k, "valeur": v} for k, v in self.parameters.items()],
            ),
        }

    def write(self, directory: str) -> list[str]:
        """Write the CSV files (they are rewritten after each ad: a stopped run leaves a report)."""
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


def _format(row: dict) -> dict:
    return {
        k: (round(v, 3) if isinstance(v, float) else ("" if v is None else v))
        for k, v in row.items()
    }


async def upload(fs, paths: list[str], bucket: str, prefix: str, run_id: str) -> str:
    """Upload the files to <bucket>/<prefix>/<run id>/ and return this folder."""
    folder = f"{bucket}/{prefix}/{run_id}"
    for path in paths:
        await fs._put_file(
            path, f"{folder}/{os.path.basename(path)}", ContentType="text/csv"
        )
    return folder
