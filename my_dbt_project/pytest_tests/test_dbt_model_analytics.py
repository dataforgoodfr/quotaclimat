import csv
import datetime
import logging
import os
import re
import subprocess
from decimal import Decimal
from urllib.parse import quote

import psycopg2
import pytest
import yaml

from my_dbt_project.pytest_tests.test_dbt_model_homepage import run_dbt_command
from quotaclimat.data_ingestion.advertising.tools.normalize import (
    normalize,
    nospace,
)
from quotaclimat.data_ingestion.external_sources.download_external_sources import (
    SEEDS_DIR,
    download_source,
)
from quotaclimat.metabase.questions import load_queries, read_query, render


@pytest.fixture(scope="module")
def db_connection():
    conn = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB", ""),
        user=os.getenv("POSTGRES_USER", ""),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        host=os.getenv("POSTGRES_HOST", ""),
        port=os.getenv("POSTGRES_PORT", ""),
    )
    yield conn
    conn.close()


def seed_dbt_labelstudio():
    """Run dbt seed once before any test."""
    commands = [
        "seed",
        "--select",
        "labelstudio_task_aggregate",
        "--select",
        "labelstudio_task_completion_aggregate",
        "--full-refresh",
    ]
    logging.info(f"pytest running dbt seed : {commands}")
    run_dbt_command(commands)
    # seed and dbt run upstream tables
    commands = [
        "seed",
        "--select",
        "program_metadata",
        "--select",
        "time_monitored",
        "--select",
        "keywords",
        "--select",
        "dictionary",
        "--select",
        "keyword_macro_category",
        "--full-refresh",
    ]
    run_dbt_command(commands)

seed_dbt_labelstudio()

GRANT_ROLES = ["rrs-read-dev", "rrs-read-prod", "climateguard-reader-user", "metabase-analytics-dev", "metabase-analytics-prod"]


@pytest.fixture(scope="module")
def create_test_roles(db_connection):
    with db_connection.cursor() as cur:
        for role in GRANT_ROLES:
            cur.execute(f"""
                DO $$ BEGIN
                    CREATE ROLE "{role}";
                EXCEPTION WHEN duplicate_object THEN NULL;
                END $$;
            """)
    db_connection.commit()
    yield


PRODUCTION_EXTERNAL_SOURCES_CONFIG = "my_dbt_project/external_sources.yml"


TEST_FOLDER_ID = "FAKE_folder_id_123"


def production_source(name: str) -> dict:
    """Production settings of an external source."""
    config = yaml.safe_load(open(PRODUCTION_EXTERNAL_SOURCES_CONFIG))
    return next(s for s in config["sources"] if s["name"] == name)


def classification_test_source() -> dict:
    """Production classification source settings."""
    return production_source("ome_dictionnaire_marques_secteurs")


def brand_inventory_test_source() -> dict:
    """Production brand inventory source settings."""
    return production_source("inventaire_des_marques")


def programmes_test_source() -> dict:
    """Production programs grids source settings."""
    return production_source("programmes")


def advertiser_inventory_test_source() -> dict:
    """Production advertiser inventory (media agencies) source settings."""
    return production_source("inventaire_des_annonceurs")


def cas_de_mesinfo_test_source() -> dict:
    """Production settings of the misinformation cases / targets / ad categories source."""
    return production_source("cas_de_mesinfo")


# validated misinformation cases of the labelstudio seeds (see test_cas_de_mesinformation)
CAS_FRANCEINFOTV = "70ff0eebb0d606feacde156e1584139ef1bea0d3a5f6b100dec9cb437617a23a"
CAS_SUD_RADIO = "8c3c2001a96d3c2e2ede323a6115fd7948229baa56385f69cfbaa5555f0a13e0"
CAS_EUROPE1 = "000dee7a4b8ef6cd99d8f9b58dc85505ddcee214fc7f756b569f4d1477e52c5a"
CAS_TARGET_HEADERS = [
    "ENR", "Prix élec.", "Nucléaire", "Fossiles", "VE", "Thermique", "Politiques auto", "Aérien",
    "Vélo / mobilités douces", "Train / collectifs", "Rénovation", "Clim", "Élevage", "Pesticides / irrigation",
    "Science", "Messagers", "Rôle FR / politiques",
]


def cas_affirmation_row(affirmation_id: str, cas: str, targets: dict[str, str]) -> list[str]:
    """A row of the tab 1_affirmations: one column per target, then columns left out by the download."""
    return (
        [affirmation_id, cas, "2025-04-05", "France Info TV", "Pytest émission", "invité", f"affirmation {affirmation_id}"]
        + [targets.get(h, "") for h in CAS_TARGET_HEADERS]
        + ["VE", "oui", "transcription not downloaded", f"explication {affirmation_id}", "https://example.org"]
    )


def fake_fetch(sheets: dict[str, list[list]], source: dict | None = None):
    """Stands for the Google Drive / Sheets API calls: returns the rows the API would return."""
    def fetch(folder_id, spreadsheet_name):
        assert folder_id == TEST_FOLDER_ID
        assert spreadsheet_name == (source or classification_test_source())["spreadsheet"]
        return sheets
    return fetch


@pytest.fixture(scope="module")
def create_advertising_tables(db_connection):
    """The advertising tables are created by alembic in production, which the dbt CI job
    does not run: create them here (same columns as postgres/schemas/advertising/models.py)
    with a few test rows, dated 2000-01-01 to not mix with real data in a local database."""
    with db_connection.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS advertising")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS advertising.ad (
                id text PRIMARY KEY,
                first_detection_date timestamp NOT NULL,
                duration_sec double precision NOT NULL,
                chunks json NOT NULL,
                fragment_type varchar NOT NULL,
                transcript text,
                prediction json,
                prediction_status varchar,
                prediction_confidence double precision,
                predicted_sector varchar,
                predicted_product_category varchar,
                predicted_brand varchar,
                prediction_method varchar
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS advertising.ad_occurrence (
                id text PRIMARY KEY,
                deleted_at timestamp,
                occurrence_date timestamp NOT NULL,
                channel_name varchar NOT NULL,
                ad_id text REFERENCES advertising.ad (id)
            )
        """)
        # read by the Metabase queries only (written by the screenshots job, not by dbt)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS advertising.ad_screenshot (
                target_type varchar NOT NULL,
                target_id text NOT NULL,
                ad_id text NOT NULL,
                status varchar NOT NULL,
                source varchar,
                image_url text,
                frame_offsets_sec double precision[],
                nb_frames integer,
                details json,
                created_at timestamp NOT NULL DEFAULT now(),
                updated_at timestamp NOT NULL DEFAULT now(),
                PRIMARY KEY (target_type, target_id)
            )
        """)
        # soft delete of an ad (s04_consolidation/e02_manual_corrections), read by ad_keyword_overlap
        cur.execute("ALTER TABLE advertising.ad ADD COLUMN IF NOT EXISTS deleted_at timestamp")
        cur.execute("DELETE FROM advertising.ad_occurrence WHERE id LIKE 'pytest_%' OR id LIKE 'mesinfo_pytest_%' OR id LIKE 'program_pytest_%' OR id LIKE 'emission_pytest_%' OR id LIKE 'keyword_pytest_%' OR id LIKE 'sponsor_pytest_%'")
        cur.execute("DELETE FROM advertising.ad WHERE id LIKE 'pytest_%' OR id LIKE 'keyword_pytest_%'")
        cur.execute("""
            INSERT INTO advertising.ad (
                id, first_detection_date, duration_sec, chunks, fragment_type,
                prediction_status, predicted_sector, predicted_product_category, predicted_brand, prediction
            ) VALUES
                -- product of the ad_type entry, trimmed
                ('pytest_ad_1', '2000-01-01', 30, '[]', 'AD', 'subcat_done', 'PYTEST_AUTO', 'PYTEST_AUTO_EV', 'Pytest Škoda',
                 '[{"stage": "ad_type", "raw_response": {"brand_name": "Škoda", "product_name": " Pytest Enyaq ", "product_type": "SUV électrique"}},
                   {"stage": "dict_match", "product_name": "not this one"}]'),
                -- "null" answered as text: no product
                ('pytest_ad_2', '2000-01-01', 20, '[]', 'AD', 'dict_tier1', 'PYTEST_FOOD', NULL, 'Pytest Biscuits',
                 '[{"stage": "ad_type", "raw_response": {"product_name": "null", "product_type": "biscuits"}}]'),
                ('pytest_ad_3', '2000-01-01', 10, '[]', 'AD', 'pending', NULL, NULL, 'Pytest Škoda', NULL),
                -- classified, then corrected by hand to another content type: left out of publicites
                ('pytest_other', '2000-01-01', 15, '[]', 'OTHER', 'subcat_done', 'PYTEST_FOOD', NULL, 'Pytest Biscuits', NULL),
                -- sponsorship rules (macros/sponsorship_slot.sql), occurrences of 2000 (no program, no keyword);
                -- prediction not a list (old rows): no product
                ('pytest_ad_sponsor', '2000-01-01', 8, '[]', 'AD', 'subcat_done', 'PYTEST_FOOD', NULL, 'Pytest Biscuits',
                 '{"product_name": "not a list"}')
        """)
        cur.execute("""
            INSERT INTO advertising.ad_occurrence (id, deleted_at, occurrence_date, channel_name, ad_id) VALUES
                -- tunnel 1: 10:00:00 -> 10:00:52
                ('pytest_occ_1', NULL, '2000-01-01 10:00:00', 'arte', 'pytest_ad_1'),
                ('pytest_occ_1_duplicate', NULL, '2000-01-01 10:00:00', 'arte', 'pytest_ad_1'),
                ('pytest_occ_2', NULL, '2000-01-01 10:00:32', 'arte', 'pytest_ad_2'),
                ('pytest_occ_3_overlap', NULL, '2000-01-01 10:00:35', 'arte', 'pytest_ad_3'),
                -- deleted: ignored
                ('pytest_occ_deleted', '2000-01-02', '2000-01-01 10:30:00', 'arte', 'pytest_ad_1'),
                -- tunnel 2: 11:00:00 -> 11:00:30
                ('pytest_occ_4', NULL, '2000-01-01 11:00:00', 'arte', 'pytest_ad_1'),
                -- OTHER fragment: ignored by tunnels
                ('pytest_occ_other', NULL, '2000-01-01 12:00:00', 'arte', 'pytest_other'),
                -- 21:05 Paris (summer, UTC+2) on france2: a sponsorship, the same spot on tf1 stays an ad
                ('sponsor_pytest_sponsor_night_fr2', NULL, '2000-07-03 19:05:00', 'france2', 'pytest_ad_sponsor'),
                ('sponsor_pytest_sponsor_night_tf1', NULL, '2000-07-03 12:00:00', 'tf1', 'pytest_ad_sponsor'),
                -- 20:30 Paris (winter, UTC+1) on fr3-idf, 19:30 UTC
                ('sponsor_pytest_sponsor_winter', NULL, '2000-01-03 19:30:00', 'fr3-idf', 'pytest_ad_sponsor'),
                -- france24, midday
                ('sponsor_pytest_sponsor_f24', NULL, '2000-01-03 12:00:00', 'france24', 'pytest_ad_sponsor'),
                -- 19:59:50 Paris (winter) on france2 and 21:00 on tf1: an ad
                ('sponsor_pytest_before_20h', NULL, '2000-01-03 18:59:50', 'france2', 'pytest_ad_sponsor'),
                ('sponsor_pytest_tf1_night', NULL, '2000-01-03 20:00:00', 'tf1', 'pytest_ad_sponsor'),
                -- 21:00 Paris on france2 but deleted: ignored
                ('sponsor_pytest_deleted_night', '2000-01-04', '2000-01-03 20:00:00', 'france2', 'pytest_ad_sponsor'),
                ('sponsor_pytest_deleted_night_tf1', NULL, '2000-01-03 13:00:00', 'tf1', 'pytest_ad_sponsor')
        """)
        # next to the validated misinformation of the labelstudio seeds (not prefixed pytest_,
        # to leave the other advertising tests as they are)
        cur.execute("""
            INSERT INTO advertising.ad_occurrence (id, deleted_at, occurrence_date, channel_name, ad_id) VALUES
                -- 30 min after a 'Correct' misinformation (2025-04-05 13:08)
                ('mesinfo_pytest_near', NULL, '2025-04-05 13:38:00', 'franceinfotv', 'pytest_ad_1'),
                -- between two 'Correct' ones (2025-04-02 09:10 and 2025-04-06 07:10): the nearest
                ('mesinfo_pytest_between', NULL, '2025-04-04 09:10:00', 'sud-radio', 'pytest_ad_1'),
                -- annotated twice (2025-04-10 04:54): the first annotation only
                ('mesinfo_pytest_two_versions', NULL, '2025-04-10 05:00:00', 'lci', 'pytest_ad_1'),
                -- only an 'Incorrect' one (2025-06-12 20:34)
                ('mesinfo_pytest_incorrect', NULL, '2025-06-12 20:40:00', 'itele', 'pytest_ad_1'),
                -- 15 days after the nearest 'Correct' one: out of the window
                ('mesinfo_pytest_out_of_window', NULL, '2025-04-20 13:08:00', 'franceinfotv', 'pytest_ad_1'),
                -- deleted: ignored
                ('mesinfo_pytest_deleted', '2025-04-06', '2025-04-05 13:10:00', 'franceinfotv', 'pytest_ad_1')
        """)
        # around the france2 programs of Monday 2025-04-07 (Paris time, UTC+2), 30 s tunnels
        cur.execute("""
            INSERT INTO advertising.ad_occurrence (id, deleted_at, occurrence_date, channel_name, ad_id) VALUES
                -- 13:10 Paris: inside the JT 13h (13:00 - 13:40)
                ('program_pytest_inside', NULL, '2025-04-07 11:10:00', 'france2', 'pytest_ad_1'),
                -- 13:45 Paris: 5 min after the JT 13h, next program (19:55) out of the window
                ('program_pytest_after_news', NULL, '2025-04-07 11:45:00', 'france2', 'pytest_ad_1'),
                -- 19:50 Paris: JT 13h out of the window, 4 min 30 s before the JT 20h (19:55)
                ('program_pytest_before_news', NULL, '2025-04-07 17:50:00', 'france2', 'pytest_ad_1'),
                -- 13:39:50 Paris: starts in the JT 13h, ends after it
                ('program_pytest_overlap_end', NULL, '2025-04-07 11:39:50', 'france2', 'pytest_ad_1')
        """)
        # during the emissions of the Programmes test sheet (Paris time)
        cur.execute("""
            INSERT INTO advertising.ad_occurrence (id, deleted_at, occurrence_date, channel_name, ad_id) VALUES
                -- Monday 07:00 Paris (UTC+2): BFM Première (weekday, 06:00 - 08:30)
                ('emission_pytest_summer', NULL, '2025-04-07 05:00:00', 'bfmtv', 'pytest_ad_1'),
                -- Monday 07:00 Paris (UTC+1)
                ('emission_pytest_winter', NULL, '2025-01-06 06:00:00', 'bfmtv', 'pytest_ad_1'),
                -- Sunday 06:10 Paris: Nuit LCI of Saturday (23:30 - 06:30), in the Sunday program from 06:00
                ('emission_pytest_after_midnight', NULL, '2025-04-06 04:10:00', 'lci', 'pytest_ad_1'),
                -- Saturday 12:00 Paris: no bfmtv emission in the test sheet
                ('emission_pytest_none', NULL, '2025-04-05 10:00:00', 'bfmtv', 'pytest_ad_1'),
                -- Monday 08:29:50 Paris, 30 s tunnel: from BFM Première to Face à face (08:30)
                ('emission_pytest_transition', NULL, '2025-04-07 06:29:50', 'bfmtv', 'pytest_ad_1'),
                -- Monday 09:10 Paris: 10 min after Face à face (08:30 - 09:00), no emission after
                ('emission_pytest_after_end', NULL, '2025-04-07 07:10:00', 'bfmtv', 'pytest_ad_1')
        """)
        # around the arte keywords of the seed (segments of 2025-02-01 20:50 and 20:52 Paris, keyword timestamps in
        # UTC): "climatique" (direct) at 19:51:03.084, "responsable" (indirect, 3 themes) at 19:52:57.045,
        # "crue" (indirect) at 19:53:50.061
        cur.execute("""
            INSERT INTO advertising.ad (id, first_detection_date, duration_sec, chunks, fragment_type, prediction_status) VALUES
                ('keyword_pytest_sponsor', '2025-02-01', 4, '[]', 'SPONSORSHIP', 'not_ad'),
                ('keyword_pytest_jingle', '2025-02-01', 10, '[]', 'jingle', NULL),
                ('keyword_pytest_other', '2025-02-01', 30, '[]', 'OTHER', 'not_ad')
        """)
        cur.execute("""
            INSERT INTO advertising.ad_occurrence (id, deleted_at, occurrence_date, channel_name, ad_id) VALUES
                -- 19:51:00 -> 19:51:04: "climatique" said during the sponsorship
                ('keyword_pytest_sponsor', NULL, '2025-02-01 19:51:00', 'arte', 'keyword_pytest_sponsor'),
                -- 19:52:44 -> 19:52:54: "responsable" 3.045 s after this jingle, not classified yet
                ('keyword_pytest_jingle', NULL, '2025-02-01 19:52:44', 'arte', 'keyword_pytest_jingle'),
                -- 19:53:40 -> 19:54:10: "crue" during an OTHER fragment, ignored
                ('keyword_pytest_other', NULL, '2025-02-01 19:53:40', 'arte', 'keyword_pytest_other'),
                -- deleted occurrence over "climatique": ignored
                ('keyword_pytest_deleted', '2025-02-02', '2025-02-01 19:51:02', 'arte', 'keyword_pytest_jingle')
        """)
    db_connection.commit()
    yield


@pytest.fixture(scope="module")
def load_test_external_sources():
    """Same steps as entrypoints/dbt.sh (download, dbt seed, dbt test), with the Google API calls
    replaced by test rows."""
    os.environ["EXTERNAL_SOURCES_DRIVE_FOLDER"] = TEST_FOLDER_ID
    sheets = {
        # the API drops trailing empty cells
        "secteurs": [
            ["sector_code", "sector_label_fr", "sector_label_en", "classes_nice"],
            ["PYTEST_AUTO", "Automobile", "Cars", "12; 37; 39"],
            [" PYTEST_FOOD ", "Alimentation", "Food", "29"],
            ["001", "Code numérique", "Numeric code"],
            [],
        ],
        "catégories": [
            ["sector_code", "cat_code", "product_category_fr"],
            ["PYTEST_AUTO", "PYTEST_AUTO_EV", "Voiture électrique"],
            ["PYTEST_AUTO", "PYTEST_AUTO_ICE", "Voiture thermique"],
            ["PYTEST_FOOD", "PYTEST_FOOD_SNACK", "Snacks"],
        ],
        "Notes de version": [["version", "date", "note"], ["1", "2026-07-16", "v1"], ["2", "2026-09-25", "v2"]],
    }
    results = download_source(classification_test_source(), SEEDS_DIR, fetch=fake_fetch(sheets))
    assert results == {
        "ref_ome_secteurs": True,
        "ref_ome_categories": True,
        "ref_ome_notes_de_version": True,
    }
    brand_sheets = {
        "Marques": [
            [
                "marque", "entreprise", "e_statut", "societe_mere_ultime", "smu_statut",
                "actionnaire_maj_ultime", "amu_statut", "commentaires", "siren", "departement_siege_social",
                "pays_siege_social", "smu_pays", "smu_siren", "smu_departement",
            ],
            # same key as the predicted brand "Pytest Škoda": the verified row wins. SIREN and department
            # read as numbers by the sheet (leading zeros lost)
            [
                "PYTEST SKODA", "Pytest Volkswagen", "non vérifié", "Pytest Porsche SE", "vérifié",
                "Pytest Porsche Piëch", "non vérifié", "", "5520135", "1", "fr", "DE", "", "",
            ],
            ["pytest-škoda", "Pytest Wrong Company", "non vérifié", "Pytest Wrong Parent", "à vérifier"],
            # ultimate parent to check: not used, the company instead
            [
                "Pytest Biscuits", "Pytest Biscuits Company", "non vérifié", "Pytest Holding", "à vérifier", "",
                "", "", "552 081 317", "2a", "FR", "FR", "775670417", "75",
            ],
            # listed but company not filled in yet
            ["Pytest Brand Without Group"],
            # company to check: not used; numeric looking brand stays text
            ["1664", "Pytest Carlsberg", "à vérifier", "", "", "", "", "Kronenbourg"],
            # brand "null" (empty answer of the model proposed as a brand): left out (required_columns),
            # dbt seed would load it as NULL
            ["null", "null", "non vérifié", "", "", "", "", "titulaire INPI Null Solutions"],
        ],
        "_lisez-moi": [["note"], ["for humans only"]],
    }
    results = download_source(
        brand_inventory_test_source(), SEEDS_DIR, fetch=fake_fetch(brand_sheets, brand_inventory_test_source())
    )
    assert results == {"ref_inventaire_marques": True}
    emission_sheets = {
        "emissions-infos-en-continue": [
            ["channel_name", "emission", "presentation", "weekday", "start", "end", "rediffusion", "grid_start", "grid_end"],
            ["bfmtv", "BFM Première", "Pascale de La Tour du Pin, Mathieu Coache", "weekday", "06:00", "08:30"],
            ["bfmtv", "Face à face", "Apolline de Malherbe", "weekday", "08:30", "09:00"],
            # ends after the 6:00-23:00 program of the news channels, midnight written 24:00
            ["bfmtv", "BFM Grand Soir", "Maxime Switek", "1|2|3|4", "21:00", "24:00"],
            # starts before the program
            ["franceinfotv", "Reprise France 24", "", "*", "00:00", "06:30"],
            ["franceinfotv", "Le fil info", "Florence O'Kelly", "weekend", "09:00", "18:00"],
            ["lci", "La matinale LCI", "Jean-Baptiste Boursier", "weekday", "06:00", "08:25"],
            # from 2025-09-01: the itele program stays before
            ["itele", "Face à Michel Onfray", "Laurence Ferrari", " 6 ", "21:00", "22:00", "oui", "2025-09-01"],
            # Saturday night to Sunday morning: inside the Sunday program from 6:00
            ["lci", "Nuit LCI", "", "6", "23:30", "06:30"],
            # grid ended before the program_metadata grid (2023-04-01): no program
            ["lci", "Ancienne grille", "", "weekend", "12:00", "14:30", "non", "01/01/2020", "2022-12-31"],
            # channel not in program_metadata
            ["pytest-unknown", "Inconnue", "", "1", "10:00", "11:00"],
        ],
    }
    results = download_source(
        programmes_test_source(), SEEDS_DIR, fetch=fake_fetch(emission_sheets, programmes_test_source())
    )
    assert results == {"ref_programmes_emissions_infos_en_continue": True}
    agency_sheets = {
        "agence_entreprise": [
            [
                "entreprise", "agence_media", "groupe_agence", "fiabilite", "perimetre_geo", "perimetre_media",
                "autres_agences", "agence_precedente", "date_info", "verifie_le", "note", "source_1",
            ],
            # company of "Pytest Škoda" (Pytest Volkswagen), spelled differently: compared with name_key
            [
                "PYTEST VOLKSWAGEN", "Pytest Agence Groupe", "WPP", "confirmee", "Europe", "", "", "", "2025-11",
                "2026-11-04", "Pytest note", "https://example.org/pytest-vw",
            ],
            # company of "Pytest Biscuits"
            ["Pytest Biscuits Company", "Pytest Agence Biscuits", "Dentsu", "indice", "", "partiel"],
            # company without ads: no row in ad_brand_agencies
            ["Pytest Absente", "", "", "inconnue"],
        ],
        "_readme": [["note"], ["for humans only"]],
    }
    results = download_source(
        advertiser_inventory_test_source(), SEEDS_DIR,
        fetch=fake_fetch(agency_sheets, advertiser_inventory_test_source()),
    )
    assert results == {"ref_annonceurs_agence_entreprise": True}
    cas_sheets = {
        "Lisez-moi": [["Rattachement des cas"], ["for humans only"]],
        "0_cibles": [
            [
                "Code", "Cible", "Famille", "Catégorie OMÉ (rapport 2025)", "Ce qu'elle couvre", "Sens le plus courant",
                "Affirmations « attaque »", "Affirmations « défend »", "Cas concernés",
            ],
            ["VE", "Véhicule électrique", "Cible produit", "Solutions – Mobilité", "Voitures électriques", "attaque",
             "3", "1", "2"],
            ["VT", "Véhicule thermique et carburants", "Cible produit", "Solutions – Mobilité", "Diesel", "défend"],
            ["ELV", "Élevage, viande et lait", "Cible produit", "Solutions – Agriculture", "Élevage", "défend"],
        ],
        "1_affirmations": [
            ["id affirmation", "Identifiant du cas", "Date", "Chaîne", "Émission", "Locuteurs", "Affirmation"]
            + CAS_TARGET_HEADERS
            + ["Cibles par mots-clés (pour info)", "Accord avec les mots-clés", "Transcription du cas",
               "Explication (debunk)", "Extrait"],
            # attacks the electric vehicle, its reference direction: PYTEST_AUTO_EV attacked
            cas_affirmation_row("0", CAS_FRANCEINFOTV, {"VE": "attaque"}),
            # defends the combustion car (nothing attacked in the grid) and the electric one: PYTEST_AUTO_ICE
            # attacked through the grid row VE défend (not through VE attaque)
            cas_affirmation_row("1", CAS_FRANCEINFOTV, {"Thermique": "défend", "VE": "défend"}),
            # defends livestock farming: PYTEST_FOOD_SNACK attacked (plant-based substitutes)
            cas_affirmation_row("2", CAS_FRANCEINFOTV, {"Élevage": "défend"}),
            # spaces and case ignored: VE défend, PYTEST_AUTO_ICE attacked
            cas_affirmation_row("3", CAS_SUD_RADIO, {"VE": " Défend "}),
            # case not validated in Label Studio: in cas_categorie_visee only
            cas_affirmation_row("4", "pytest_cas_non_valide", {"VE": "attaque"}),
            # in the sheet, direction without any grid row: targets but no category
            cas_affirmation_row("5", CAS_EUROPE1, {"Thermique": "attaque"}),
        ],
        "3_grille_binaire": [
            [
                "Cible (code)", "Cible", "Famille", "Sens de référence", "Code catégorie", "Catégorie de pub", "Secteur",
                "Note fine (copie de l'onglet 2_grille)", "Produit visé (1 = attaqué)", "Analyse", "À discuter",
            ],
            ["VE", "Véhicule électrique", "Cible produit", "attaque", "PYTEST_AUTO_EV", "Voiture électrique",
             "Automobile", "-3", "1", "Gardé : cible directe."],
            ["VE", "Véhicule électrique", "Cible produit", "attaque", "PYTEST_AUTO_ICE", "Voiture thermique",
             "Automobile", "-1", "0", "Retiré : lien indirect."],
            # the same target in the other direction: defending the electric car attacks the combustion one
            ["VE", "Véhicule électrique", "Cible produit", "défend", "PYTEST_AUTO_ICE", "Voiture thermique",
             "Automobile", "-2", "1", "Gardé."],
            ["VT", "Véhicule thermique et carburants", "Cible produit", "défend", "PYTEST_AUTO_ICE",
             "Voiture thermique", "Automobile", "3", "0", "Retiré : la cible conforte ce produit."],
            ["ELV", "Élevage, viande et lait", "Cible produit", "défend", "PYTEST_FOOD_SNACK", "Snacks",
             "Alimentation", "-2", "1", "Gardé.", "oui"],
        ],
        # computed tabs, not downloaded
        "2_grille": [["Cible (code)", "Note"], ["VE", "-3"]],
        "2_matrice": [["Catégorie", "VE"], ["PYTEST_AUTO_EV", "-3"]],
        "3_matrice_binaire": [["Catégorie", "VE"], ["PYTEST_AUTO_EV", "1"]],
        "par_cas": [["Identifiant du cas", "Cibles"], [CAS_FRANCEINFOTV, "VE"]],
        "4_cas_categories": [["Identifiant du cas", "PYTEST_AUTO_EV"], [CAS_FRANCEINFOTV, "1"]],
    }
    results = download_source(
        cas_de_mesinfo_test_source(), SEEDS_DIR, fetch=fake_fetch(cas_sheets, cas_de_mesinfo_test_source())
    )
    assert results == {"ref_cas_cibles": True, "ref_cas_affirmations": True, "ref_cas_grille_binaire": True}
    # only the configured columns, renamed: no transcript
    with open(SEEDS_DIR / "ref_cas_affirmations.csv", encoding="utf-8") as f:
        header = next(csv.reader(f))
    assert header[:3] == ["affirmation_id", "task_aggregate_id", "affirmation"]
    assert header[-1] == "explication" and len(header) == 21
    # as entrypoints/dbt.sh: without --no-partial-parse, the column_types of the CSV files just written are ignored
    run_dbt_command(["seed", "--full-refresh", "--no-partial-parse", "--select", "path:seeds/ref"])
    run_dbt_command(["test", "--select", "path:seeds/ref"])
    yield
    os.environ.pop("EXTERNAL_SOURCES_DRIVE_FOLDER", None)
    for csv_file in SEEDS_DIR.glob("ref_*.csv"):
        csv_file.unlink()


@pytest.fixture(scope="module", autouse=True)
def run_analytics(create_test_roles, create_advertising_tables, load_test_external_sources):
    logging.info("Load the methodology seeds versioned in the repository, read by the Metabase dashboards.")
    run_dbt_command(["seed", "--full-refresh", "--select", "path:seeds/themes"])
    run_dbt_command(["test", "--select", "path:seeds/themes"])
    logging.info("Run dbt for the thematics model once before related tests.")
    run_dbt_command(
        [
            "run",
            "--exclude",
            "task_global_completion",
            "--exclude",
            "environmental_shares_with_desinfo_counts",
            "--exclude",
            "path:models/advertising",
            "--exclude",
            "cas_de_mesinformation",
            "--exclude",
            "cas_affirmation_cible",
            "--exclude",
            "cas_categorie_visee",
            "--exclude",
            "publicites",
            "--exclude",
            "emission_jour",
            "--exclude",
            "pub_annonceur_emission_jour",
            "--exclude",
            "path:models/curated",
            "--full-refresh",
        ]
    )
    logging.info("pytest running dbt task_global_completion")
    run_dbt_command(
        [
            "run",
            "--select",
            "task_global_completion",
            "--select",
            "environmental_shares_with_desinfo_counts",
            "--target",
            "analytics",
            "--full-refresh",
        ]
    )
    logging.info("pytest running dbt advertising models, after the analytics tables they read")
    run_dbt_command(
        [
            "run",
            "--select",
            "path:models/advertising",
            "--select",
            "cas_affirmation_cible",
            "--select",
            "cas_categorie_visee",
            "--select",
            "cas_de_mesinformation",
            "--select",
            "publicites",
            "--select",
            "emission_jour",
            "--select",
            "pub_annonceur_emission_jour",
            # the advertising test rows are dated 2000-01-01, before the real analysis start date, the keywords
            # of the seed are in 2025
            "--vars",
            '{"ad_analysis_start_date": "2000-01-01", "ad_keyword_start_date": "2025-01-01"}',
            "--full-refresh",
        ]
    )
    logging.info("pytest running the curated models, last as in entrypoints/dbt.sh, then their dbt tests")
    run_dbt_command(["run", "--select", "path:models/curated", "--full-refresh"])
    run_dbt_command(["test", "--select", "path:models/curated"])


def test_task_global_completion(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT
                "analytics"."task_global_completion"."task_completion_aggregate_id",
                "analytics"."task_global_completion"."country",
                "analytics"."task_global_completion"."data_item_channel_name",
                "analytics"."task_global_completion"."mesinfo_choice",
                "analytics"."task_global_completion"."sum_duration_minutes"
            FROM analytics.task_global_completion
            ORDER BY analytics.task_global_completion.task_completion_aggregate_id
            LIMIT 1
        """)
        row = cur.fetchone()

    expected = (
        "0e7ee7f70a223e21b10c0dad27464bebb8cc6a7f4bd5f5b7746c661a44ec7b45",
        "france",
        "europe1",
        "Correct",
        None,
    )

    assert row == expected, f"Unexpected values: {row}"

def test_environmental_shares_desinfo(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT
                "analytics"."environmental_shares_with_desinfo_counts"."start",
                "analytics"."environmental_shares_with_desinfo_counts"."channel_name",
                "analytics"."environmental_shares_with_desinfo_counts"."sum_duration_minutes",
                "analytics"."environmental_shares_with_desinfo_counts"."weekly_perc_climat",
                "analytics"."environmental_shares_with_desinfo_counts"."total_mesinfo"
            FROM analytics.environmental_shares_with_desinfo_counts
            ORDER BY analytics.environmental_shares_with_desinfo_counts.start
            LIMIT 1
        """)
        row = cur.fetchone()
    expected = (
        datetime.datetime(2025, 1, 27, 0, 0),
        "arte",
        65,
        0.13846153846153847,
        0,
    )
    assert row == expected


def test_program(db_connection):
    """The emissions of the test sheet, cut to the monitored programs they overlap (6:00 - 23:00)."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT channel_name, emission, ARRAY_AGG(weekday ORDER BY weekday), MIN(start), MIN("end"),
                MIN(emission_start), MIN(emission_end), MIN(duration_minutes), MIN(grid_start), MAX(grid_end),
                MIN(channel_program), BOOL_AND(rediffusion), COUNT(DISTINCT id)
            FROM analytics.program
            WHERE emission_id IS NOT NULL
            GROUP BY channel_name, emission
            ORDER BY channel_name, emission
        """)
        rows = cur.fetchall()
    program_start, no_end = datetime.date(2023, 4, 1), datetime.date(2100, 1, 1)
    news = "Information en continu"
    # one row per emission, day and program; Ancienne grille (before the program grid) and the channel
    # not in program_metadata left out
    assert rows == [
        # 21:00 - 24:00 cut at the end of the program
        ("bfmtv", "BFM Grand Soir", [1, 2, 3, 4], "21:00", "23:00", "21:00", "24:00", 120, program_start, no_end, news, False, 4),
        ("bfmtv", "BFM Première", [1, 2, 3, 4, 5], "06:00", "08:30", "06:00", "08:30", 150, program_start, no_end, news, False, 5),
        ("bfmtv", "Face à face", [1, 2, 3, 4, 5], "08:30", "09:00", "08:30", "09:00", 30, program_start, no_end, news, False, 5),
        ("franceinfotv", "Le fil info", [6, 7], "09:00", "18:00", "09:00", "18:00", 540, program_start, no_end, news, False, 2),
        # 00:00 - 06:30 cut at the start of the program
        ("franceinfotv", "Reprise France 24", [1, 2, 3, 4, 5, 6, 7], "06:00", "06:30", "00:00", "06:30", 30, program_start, no_end, news, False, 7),
        ("itele", "Face à Michel Onfray", [6], "21:00", "22:00", "21:00", "22:00", 60, datetime.date(2025, 9, 1), no_end, news, True, 1),
        ("lci", "La matinale LCI", [1, 2, 3, 4, 5], "06:00", "08:25", "06:00", "08:25", 145, program_start, no_end, news, False, 5),
        # Saturday 23:30 - Sunday 06:30: in the Sunday program only
        ("lci", "Nuit LCI", [7], "06:00", "06:30", "23:30", "06:30", 30, program_start, no_end, news, False, 1),
    ]


def test_program_grid(db_connection):
    """Every row has its program of program_metadata, split into emissions when they are known."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT channel_name, emission_id IS NOT NULL, weekday, MIN(grid_start), MAX(grid_end)
            FROM analytics.program
            WHERE channel_name IN ('bfmtv', 'itele')
            GROUP BY channel_name, emission_id IS NOT NULL, weekday
            ORDER BY channel_name, emission_id IS NOT NULL, weekday
        """)
        rows = cur.fetchall()
        cur.execute("""
            SELECT
                (SELECT COUNT(*) FROM analytics.program WHERE channel_name = 'france2' AND emission_id IS NULL),
                (SELECT COUNT(*) FROM analytics.program WHERE channel_name = 'france2'),
                (SELECT COUNT(*) FROM program_metadata WHERE channel_name = 'france2')
        """)
        france2_counts = cur.fetchone()
        cur.execute("""
            SELECT label FROM analytics.program
            WHERE channel_name = 'bfmtv' AND emission = 'BFM Première' AND weekday = 1
            UNION ALL
            SELECT label FROM analytics.program
            WHERE channel_name = 'itele' AND emission = 'Face à Michel Onfray'
            UNION ALL
            SELECT DISTINCT label FROM analytics.program
            WHERE channel_name = 'france2' AND channel_program = 'JT 13h'
        """)
        labels = cur.fetchall()
    program_start, no_end = datetime.date(2023, 4, 1), datetime.date(2100, 1, 1)
    # one program_metadata row per day (2023-04-01 -> 2100-01-01)
    assert rows == (
        # bfmtv: no emission on the weekend in the test sheet, the program is not split
        [("bfmtv", False, day, program_start, no_end) for day in [6, 7]]
        + [("bfmtv", True, day, program_start, no_end) for day in [1, 2, 3, 4, 5]]
        # itele on Saturday: split from the first day of its emissions only (2025-09-01)
        + [
            ("itele", False, day, program_start, datetime.date(2025, 8, 31) if day == 6 else no_end)
            for day in [1, 2, 3, 4, 5, 6, 7]
        ]
        + [("itele", True, 6, datetime.date(2025, 9, 1), no_end)]
    )
    # no emission: the programs as they are
    assert france2_counts[0] == france2_counts[1] == france2_counts[2] > 0
    assert labels == [
        ("Information en continu / BFM Première (Pascale de La Tour du Pin, Mathieu Coache)",),
        ("Information en continu / Face à Michel Onfray (Laurence Ferrari) [rediffusion]",),
        ("JT 13h",),
    ]


def test_publicites_emissions(db_connection):
    """Programs of analytics.program (here the emissions) before / after the ad tunnel of each occurrence."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT occurrence_id, inside_program, program_before, program_before_gap_sec,
                program_after, program_after_gap_sec
            FROM analytics.publicites
            WHERE occurrence_id LIKE 'emission_pytest_%'
            ORDER BY occurrence_id
        """)
        rows = cur.fetchall()
    bfm_premiere = "Information en continu / BFM Première (Pascale de La Tour du Pin, Mathieu Coache)"
    face_a_face = "Information en continu / Face à face (Apolline de Malherbe)"
    # occurrence_date in UTC, grids in Paris time (summer and winter time)
    assert rows == [
        ("emission_pytest_after_end", False, face_a_face, 600, None, None),
        # Nuit LCI of Saturday, ending Sunday 06:30
        ("emission_pytest_after_midnight", True, "Information en continu / Nuit LCI", 0, None, None),
        # no bfmtv emission on Saturday in the test sheet: the program, not split
        ("emission_pytest_none", True, "Information en continu", 0, None, None),
        ("emission_pytest_summer", True, bfm_premiere, 0, None, None),
        # in progress before, starting during the tunnel after
        ("emission_pytest_transition", False, bfm_premiere, 0, face_a_face, 0),
        ("emission_pytest_winter", True, bfm_premiere, 0, None, None),
    ]
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT b.emission, b.presentation, a.emission
            FROM analytics.publicites p
            JOIN analytics.program b ON b.id = p.program_before_id
            JOIN analytics.program a ON a.id = p.program_after_id
            WHERE p.occurrence_id = 'emission_pytest_transition'
        """)
        # the other columns of the programs through their id
        assert cur.fetchall() == [("BFM Première", "Pascale de La Tour du Pin, Mathieu Coache", "Face à face")]


def test_cas_de_mesinformation(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT data_item_channel_name, data_item_start, mesinfo_choice, "Annotation Version", channel_title,
                infocontinue, program
            FROM analytics.cas_de_mesinformation
            ORDER BY data_item_start
        """)
        rows = cur.fetchall()
        cur.execute("""
            SELECT COUNT(*)
            FROM analytics.task_global_completion
            WHERE mesinfo_choice = 'Correct' AND "Annotation Version" = 1
        """)
        expected_count = cur.fetchone()[0]
    # the first annotation of the validated misinformation only ('Correct,Incorrect' and 'Incorrect' left out)
    assert len(rows) == expected_count == 5
    assert all(r[2:4] == ("Correct", 1) for r in rows)
    # data_item_start in UTC, grids in Paris time: an emission of the test sheet, else a program of program_metadata
    assert [(r[0], r[1], r[4], r[5], r[6]) for r in rows] == [
        # Wednesday 11:10 Paris: Mettez-vous d'accord (10:40 - 12:00)
        ("sud-radio", datetime.datetime(2025, 4, 2, 9, 10), "Sud Radio", False, "Mettez-vous d'accord"),
        # Saturday 15:08 Paris: Le fil info (weekend, 09:00 - 18:00)
        ("franceinfotv", datetime.datetime(2025, 4, 5, 13, 8), "France Info TV", True,
            "Information en continu / Le fil info (Florence O'Kelly)"),
        # Sunday 09:10 Paris: Le Grand Matin Week-end (07:00 - 09:20)
        ("sud-radio", datetime.datetime(2025, 4, 6, 7, 10), "Sud Radio", False, "Le Grand Matin Week-end"),
        # Thursday 06:54 Paris: La matinale LCI (weekday, 06:00 - 08:25)
        ("lci", datetime.datetime(2025, 4, 10, 4, 54), "LCI", True,
            "Information en continu / La matinale LCI (Jean-Baptiste Boursier)"),
        # Tuesday 07:20 Paris: Europe 1 Matin (07:00 - 09:00)
        ("europe1", datetime.datetime(2025, 6, 10, 5, 20), "Europe 1", False, "Europe 1 Matin"),
    ]



def test_emission_jour(db_connection):
    """Airtime of the grid and validated misinformation cases per emission and program day."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT emission_cle, jour, nb_diffusions, volume_heures
            FROM public.emission_jour
            WHERE channel_name = 'bfmtv' AND jour = '2025-04-07'
        """)
        volumes = {(r[0], r[1]): (r[2], float(r[3])) for r in cur.fetchall()}
        cur.execute("""
            SELECT emission_cle, jour, nb_cas
            FROM public.emission_jour
            WHERE nb_cas > 0
        """)
        cas = sorted(cur.fetchall())
    monday = datetime.date(2025, 4, 7)
    # Monday: the emissions of the test sheet, 21:00 - 24:00 cut at the end of the program (23:00)
    assert volumes[("bfmtv|émission|BFM Première|false", monday)] == (1, 2.5)
    assert volumes[("bfmtv|émission|Face à face|false", monday)] == (1, 0.5)
    assert volumes[("bfmtv|émission|BFM Grand Soir|false", monday)] == (1, 2.0)
    # the 5 validated misinformation cases of the labelstudio seeds, matched on time (see test_cas_de_mesinformation)
    assert cas == [
        ("europe1|programme|Europe 1 Matin|false", datetime.date(2025, 6, 10), 1),
        ("franceinfotv|émission|Le fil info|false", datetime.date(2025, 4, 5), 1),
        ("lci|émission|La matinale LCI|false", datetime.date(2025, 4, 10), 1),
        ("sud-radio|programme|Le Grand Matin Week-end|false", datetime.date(2025, 4, 6), 1),
        ("sud-radio|programme|Mettez-vous d'accord|false", datetime.date(2025, 4, 2), 1),
    ]



def test_cas_de_mesinformation_emission(db_connection):
    """Emission and program day of each case, the ones counted in emission_jour.nb_cas."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT emission_cle, jour_programme, COUNT(*)
            FROM analytics.cas_de_mesinformation
            WHERE emission_cle IS NOT NULL
            GROUP BY emission_cle, jour_programme
            ORDER BY emission_cle, jour_programme
        """)
        par_emission = cur.fetchall()
        cur.execute("""
            SELECT emission_cle, jour, nb_cas
            FROM public.emission_jour
            WHERE nb_cas > 0
            ORDER BY emission_cle, jour
        """)
        assert cur.fetchall() == par_emission
        # the 5 cases are all in an emission or a program of the test grids
        assert sum(r[2] for r in par_emission) == 5


def test_cas_categorie_visee(db_connection):
    """Ad categories attacked by the claims of the cases: same target and same direction as a row of the binary grid
    of the Cas_de_mesinfo sheet with produit_vise = 1."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT affirmation_id, cible_code, sens, est_sens_reference
            FROM analytics.cas_affirmation_cible
            ORDER BY affirmation_id, cible_code
        """)
        assert cur.fetchall() == [
            ("0", "VE", "attaque", True),
            ("1", "VE", "défend", False),
            ("1", "VT", "défend", True),
            ("2", "ELV", "défend", True),
            ("3", "VE", "défend", False),
            ("4", "VE", "attaque", True),
            ("5", "VT", "attaque", False),
        ]
        cur.execute("""
            SELECT task_aggregate_id, cat_code, categorie, secteur, cibles, cibles_sens, nb_affirmations
            FROM analytics.cas_categorie_visee
            ORDER BY task_aggregate_id, cat_code
        """)
        assert cur.fetchall() == [
            (CAS_FRANCEINFOTV, "PYTEST_AUTO_EV", "Voiture électrique", "Automobile", ["VE"], ["VE attaque"], 1),
            # VE défend only: not through the row VE attaque of PYTEST_AUTO_ICE (produit_vise = 0)
            (CAS_FRANCEINFOTV, "PYTEST_AUTO_ICE", "Voiture thermique", "Automobile", ["VE"], ["VE défend"], 1),
            (CAS_FRANCEINFOTV, "PYTEST_FOOD_SNACK", "Snacks", "Alimentation", ["ELV"], ["ELV défend"], 1),
            (CAS_SUD_RADIO, "PYTEST_AUTO_ICE", "Voiture thermique", "Automobile", ["VE"], ["VE défend"], 1),
            ("pytest_cas_non_valide", "PYTEST_AUTO_EV", "Voiture électrique", "Automobile", ["VE"], ["VE attaque"], 1),
        ]
        cur.execute("""
            SELECT task_aggregate_id, cibles, cibles_sens, categories_visees
            FROM analytics.cas_de_mesinformation
            WHERE task_aggregate_id IN (%s, %s, %s)
            ORDER BY task_aggregate_id
        """, (CAS_FRANCEINFOTV, CAS_SUD_RADIO, CAS_EUROPE1))
        assert cur.fetchall() == [
            # in the sheet without any attacked category: empty, not NULL
            (CAS_EUROPE1, ["VT"], ["VT attaque"], []),
            (CAS_FRANCEINFOTV, ["ELV", "VE", "VT"], ["ELV défend", "VE attaque", "VE défend", "VT défend"],
             ["PYTEST_AUTO_EV", "PYTEST_AUTO_ICE", "PYTEST_FOOD_SNACK"]),
            (CAS_SUD_RADIO, ["VE"], ["VE défend"], ["PYTEST_AUTO_ICE"]),
        ]
        # the cases not in the sheet: NULL
        cur.execute("""
            SELECT COUNT(*) FROM analytics.cas_de_mesinformation
            WHERE cibles IS NULL AND cibles_sens IS NULL AND categories_visees IS NULL
        """)
        assert cur.fetchone()[0] == 2


def test_emission_jour_environment(db_connection):
    """Keyword segments to the emission of their ingestion program on the air, within the ingestion margins."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT id FROM public.program_metadata
            WHERE channel_name = 'bfmtv' AND weekday = 1 AND channel_program = 'Information en continu'
        """)
        programs = cur.fetchall()
        assert len(programs) == 1
        # Monday 2025-04-07, Paris times (the keywords seed loads start without time zone, in Paris time)
        cur.execute("""
            INSERT INTO public.keywords (id, channel_name, program_metadata_id, country, start, number_of_keywords)
            VALUES
                -- BFM Première (06:00 - 08:30): 9 windows of 20 s
                ('pytest_env_premiere', 'bfmtv', %(program)s, 'france', '2025-04-07 07:00', 9),
                -- Face à face (08:30 - 09:00)
                ('pytest_env_face', 'bfmtv', %(program)s, 'france', '2025-04-07 08:33', 3),
                -- 3 min after BFM Grand Soir (21:00 - 23:00): ingestion margin
                ('pytest_env_margin', 'bfmtv', %(program)s, 'france', '2025-04-07 23:03', 6),
                -- 12:00: no emission of the program within 6 min in the test sheet, left out
                ('pytest_env_gap', 'bfmtv', %(program)s, 'france', '2025-04-07 12:00', 30),
                -- without program id nor channel_program: left out, like in the dashboards
                ('pytest_env_no_program', 'bfmtv', NULL, 'france', '2025-04-07 07:10', 30)
        """, {"program": programs[0][0]})
    db_connection.commit()
    try:
        run_dbt_command(["run", "--select", "emission_jour", "--full-refresh"])  # older keyword segments: full refresh
        with db_connection.cursor() as cur:
            cur.execute("""
                SELECT emission_cle, env_heures
                FROM public.emission_jour
                WHERE channel_name = 'bfmtv' AND jour = '2025-04-07' AND env_heures > 0
            """)
            env = {r[0]: round(float(r[1]) * 3600) for r in cur.fetchall()}
    finally:
        with db_connection.cursor() as cur:
            cur.execute("DELETE FROM public.keywords WHERE id LIKE 'pytest_env_%'")
        db_connection.commit()
        run_dbt_command(["run", "--select", "emission_jour", "--full-refresh"])  # older keyword segments: full refresh
    # in seconds
    assert env == {
        "bfmtv|émission|BFM Première|false": 180,
        "bfmtv|émission|Face à face|false": 60,
        "bfmtv|émission|BFM Grand Soir|false": 120,
    }


def test_emission_jour_themes_legacy_segments_and_capture(db_connection):
    """A segment without program_metadata_id (before 2025) goes to the program of its channel_program, like the
    dashboards; the time of each subject; chaine_captee: a channel without capture nor segment that day."""
    with db_connection.cursor() as cur:
        cur.execute("""
            INSERT INTO public.keywords (id, channel_name, program_metadata_id, channel_program, country, start,
                number_of_keywords, number_of_keywords_climat, number_of_keywords_biodiversite,
                number_of_changement_climatique_constat)
            VALUES ('pytest_env_legacy', 'bfmtv', NULL, 'Information en continu', 'france', '2025-04-07 07:20',
                4, 3, 2, 1)
        """)
    db_connection.commit()
    try:
        run_dbt_command(["run", "--select", "emission_jour", "--full-refresh"])  # older keyword segments: full refresh
        with db_connection.cursor() as cur:
            cur.execute("""
                SELECT env_heures, climat_heures, biodiversite_heures, climat_constat_heures, ressources_heures,
                    chaine_captee
                FROM public.emission_jour
                WHERE emission_cle = 'bfmtv|émission|BFM Première|false' AND jour = '2025-04-07'
            """)
            row = cur.fetchone()
            cur.execute("""
                SELECT DISTINCT chaine_captee FROM public.emission_jour
                WHERE channel_name = 'tf1' AND jour = '2025-04-07'
            """)
            tf1 = cur.fetchall()
    finally:
        with db_connection.cursor() as cur:
            cur.execute("DELETE FROM public.keywords WHERE id = 'pytest_env_legacy'")
        db_connection.commit()
        run_dbt_command(["run", "--select", "emission_jour", "--full-refresh"])  # older keyword segments: full refresh
    # in seconds; the subjects of a 20 s window do not add up to the environment
    assert [round(float(v) * 3600) for v in row[:5]] == [80, 60, 40, 20, 0]
    assert row[5] is True
    assert tf1 == [(False,)]


def test_pub_annonceur_emission_jour(db_connection):
    """Seconds of ads around each emission: whole tunnel inside, else half before / half after within 15 min."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT emission_cle, jour, marque, entreprise, groupe, pub_secondes, nb_occurrences, secteur
            FROM advertising.pub_annonceur_emission_jour
            WHERE channel_name IN ('bfmtv', 'france2') OR (channel_name = 'lci' AND jour = '2025-04-06')
        """)
        rows = sorted((r[0], r[1], r[2], r[3], r[4], float(r[5]), r[6]) for r in cur.fetchall())
        cur.execute("""
            SELECT DISTINCT secteur, categorie
            FROM advertising.pub_annonceur_emission_jour
            WHERE channel_name IN ('bfmtv', 'france2') OR (channel_name = 'lci' AND jour = '2025-04-06')
        """)
        # sector and category of the predicted brand's ad (PYTEST_AUTO / PYTEST_AUTO_EV, labelled in the ref_ome
        # seeds)
        assert cur.fetchall() == [("Automobile", "Voiture électrique")]
    # predicted brand "Pytest Škoda", spelled as in ad_brands
    brand, company, parent = "PYTEST SKODA", "Pytest Volkswagen", "Pytest Porsche SE"
    monday = datetime.date(2025, 4, 7)
    # the emission_pytest_* and program_pytest_* occurrences of 30 s (see test_publicites_emissions /
    # test_publicites_programs)
    assert rows == [
        # winter time
        ("bfmtv|programme|Information en continu|false", datetime.date(2025, 4, 5), brand, company, parent, 30.0, 1),
        ("bfmtv|émission|BFM Première|false", datetime.date(2025, 1, 6), brand, company, parent, 30.0, 1),
        # inside + half of the transition to Face à face
        ("bfmtv|émission|BFM Première|false", monday, brand, company, parent, 45.0, 2),
        # half of the transition + 10 min after the end, within the 15 min window
        ("bfmtv|émission|Face à face|false", monday, brand, company, parent, 45.0, 2),
        # inside, 5 min after the end, overlapping the end
        ("france2|programme|JT 13h|false", monday, brand, company, parent, 90.0, 3),
        # 4 min 30 s before
        ("france2|programme|JT 20h + météo|false", monday, brand, company, parent, 30.0, 1),
        # Sunday 06:10: Nuit LCI of Saturday, Paris date of the occurrence
        ("lci|émission|Nuit LCI|false", datetime.date(2025, 4, 6), brand, company, parent, 30.0, 1),
    ]

METABASE_QUERIES = load_queries()


@pytest.mark.parametrize(
    "file,case",
    [(file, case) for file, query in METABASE_QUERIES.items() for case in query["tests"]],
    ids=lambda x: x if isinstance(x, str) else "",
)
def test_metabase_query(db_connection, file, case):
    """The versioned Metabase queries (metabase/*/questions.yml) run on the dbt tables, variables substituted the
    way Metabase does it."""
    try:
        rows = run_metabase_query(db_connection, file, case["params"])
    finally:
        db_connection.rollback()
    assert len(rows) >= case.get("min_rows", 0)


def run_metabase_query(db_connection, file: str, params: dict) -> list[dict]:
    sql, values = render(read_query(file), METABASE_QUERIES[file]["variables"], params)
    with db_connection.cursor() as cur:
        cur.execute(sql, values)
        columns = [c.name for c in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]


def test_metabase_ponderes_cas_sector_filter_keeps_values(db_connection):
    """The sector and category filters choose the advertisers displayed, without changing their shares, ranks
    and cumulative shares, computed on all the ads."""
    file = "advertising/metabase_pub_annonceurs_ponderes_cas.sql"
    params = {"debut": "2025-01-01", "fin": "2025-12-31", "niveau": "marque"}
    try:
        with db_connection.cursor() as cur:
            # copies of the test brand's ads (all automobile) in another sector: one for a second advertiser, one for
            # the test brand itself, which then has half of its ads in automobile
            cur.execute("""
                INSERT INTO advertising.pub_annonceur_emission_jour
                SELECT (jsonb_populate_record(
                    NULL::advertising.pub_annonceur_emission_jour, to_jsonb(p) || copie.valeurs
                )).*
                FROM advertising.pub_annonceur_emission_jour p
                CROSS JOIN (VALUES
                    ('{"marque": "PYTEST BANQUE", "entreprise": "Pytest Banque", "groupe": "Pytest Banque",
                       "secteur": "Banque", "categorie": "Crédit"}'::jsonb),
                    ('{"secteur": "Banque", "categorie": "Crédit"}'::jsonb)
                ) AS copie(valeurs)
            """)
        all_rows = run_metabase_query(db_connection, file, params)
        automobile = run_metabase_query(db_connection, file, {**params, "secteur": ["Automobile"]})
        electric = run_metabase_query(db_connection, file, {**params, "categorie": ["Voiture électrique"]})
        nothing = run_metabase_query(db_connection, file, {**params, "secteur": ["Aucun"]})
    finally:
        db_connection.rollback()
    selection_columns = ["pub_secondes_selection", "pub_dans_selection_pct", "part_selection_pct"]

    def values(row):
        return {k: v for k, v in row.items() if k not in selection_columns}

    assert {r["annonceur"] for r in all_rows} == {"PYTEST SKODA", "PYTEST BANQUE"}
    skoda = [values(r) for r in all_rows if r["annonceur"] == "PYTEST SKODA"]
    assert [values(r) for r in automobile] == [values(r) for r in electric] == skoda
    # 2 thirds of all the ads, not 100 %
    assert float(automobile[0]["part_pub_pct"]) == 66.67
    assert nothing == []
    # without filter, all the ads are in the selection
    for row in all_rows:
        assert row["pub_secondes_selection"] == row["pub_secondes"]
        assert float(row["pub_dans_selection_pct"]) == 100.0
        assert row["part_selection_pct"] == row["part_pub_pct"]
    # automobile: half of the test brand's ads, all the automobile ads
    assert automobile[0]["pub_secondes_selection"] * 2 == automobile[0]["pub_secondes"]
    assert float(automobile[0]["pub_dans_selection_pct"]) == 50.0
    assert float(automobile[0]["part_selection_pct"]) == 100.0


def test_program_seed_patterns(db_connection):
    """The seed tests (matches_pattern) report the values of the sheet that analytics.program cannot parse."""
    with open("my_dbt_project/seeds/ref/_ref_seeds.yml") as f:
        seed = next(s for s in yaml.safe_load(f)["seeds"] if s["name"] == "ref_programmes_emissions_infos_en_continue")
    patterns = {
        column["name"]: test["matches_pattern"]["arguments"]["pattern"]
        for column in seed["columns"]
        for test in column.get("tests", [])
        if isinstance(test, dict) and "matches_pattern" in test
    }
    valid = {
        "weekday": ["*", "weekday", "weekend", "5", "1|2|3|4", "6 | 7"],
        "start": ["06:00", "6:00", "23:59"],
        "end": ["24:00", "08:30"],
        "grid_start": ["2026-09-01", "01/09/2026"],
        "grid_end": ["2100-01-01"],
    }
    invalid = {
        # 0: numbering of the Python grids (0 for Monday), not of program_metadata
        "weekday": ["0", "8", "lundi", "1,2", "1|"],
        "start": ["b", "24:00", "6h00", "06:00:00"],
        "end": ["24:30", "25:00"],
        "grid_start": ["sept. 2026", "2026/09/01"],
        "grid_end": ["31/12"],
    }
    assert sorted(patterns) == sorted(valid)
    with db_connection.cursor() as cur:
        for column, pattern in patterns.items():
            for value in valid[column]:
                cur.execute("SELECT %s ~ %s", (value, pattern))
                assert cur.fetchone()[0], (column, value)
            for value in invalid[column]:
                cur.execute("SELECT %s ~ %s", (value, pattern))
                assert not cur.fetchone()[0], (column, value)


def test_ad_tunnels(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT tunnel_id, channel_name, start_date, end_date
            FROM advertising.ad_tunnels
            WHERE channel_name = 'arte' AND start_date::date = '2000-01-01'
            ORDER BY start_date
        """)
        rows = cur.fetchall()
    epoch_10h = int(datetime.datetime(2000, 1, 1, 10, tzinfo=datetime.timezone.utc).timestamp())
    epoch_11h = int(datetime.datetime(2000, 1, 1, 11, tzinfo=datetime.timezone.utc).timestamp())
    expected = [
        (
            f"arte@{epoch_10h}",
            "arte",
            datetime.datetime(2000, 1, 1, 10, 0, 0),
            datetime.datetime(2000, 1, 1, 10, 0, 52),
        ),
        (
            f"arte@{epoch_11h}",
            "arte",
            datetime.datetime(2000, 1, 1, 11, 0, 0),
            datetime.datetime(2000, 1, 1, 11, 0, 30),
        ),
    ]
    assert rows == expected


def test_ad_keyword_overlap(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT keyword, theme, occurrence_id, fragment_type, is_classified, is_indirect,
                   ROUND(position_sec::numeric, 3), ROUND(distance_sec::numeric, 3)
            FROM advertising.ad_keyword_overlap
            WHERE occurrence_id LIKE 'keyword_pytest_%'
            ORDER BY keyword_date, theme
        """)
        rows = cur.fetchall()
    # the deleted occurrence and the OTHER fragment ("crue") are left out
    assert rows == [
        ("climatique", "changement_climatique_constat", "keyword_pytest_sponsor", "SPONSORSHIP", True, False,
         Decimal("3.084"), Decimal("0.000")),
        ("responsable", "attenuation_climatique_solutions_indirectes", "keyword_pytest_jingle", "jingle", False, True,
         Decimal("13.045"), Decimal("3.045")),
        ("responsable", "biodiversite_solutions_indirectes", "keyword_pytest_jingle", "jingle", False, True,
         Decimal("13.045"), Decimal("3.045")),
        ("responsable", "ressources_solutions_indirectes", "keyword_pytest_jingle", "jingle", False, True,
         Decimal("13.045"), Decimal("3.045")),
    ]


def test_ad_keyword_overlap_channel_week(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT nb_occurrences, nb_occurrences_classified, nb_mentions, nb_mentions_in_ad,
                   nb_mentions_in_classified_ad, nb_mentions_within_5_sec, nb_mentions_within_margin,
                   share_mentions_in_ad_pct, share_mentions_in_classified_ad_pct, is_week_classified
            FROM advertising.ad_keyword_overlap_channel_week
            WHERE channel_name = 'arte' AND week = '2025-01-27'
        """)
        rows = cur.fetchall()
    assert len(rows) == 1
    (nb_occurrences, nb_classified, nb_mentions, in_ad, in_classified, within_5, within_margin, share,
     share_classified, is_week_classified) = rows[0]
    # the sponsorship and the jingle, not the OTHER fragment nor the deleted occurrence
    assert (nb_occurrences, nb_classified) == (2, 1)
    # indirect themes ("responsable") are not counted: "climatique" only
    assert (in_ad, in_classified, within_5, within_margin) == (1, 1, 1, 1)
    assert nb_mentions >= 1
    assert share == pytest.approx(100.0 / nb_mentions)
    assert share_classified == pytest.approx(100.0 / nb_mentions)
    # arte is classified until 2000-01-02 only (see test_ad_coverage)
    assert is_week_classified is False


def test_ad_coverage(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT first_occurrence_paris, last_occurrence_paris, detected_until, classified_until, nb_occurrences,
                   nb_unclassified_after_classified_until, classified_pct_last_classified_week
            FROM advertising.ad_coverage
            WHERE channel_name = 'arte'
        """)
        rows = cur.fetchall()
    # arte: the AD and OTHER occurrences of 2000-01-01 (the deleted one left out), all classified, then the week of
    # 2025-01-27 with a sponsorship, an OTHER fragment and a jingle not classified: 2 out of 3 classified, below 90 %
    assert rows == [
        (
            datetime.datetime(2000, 1, 1, 11, 0, 0),
            datetime.datetime(2025, 2, 1, 20, 53, 40),
            datetime.date(2025, 2, 2),
            datetime.date(2000, 1, 2),
            9,
            1,
            100.0,
        )
    ]


def test_ad_occurrence_tunnels(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT occurrence_id, tunnel_id
            FROM advertising.ad_occurrence_tunnels
            WHERE occurrence_id LIKE 'pytest_%'
            ORDER BY occurrence_id
        """)
        rows = cur.fetchall()
    epoch_10h = int(datetime.datetime(2000, 1, 1, 10, tzinfo=datetime.timezone.utc).timestamp())
    epoch_11h = int(datetime.datetime(2000, 1, 1, 11, tzinfo=datetime.timezone.utc).timestamp())
    # deleted occurrences and OTHER fragments are not part of tunnels
    assert rows == [
        ("pytest_occ_1", f"arte@{epoch_10h}"),
        ("pytest_occ_1_duplicate", f"arte@{epoch_10h}"),
        ("pytest_occ_2", f"arte@{epoch_10h}"),
        ("pytest_occ_3_overlap", f"arte@{epoch_10h}"),
        ("pytest_occ_4", f"arte@{epoch_11h}"),
    ]


def test_publicites(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT occurrence_id, channel_title, sector_label_fr, product_category_fr, label_final, tunnel_id
            FROM analytics.publicites
            WHERE occurrence_id LIKE 'pytest_%'
            ORDER BY occurrence_id
        """)
        rows = cur.fetchall()
    epoch_10h = int(datetime.datetime(2000, 1, 1, 10, tzinfo=datetime.timezone.utc).timestamp())
    epoch_11h = int(datetime.datetime(2000, 1, 1, 11, tzinfo=datetime.timezone.utc).timestamp())
    # pytest_occ_3_overlap: ad not classified, pytest_occ_other: classified ad of another content type than AD
    expected = [
        ("pytest_occ_1", "Arte", "Automobile", "Voiture électrique", "Voiture électrique", f"arte@{epoch_10h}"),
        ("pytest_occ_1_duplicate", "Arte", "Automobile", "Voiture électrique", "Voiture électrique", f"arte@{epoch_10h}"),
        ("pytest_occ_2", "Arte", "Alimentation", None, "Alimentation", f"arte@{epoch_10h}"),
        ("pytest_occ_4", "Arte", "Automobile", "Voiture électrique", "Voiture électrique", f"arte@{epoch_11h}"),
    ]
    assert rows == expected


def test_ad_occurrence_sponsorship(db_connection):
    """An occurrence of an AD ad on franceinfotv, france24, or france2 / fr3-idf from 20:00 to 06:00 Paris time is a
    sponsorship, left out of publicites. The same spot elsewhere stays an ad."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT occurrence_id
            FROM advertising.ad_occurrence_sponsorship
            WHERE occurrence_id LIKE 'sponsor_pytest_%' OR occurrence_id LIKE 'mesinfo_pytest_%'
            ORDER BY occurrence_id
        """)
        sponsorships = [r[0] for r in cur.fetchall()]
        cur.execute("""
            SELECT occurrence_id
            FROM analytics.publicites
            WHERE occurrence_id LIKE 'sponsor_pytest_%' OR occurrence_id LIKE 'mesinfo_pytest_%'
            ORDER BY occurrence_id
        """)
        occurrences = [r[0] for r in cur.fetchall()]
    assert sponsorships == [
        # franceinfotv, any hour (the deleted one left out)
        "mesinfo_pytest_near",
        "mesinfo_pytest_out_of_window",
        "sponsor_pytest_sponsor_f24",
        "sponsor_pytest_sponsor_night_fr2",
        "sponsor_pytest_sponsor_winter",
    ]
    assert occurrences == [
        "mesinfo_pytest_between",
        "mesinfo_pytest_incorrect",
        "mesinfo_pytest_two_versions",
        "sponsor_pytest_before_20h",
        "sponsor_pytest_deleted_night_tf1",
        "sponsor_pytest_sponsor_night_tf1",
        "sponsor_pytest_tf1_night",
    ]


def test_publicites_mesinfo(db_connection):
    """Distance to the nearest validated misinformation on the same channel, within 7 days (ad_occurrence_mesinfo,
    read from the occurrences: the franceinfotv ones are sponsorships, out of publicites)."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT o.id, mi.mesinfo_distance_sec, mi.nearest_mesinfo_task_aggregate_id
            FROM advertising.ad_occurrence o
            LEFT JOIN advertising.ad_occurrence_mesinfo mi ON mi.occurrence_id = o.id
            WHERE o.id LIKE 'mesinfo_pytest_%' AND o.deleted_at IS NULL
            ORDER BY o.id
        """)
        rows = cur.fetchall()
    assert rows == [
        ("mesinfo_pytest_between", 165600, "1b8930946a8c392c3c101869f111f3d1aed359c4aabf952de62b30d98aef1ded"),
        ("mesinfo_pytest_incorrect", None, None),
        ("mesinfo_pytest_near", 1800, "70ff0eebb0d606feacde156e1584139ef1bea0d3a5f6b100dec9cb437617a23a"),
        ("mesinfo_pytest_out_of_window", None, None),
        ("mesinfo_pytest_two_versions", 360, "1b7df93021fa55a3c9291fb572edbb7d73822a12db7e6262c360a8b971bbbbb9"),
    ]


def test_publicites_programs(db_connection):
    """Monitored programs around the ad tunnel of each occurrence."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT
                p.occurrence_id, p.inside_program,
                p.program_before, b.channel_program_type, p.program_before_gap_sec,
                p.program_after, a.channel_program_type, p.program_after_gap_sec
            FROM analytics.publicites p
            -- the program types through the ids
            LEFT JOIN analytics.program b ON b.id = p.program_before_id
            LEFT JOIN analytics.program a ON a.id = p.program_after_id
            WHERE p.occurrence_id LIKE 'program_pytest_%'
            ORDER BY p.occurrence_id
        """)
        rows = cur.fetchall()
    assert rows == [
        ("program_pytest_after_news", False, "JT 13h", "Information - Journal", 300, None, None, None),
        ("program_pytest_before_news", False, None, None, None, "JT 20h + météo", "Information - Journal", 270),
        ("program_pytest_inside", True, "JT 13h", "Information - Journal", 0, None, None, None),
        ("program_pytest_overlap_end", False, "JT 13h", "Information - Journal", 0, None, None, None),
    ]


def test_ad_brands(db_connection):
    """One row per brand of the tab Marques, independently of the ad tables."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT brand_key, brand, company, company_status, ultimate_parent_status, brand_company, brand_ultimate_parent
            FROM advertising.ad_brands
            WHERE brand_key LIKE 'pytest%' OR brand_key = '1664'
            ORDER BY brand_key
        """)
        rows = cur.fetchall()
    assert rows == [
        # company to check: the brand itself
        ("1664", "1664", "Pytest Carlsberg", "à vérifier", None, "1664", "1664"),
        # ultimate parent to check: the company instead
        (
            "pytestbiscuits", "Pytest Biscuits", "Pytest Biscuits Company", "non vérifié", "à vérifier",
            "Pytest Biscuits Company", "Pytest Biscuits Company",
        ),
        # no company yet: the brand itself
        (
            "pytestbrandwithoutgroup", "Pytest Brand Without Group", None, None, None,
            "Pytest Brand Without Group", "Pytest Brand Without Group",
        ),
        # two spellings of the brand, the verified one wins
        (
            "pytestskoda", "PYTEST SKODA", "Pytest Volkswagen", "non vérifié", "vérifié",
            "Pytest Volkswagen", "Pytest Porsche SE",
        ),
    ]


def test_ad_brands_ultimate_majority_shareholder(db_connection):
    """The ultimate majority shareholder is passed through with its status, NULL when empty."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT brand_key, ultimate_majority_shareholder, ultimate_majority_shareholder_status
            FROM advertising.ad_brands
            WHERE brand_key IN ('pytestskoda', '1664')
            ORDER BY brand_key
        """)
        assert cur.fetchall() == [
            ("1664", None, None),
            ("pytestskoda", "Pytest Porsche Piëch", "non vérifié"),
        ]


def test_publicites_brand_companies(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT occurrence_id, predicted_brand, brand_name, brand_company, brand_ultimate_parent
            FROM analytics.publicites
            WHERE occurrence_id IN ('pytest_occ_1', 'pytest_occ_2')
            ORDER BY occurrence_id
        """)
        rows = cur.fetchall()
    assert rows == [
        # brand_name: the spelling of ad_brands
        ("pytest_occ_1", "Pytest Škoda", "PYTEST SKODA", "Pytest Volkswagen", "Pytest Porsche SE"),
        ("pytest_occ_2", "Pytest Biscuits", "Pytest Biscuits", "Pytest Biscuits Company", "Pytest Biscuits Company"),
    ]


def test_publicites_product_name(db_connection):
    """product_name and product_type: the ones of the ad_type entry of the prediction, trimmed; NULL for a "null"
    answer and for a prediction that is not a list. curated.publicite gives them as produit and type_produit."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT p.ad_id, p.product_name, c.produit, p.product_type, c.type_produit
            FROM analytics.publicites p
            JOIN curated.publicite c ON c.publicite_id = p.occurrence_id
            WHERE p.ad_id IN ('pytest_ad_1', 'pytest_ad_2', 'pytest_ad_sponsor')
            ORDER BY p.ad_id
        """)
        rows = cur.fetchall()
    assert rows == [
        ("pytest_ad_1", "Pytest Enyaq", "Pytest Enyaq", "SUV électrique", "SUV électrique"),
        ("pytest_ad_2", None, None, "biscuits", "biscuits"),
        ("pytest_ad_sponsor", None, None, None, None),
    ]


def test_ad_brand_agencies(db_connection):
    """Each brand takes the agency of its company in the agency sheet, companies compared with name_key, companies
    without ads left out."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT brand_name, brand_company, agency, agency_group, reliability, geographic_scope, media_scope,
                info_date
            FROM advertising.ad_brand_agencies
            WHERE brand_company LIKE 'Pytest%'
        """)
        # sorted in Python: the order of ORDER BY depends on the database collation (CI: en_US.utf8)
        rows = sorted(cur.fetchall())
    assert rows == [
        ("PYTEST SKODA", "Pytest Volkswagen", "Pytest Agence Groupe", "WPP", "confirmee", "Europe", None, "2025-11"),
        ("Pytest Biscuits", "Pytest Biscuits Company", "Pytest Agence Biscuits", "Dentsu", "indice", None, "partiel", None),
    ]


def test_pub_annonceur_emission_jour_agency(db_connection):
    """The agency of the company of the brand (ad_brand_agencies) is passed through, NULL for the brands without agency."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT marque, agence_media, groupe_agence, fiabilite_agence, perimetre_media_agence
            FROM advertising.pub_annonceur_emission_jour
            WHERE channel_name IN ('bfmtv', 'france2')
        """)
        assert cur.fetchall() == [("PYTEST SKODA", "Pytest Agence Groupe", "WPP", "confirmee", None)]


def test_ad_brands_siren_and_department(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT brand, company_country, company_siren, company_head_office_department,
              ultimate_parent_country, ultimate_parent_siren, ultimate_parent_head_office_department
            FROM advertising.ad_brands
            WHERE brand IN ('PYTEST SKODA', 'Pytest Biscuits', '1664')
        """)
        assert sorted(cur.fetchall()) == [
            ("1664", None, None, None, None, None, None),
            ("PYTEST SKODA", "FR", "005520135", "01", "DE", None, None),
            ("Pytest Biscuits", "FR", "552081317", "2A", "FR", "775670417", "75"),
        ]


def test_brand_inventory_loaded_as_text(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("SELECT marque, entreprise FROM advertising.ref_inventaire_marques WHERE marque = '1664'")
        assert cur.fetchall() == [("1664", "Pytest Carlsberg")]
        # a column with digits only (smu_siren) stays text: column_types applied
        cur.execute("""
            SELECT data_type FROM information_schema.columns
            WHERE table_schema = 'advertising' AND table_name = 'ref_inventaire_marques' AND column_name = 'smu_siren'
        """)
        assert cur.fetchall() == [("text",)]


@pytest.mark.parametrize(
    "name",
    [
        "L’Oréal Paris", "L'OREAL  PARIS", "Cœur de Lion", "CŒUR DE LION", "Škoda", "Coca-Cola®",
        "Leclerc — E.Leclerc", "Kronenbourg 1664", "Ça c'est Paris !", "Bière_Æther", "Größe",
        "Øresund", "Mc Donald's™", "Intermarché\u00a0", "« Franprix »", "Łódź", "3M", "élan 50€", "",
        "CO₂ Neutre", "Œnobiol", "Mæsk",
    ],
)
def test_name_key_matches_python(db_connection, name):
    """The name_key dbt macro gives the same key as the Python classification pipeline."""
    macro = open("my_dbt_project/macros/name_key.sql").read()
    sql = re.search(r"\{% macro name_key\(column\) -%\}(.*)\{%- endmacro", macro, re.S).group(1)
    with db_connection.cursor() as cur:
        cur.execute("SELECT " + sql.replace("{{ column }}", "%s"), (name,))
        assert cur.fetchone()[0] == nospace(normalize(name))
    db_connection.rollback()


def test_advertising_grants(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT table_name
            FROM information_schema.role_table_grants
            WHERE grantee = 'rrs-read-dev'
              AND privilege_type = 'SELECT'
              AND table_schema || '.' || table_name IN (
                'advertising.ad_tunnels', 'advertising.ad_occurrence_tunnels', 'advertising.ad_brands',
                'analytics.publicites', 'analytics.cas_de_mesinformation'
              )
            ORDER BY table_name
        """)
        rows = cur.fetchall()
    assert rows == [("ad_brands",), ("ad_occurrence_tunnels",), ("ad_tunnels",), ("cas_de_mesinformation",), ("publicites",)]


def test_external_source_nice_classes_are_text(db_connection):
    """classes_nice (brand groups job) stays text, even for a single class."""
    with db_connection.cursor() as cur:
        cur.execute("SELECT sector_code, classes_nice FROM advertising.ref_ome_secteurs ORDER BY sector_code")
        assert cur.fetchall() == [("001", None), ("PYTEST_AUTO", "12; 37; 39"), ("PYTEST_FOOD", "29")]


def test_external_source_loaded(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT sector_code, sector_label_fr, sector_label_en
            FROM advertising.ref_ome_secteurs
            ORDER BY sector_code
        """)
        sectors = cur.fetchall()
        cur.execute("SELECT version, note FROM advertising.ref_ome_notes_de_version ORDER BY version")
        notes = cur.fetchall()
    # values are stripped, empty rows are dropped, extra columns and tabs are kept,
    # identifiers stay text (column_types in _ref_seeds.yml), other types are inferred by dbt
    assert sectors == [
        ("001", "Code numérique", "Numeric code"),
        ("PYTEST_AUTO", "Automobile", "Cars"),
        ("PYTEST_FOOD", "Alimentation", "Food"),
    ]
    assert notes == [(1, "v1"), (2, "v2")]


@pytest.mark.parametrize(
    "categories",
    [
        # no header
        [],
        # duplicated column names
        [["sector_code", "cat_code", "cat_code"], ["A", "A1", "A1"]],
        # values without header
        [["sector_code", "", "cat_code"], ["A", "oops", "A1"]],
        # no rows
        [["sector_code", "cat_code"], []],
    ],
)
def test_external_source_invalid_tab_is_not_written(tmp_path, monkeypatch, categories):
    monkeypatch.setenv("EXTERNAL_SOURCES_DRIVE_FOLDER", TEST_FOLDER_ID)
    sheets = {"catégories": categories, "secteurs": [["sector_code"], ["A"]]}
    assert download_source(classification_test_source(), tmp_path, fetch=fake_fetch(sheets)) == {
        "ref_ome_categories": False,
        "ref_ome_secteurs": True,
    }
    assert sorted(p.name for p in tmp_path.iterdir()) == ["ref_ome_secteurs.csv"]


def test_external_source_only_writes_ref_tables(tmp_path, monkeypatch):
    monkeypatch.setenv("EXTERNAL_SOURCES_DRIVE_FOLDER", TEST_FOLDER_ID)
    source = classification_test_source()
    source["sheets"] = {"catégories": {"table": "keywords"}, "secteurs": {"skip": True}}
    sheets = {
        "catégories": [["a"], ["b"]],
        "secteurs": [["a"], ["b"]],
        "Tab'; DROP TABLE keywords; --": [["a"], ["b"]],
        # same table name as the previous tab
        "Tab DROP TABLE keywords": [["a"], ["b"]],
        # for humans only
        "_lisez-moi": [["a"], ["b"]],
    }
    assert download_source(source, tmp_path, fetch=fake_fetch(sheets)) == {"ref_ome_tab_drop_table_keywords": True}
    assert sorted(p.name for p in tmp_path.iterdir()) == ["ref_ome_tab_drop_table_keywords.csv"]


def test_external_source_unreachable_writes_nothing(tmp_path, monkeypatch):
    monkeypatch.setenv("EXTERNAL_SOURCES_DRIVE_FOLDER", TEST_FOLDER_ID)

    def failing_fetch(folder_id, spreadsheet_name):
        raise RuntimeError("403 Forbidden")

    assert download_source(classification_test_source(), tmp_path, fetch=failing_fetch) == {}
    assert list(tmp_path.iterdir()) == []


def test_external_source_without_folder_is_skipped(tmp_path, monkeypatch):
    monkeypatch.delenv("EXTERNAL_SOURCES_DRIVE_FOLDER", raising=False)
    assert download_source(classification_test_source(), tmp_path, fetch=fake_fetch({})) == {}
    assert list(tmp_path.iterdir()) == []


def test_download_external_sources_removes_previous_seeds(tmp_path, monkeypatch):
    from quotaclimat.data_ingestion.external_sources import (
        download_external_sources as downloader,
    )

    monkeypatch.delenv("EXTERNAL_SOURCES_DRIVE_FOLDER", raising=False)
    (tmp_path / "ref_ome_old_tab.csv").write_text("a\nb\n")
    (tmp_path / "_ref_seeds.yml").write_text("version: 2\n")
    downloader.download_external_sources(PRODUCTION_EXTERNAL_SOURCES_CONFIG, tmp_path)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["_ref_seeds.yml"]


def test_external_source_helpers():
    from quotaclimat.data_ingestion.external_sources.download_external_sources import (
        ExternalSourceError,
        drive_query_literal,
        parse_folder_id,
        to_snake_case,
    )

    assert parse_folder_id(" FAKE_folder_id_123 ") == "FAKE_folder_id_123"
    for value in [
        "https://drive.google.com/drive/folders/FAKE_folder_id_123",
        "' or name contains 'a",
    ]:
        with pytest.raises(ExternalSourceError):
            parse_folder_id(value)
    assert drive_query_literal("it's a \\ test") == "'it\\'s a \\\\ test'"
    assert to_snake_case("Catégories Transversales (v2)") == "categories_transversales_v2"


def test_external_source_required_columns():
    """required_columns: the rows whose value is empty or "null" (any case) in one of them are left out, as
    dbt seed would load it as NULL; "null" in another column is kept. A missing required column leaves the
    table unchanged. The brand "null" of the inventory: see the brand_sheets of the seeds fixture."""
    from quotaclimat.data_ingestion.external_sources.download_external_sources import (
        ExternalSourceError,
        drop_rows_without,
    )

    rows = [
        ["marque", "entreprise"],
        ["Acme", "null"],
        ["null", "null"],
        [" NULL ", "Acme SAS"],
        ["", "Orphan SAS"],
        ["Beta", ""],
    ]
    assert drop_rows_without(rows, ["marque"]) == ([["marque", "entreprise"], ["Acme", "null"], ["Beta", ""]], 3)
    with pytest.raises(ExternalSourceError):
        drop_rows_without(rows, ["siren"])
    with pytest.raises(ExternalSourceError):
        drop_rows_without(rows[:1] + rows[2:3], ["marque"])


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


def test_fetch_google_sheet_api_calls(monkeypatch):
    """Checks the Drive / Sheets API requests with a fake authorized session."""
    from quotaclimat.data_ingestion.external_sources import (
        download_external_sources as loader,
    )

    calls = []

    class FakeSession:
        def get(self, url, params, timeout):
            calls.append((url, params))
            if url == loader.DRIVE_FILES_API_URL:
                return FakeResponse({"files": [{"id": "SHEET_ID_1234567890", "name": "Dictionnaire_marques_secteurs"}]})
            if url.endswith("/values:batchGet"):
                return FakeResponse({"valueRanges": [{"values": [["a"], ["1"]]}, {}]})
            return FakeResponse({"sheets": [
                {"properties": {"title": "secteurs", "sheetType": "GRID"}},
                {"properties": {"title": "Tab 'quoted'", "sheetType": "GRID"}},
                {"properties": {"title": "Chart", "sheetType": "OBJECT"}},
                # for humans only: its values are not even downloaded
                {"properties": {"title": "_lisez-moi", "sheetType": "GRID"}},
            ]})

    monkeypatch.setattr(loader, "get_session", lambda: FakeSession())
    checked = []
    monkeypatch.setattr(loader, "ensure_not_public", lambda spreadsheet: checked.append(spreadsheet["id"]))
    sheets = loader.fetch_google_sheet("FOLDER_ID_123", "Dictionnaire_marques_secteurs")

    assert sheets == {"secteurs": [["a"], ["1"]], "Tab 'quoted'": []}
    assert checked == ["SHEET_ID_1234567890"]
    assert calls[0][1]["q"] == (
        "'FOLDER_ID_123' in parents and name = 'Dictionnaire_marques_secteurs'"
        " and mimeType = 'application/vnd.google-apps.spreadsheet' and trashed = false"
    )
    assert calls[1][0] == f"{loader.SHEETS_API_URL}/SHEET_ID_1234567890"
    assert calls[2][1]["ranges"] == ["'secteurs'", "'Tab ''quoted'''"]
    assert calls[2][1]["valueRenderOption"] == "FORMATTED_VALUE"


def test_fetch_google_sheet_requires_exactly_one_file(monkeypatch):
    from quotaclimat.data_ingestion.external_sources import (
        download_external_sources as loader,
    )

    class FakeSession:
        def get(self, url, params, timeout):
            return FakeResponse({"files": [{"id": "a"}, {"id": "b"}]})

    monkeypatch.setattr(loader, "get_session", lambda: FakeSession())
    with pytest.raises(loader.ExternalSourceError, match="2 spreadsheets"):
        loader.fetch_google_sheet("FOLDER_ID_123", "Dictionnaire_marques_secteurs")


def test_get_session_requires_credentials(monkeypatch):
    from quotaclimat.data_ingestion.external_sources import (
        download_external_sources as loader,
    )

    monkeypatch.delenv(loader.CREDENTIALS_ENV, raising=False)
    with pytest.raises(loader.ExternalSourceError, match="no Google service account credentials"):
        loader.get_session()


class FakeAnonymousResponse:
    def __init__(self, status_code, headers=None):
        self.status_code = status_code
        self.headers = headers or {}
        self.closed = False

    def close(self):
        self.closed = True


@pytest.mark.parametrize(
    "status, headers",
    [
        (302, {"Location": "https://accounts.google.com/ServiceLogin?continue=..."}),
        (401, {}),
        (403, {}),
        (404, {}),
    ],
)
def test_ensure_not_public_accepts_private_spreadsheet(status, headers):
    from quotaclimat.data_ingestion.external_sources.download_external_sources import (
        ensure_not_public,
    )

    calls = []

    def anonymous_get(url, **kwargs):
        calls.append((url, kwargs))
        return FakeAnonymousResponse(status, headers)

    ensure_not_public({"id": "SHEET_ID_1234567890", "permissionIds": ["12345", "67890"]}, anonymous_get)
    url, kwargs = calls[0]
    assert url == "https://docs.google.com/spreadsheets/d/SHEET_ID_1234567890/export?format=csv"
    assert kwargs["allow_redirects"] is False and kwargs["stream"] is True
    assert "headers" not in kwargs and "auth" not in kwargs


@pytest.mark.parametrize(
    "permission_ids, status, headers, message",
    [
        # shared "anyone with the link" / public on the web, seen in the Drive permissions
        (["12345", "anyoneWithLink"], 302, {"Location": "https://accounts.google.com/"}, "shared publicly"),
        (["anyone"], 302, {"Location": "https://accounts.google.com/"}, "shared publicly"),
        # readable without credentials, even if the permission is not listed
        (["12345"], 307, {"Location": "https://doc-0s-sheets.googleusercontent.com/export/..."}, "readable without credentials"),
        (["12345"], 200, {"Content-Type": "text/csv"}, "readable without credentials"),
        # cannot conclude: refused too
        (["12345"], 200, {"Content-Type": "text/html"}, "could not check"),
        (["12345"], 500, {}, "could not check"),
    ],
)
def test_ensure_not_public_refuses_public_spreadsheet(permission_ids, status, headers, message):
    from quotaclimat.data_ingestion.external_sources.download_external_sources import (
        ExternalSourceError,
        ensure_not_public,
    )

    responses = []

    def anonymous_get(url, **kwargs):
        responses.append(FakeAnonymousResponse(status, headers))
        return responses[-1]

    with pytest.raises(ExternalSourceError, match=message):
        ensure_not_public({"id": "SHEET_ID_1234567890", "permissionIds": permission_ids}, anonymous_get)
    assert all(r.closed for r in responses)


def test_advertising_models_schema(db_connection):
    """The advertising models and the reference seeds are built in the advertising schema (+schema,
    generate_schema_name), program, publicites, cas_de_mesinformation and environmental_shares_with_desinfo_counts in the analytics schema (schema config),
    emission_jour and the seeds
    pollution_chimique_mots_cles and chaine_communaute_belgique in the public schema, pub_annonceur_emission_jour in the advertising schema, the other models and seeds stay in the target
    schema."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_name IN (
                'ad_tunnels', 'ad_occurrence_tunnels', 'ad_occurrence_mesinfo',
                'ad_tunnel_programs', 'ref_ome_secteurs', 'ref_programmes_emissions_infos_en_continue',
                'core_query_environmental_shares', 'task_global_completion', 'keywords', 'program',
                'publicites', 'cas_de_mesinformation', 'emission_jour', 'environmental_shares_with_desinfo_counts',
                'pub_annonceur_emission_jour', 'pollution_chimique_mots_cles',
                'chaine_communaute_belgique'
            )
              -- curated.emission_jour: see test_curated_documented_in_postgres
              AND table_schema <> 'curated'
            ORDER BY table_name
        """)
        rows = cur.fetchall()
    # program, publicites and cas_de_mesinformation: schema='analytics', built without --target analytics
    assert rows == [
        ("advertising", "ad_occurrence_mesinfo"),
        ("advertising", "ad_occurrence_tunnels"),
        ("advertising", "ad_tunnel_programs"),
        ("advertising", "ad_tunnels"),
        ("analytics", "cas_de_mesinformation"),
        ("public", "chaine_communaute_belgique"),
        ("public", "core_query_environmental_shares"),
        ("public", "emission_jour"),
        # built by the --target analytics run, schema='analytics'
        ("analytics", "environmental_shares_with_desinfo_counts"),
        ("public", "keywords"),
        ("public", "pollution_chimique_mots_cles"),
        ("analytics", "program"),
        ("advertising", "pub_annonceur_emission_jour"),
        ("analytics", "publicites"),
        ("advertising", "ref_ome_secteurs"),
        ("advertising", "ref_programmes_emissions_infos_en_continue"),
        ("analytics", "task_global_completion"),
    ]


def test_dbt_objects(db_connection):
    """dbt_objects lists the relations built by dbt in the schema where they are built, the analytics
    models of the `--target analytics` run included."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT schema_name, table_name, resource_type
            FROM metadata.dbt_objects
            WHERE table_name IN (
                'ad_tunnels', 'core_query_environmental_shares', 'dbt_objects', 'publicites',
                'ref_ome_secteurs', 'task_global_completion', 'core_query_causal_links'
            )
            ORDER BY table_name
        """)
        rows = cur.fetchall()
    # core_query_causal_links: removed model, not listed
    assert rows == [
        ("advertising", "ad_tunnels", "model"),
        ("public", "core_query_environmental_shares", "model"),
        ("metadata", "dbt_objects", "model"),
        ("analytics", "publicites", "model"),
        ("advertising", "ref_ome_secteurs", "seed"),
        ("analytics", "task_global_completion", "model"),
    ]

def test_curated_documented_in_postgres(db_connection):
    """The curated models are tables of the curated schema, with their description and the one of every column
    written as Postgres comments (persist_docs), read by Metabase and by any SQL client."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT c.relname, c.relkind, obj_description(c.oid, 'pg_class') IS NOT NULL,
                bool_and(col_description(c.oid, a.attnum) IS NOT NULL)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            WHERE n.nspname = 'curated' AND c.relkind = 'r'
            GROUP BY c.relname, c.relkind, c.oid
            ORDER BY c.relname
        """)
        rows = cur.fetchall()
    assert rows == [
        ("cas_mesinformation", "r", True, True),
        ("chaine", "r", True, True),
        ("emission_jour", "r", True, True),
        ("publicite", "r", True, True),
    ]


def test_curated_readable_by_metabase(db_connection):
    """The readers of the dbt tables (select grants, dev roles here) also get usage on their schemas (on-run-end
    hook grant_schema_usage): without it, Metabase cannot see the tables of a schema created by dbt, like curated
    ("permission denied for schema")."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT r.role, s.schema, has_schema_privilege(r.role, s.schema, 'USAGE'),
                has_table_privilege(r.role, s.schema || '.' || s.table_name, 'SELECT')
            FROM unnest(ARRAY['metabase-analytics-dev', 'rrs-read-dev']) AS r(role)
            CROSS JOIN (VALUES ('analytics', 'cas_de_mesinformation'), ('curated', 'chaine')) AS s(schema, table_name)
            ORDER BY r.role, s.schema
        """)
        rows = cur.fetchall()
    assert rows == [
        ("metabase-analytics-dev", "analytics", True, True),
        ("metabase-analytics-dev", "curated", True, True),
        ("rrs-read-dev", "analytics", True, True),
        ("rrs-read-dev", "curated", True, True),
    ]


def test_curated_chaine(db_connection):
    """One row per channel of program_metadata, country in French."""
    with db_connection.cursor() as cur:
        cur.execute("SELECT COUNT(DISTINCT channel_name) FROM public.program_metadata")
        channels = cur.fetchone()[0]
        cur.execute("""
            SELECT chaine_id, chaine_nom, pays, est_service_public, est_info_continue, est_radio
            FROM curated.chaine
            WHERE chaine_id IN ('bfmtv', 'france-inter', 'daserste')
            ORDER BY chaine_id
        """)
        rows = cur.fetchall()
        cur.execute("SELECT COUNT(*) FROM curated.chaine")
        assert cur.fetchone()[0] == channels
    assert rows == [
        ("bfmtv", "BFM TV", "France", False, True, False),
        ("daserste", "Das Erste", "Allemagne", True, False, False),
        ("france-inter", "France Inter", "France", True, False, True),
    ]


def test_curated_publicite(db_connection):
    """Every row of analytics.publicites, with the time in Paris time (UTC+1 in winter, UTC+2 in summer) and the
    channel of curated.chaine."""
    with db_connection.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM analytics.publicites")
        ads = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM curated.publicite")
        assert cur.fetchone()[0] == ads > 0
        cur.execute("""
            SELECT publicite_id, debut_paris, jour, chaine_id, chaine_nom, est_info_continue, classement_par
            FROM curated.publicite
            WHERE publicite_id IN ('emission_pytest_winter', 'emission_pytest_after_midnight')
            ORDER BY publicite_id
        """)
        rows = cur.fetchall()
    assert rows == [
        # 2025-04-06 04:10 UTC
        ("emission_pytest_after_midnight", datetime.datetime(2025, 4, 6, 6, 10), datetime.date(2025, 4, 6),
         "lci", "LCI", True, "modèle de langage"),
        # 2025-01-06 06:00 UTC
        ("emission_pytest_winter", datetime.datetime(2025, 1, 6, 7, 0), datetime.date(2025, 1, 6),
         "bfmtv", "BFM TV", True, "modèle de langage"),
    ]


def test_curated_publicite_links(db_connection):
    """The links of an ad broadcast: no Mediatree player for a broadcast older than a year, the S3 folder of the ad,
    the ad viewer on the tunnel with the raw predicted brand encoded."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT lien_mediatree, lien_sauvegarde, lien_visualiseur
            FROM curated.publicite
            WHERE publicite_id = 'emission_pytest_winter'
        """)
        row = cur.fetchone()
    # 2025-01-06 06:00 UTC = 1736143200, pytest_ad_1 of 30 s, predicted brand 'Pytest Škoda'
    assert row == (
        None,
        "https://console.scaleway.com/object-storage/buckets/fr-par/advertising-detection/files/ads/pytest_ad_1/",
        "https://metabase.quotaclimat.org/custom_viewers/visu_pubs.html?tunnel=bfmtv%401736143200"
        "&annonceur=Pytest%20%C5%A0koda",
    )
    # end the transaction left open by the SELECT: its lock on the table would block dbt
    db_connection.rollback()
    try:
        run_dbt_command(["run", "--select", "publicite", "--vars", '{"mediatree_link_max_age_days": 100000}'])
        with db_connection.cursor() as cur:
            cur.execute("SELECT lien_mediatree FROM curated.publicite WHERE publicite_id = 'emission_pytest_winter'")
            assert cur.fetchone()[0] == (
                "https://keywords.mediatree.fr/player/?fifo=bfmtv"
                "&start_cts=1736143200&end_cts=1736143230&position_cts=1736143200"
            )
        db_connection.rollback()
    finally:
        run_dbt_command(["run", "--select", "publicite"])


@pytest.mark.parametrize(
    "text",
    ["Pytest Škoda", "L’Oréal Paris", "Coca-Cola®", "Mc Donald's & Co", "a+b=c/d?e#f%g", "_.-~", "日本", ""],
)
def test_url_encode_matches_python(db_connection, text):
    """The url_encode dbt macro encodes like urllib.parse.quote(text, safe='')."""
    macro = open("my_dbt_project/macros/url_encode.sql").read()
    sql = re.search(r"\{% macro url_encode\(column\) -%\}(.*)\{%- endmacro", macro, re.S).group(1)
    with db_connection.cursor() as cur:
        cur.execute("SELECT " + sql.replace("{{ column }}", "%(text)s").replace("%\\1", "%%\\1"), {"text": text})
        assert cur.fetchone()[0] == quote(text, safe="")
    db_connection.rollback()


def test_curated_cas_mesinformation(db_connection):
    """Every validated case, in Paris time, with its speakers and emission."""
    with db_connection.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM analytics.cas_de_mesinformation")
        cases = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM curated.cas_mesinformation")
        assert cur.fetchone()[0] == cases > 0
        cur.execute("""
            SELECT debut_paris, chaine_nom, pays, emission_jour_id, locuteurs, est_dit_par_invite,
                est_dit_par_journaliste, correction
            FROM curated.cas_mesinformation
            WHERE chaine_id = 'sud-radio' AND jour = '2025-04-02'
        """)
        rows = cur.fetchall()
    # 2025-04-02 09:10 UTC
    assert rows == [(
        datetime.datetime(2025, 4, 2, 11, 10), "Sud Radio", "France",
        "sud-radio|programme|Mettez-vous d'accord|false|2025-04-02", "invité", True, False, "non renseignée",
    )]


def test_curated_emission_jour(db_connection):
    """The captured days of public.emission_jour, in minutes, with the cases."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*), SUM(volume_heures) * 60, SUM(nb_cas)
            FROM public.emission_jour WHERE chaine_captee
        """)
        captured = cur.fetchone()
        cur.execute("SELECT COUNT(*), SUM(duree_suivie_min), SUM(nb_cas_mesinformation) FROM curated.emission_jour")
        curated = cur.fetchone()
        cur.execute("""
            SELECT emission_nom, est_emission_identifiee, chaine_nom, duree_suivie_min, nb_cas_mesinformation
            FROM curated.emission_jour
            WHERE emission_jour_id = 'europe1|programme|Europe 1 Matin|false|2025-06-10'
        """)
        row = cur.fetchone()
    assert 0 < curated[0] == captured[0]
    assert float(curated[1]) == float(captured[1])
    assert curated[2] == captured[2] > 0
    assert row == ("Europe 1 Matin", False, "Europe 1", 120.0, 1)


def list_enabled_seeds(**env):
    """Paths of the seeds dbt would load, with the given environment variables (None removes one)."""
    run_env = {**os.environ, **env}
    run_env = {k: v for k, v in run_env.items() if v is not None}
    result = subprocess.run(
        ["poetry", "run", "dbt", "--quiet", "ls", "--resource-type", "seed", "--output", "path"],
        capture_output=True, text=True, env=run_env,
    )
    assert result.returncode == 0, f"dbt ls failed: {result.stdout} {result.stderr}"
    return sorted(line.strip() for line in result.stdout.splitlines() if line.strip().endswith(".csv"))


def test_pollution_chimique_seeds(db_connection):
    """One family per keyword and community, keywords in lowercase like core_query_thematics_keywords_be.keyword, and
    the Dutch-speaking channels of the seed are those of channel_titles_belgium_flanders."""
    from quotaclimat.data_processing.mediatree.i8n.belgium_flanders.channel_titles import (
        channel_titles_belgium_flanders,
    )
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT communaute, mot_cle, count(*)
            FROM public.pollution_chimique_mots_cles
            GROUP BY 1, 2
            HAVING count(*) > 1 OR mot_cle <> lower(mot_cle)
        """)
        assert cur.fetchall() == []
        cur.execute("""
            SELECT channel_name FROM public.chaine_communaute_belgique
            WHERE communaute = 'néerlandophone' ORDER BY 1
        """)
        assert [r[0] for r in cur.fetchall()] == sorted(channel_titles_belgium_flanders)


def test_core_query_keywords_macro_category(db_connection):
    """One row per channel, week, keyword and active sector, whose count is the number of segments where the keyword
    was detected (themes without "indirect"), whatever its themes and categories: summing
    core_query_thematics_keywords over a keyword counts it once per theme and category."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT channel_title, week, keyword, categorie, count(*)
            FROM public.core_query_keywords_macro_category
            GROUP BY 1, 2, 3, 4
            HAVING count(*) > 1
        """)
        assert cur.fetchall() == []
        # the count of a keyword is the same in each of its sectors, and equals its distinct segments
        cur.execute("""
            WITH segments AS (
                SELECT COALESCE(pm.channel_title, k.channel_title) AS channel_title,
                       DATE_TRUNC('week', k.start)::date AS week,
                       kw ->> 'keyword' AS keyword,
                       COUNT(DISTINCT k.start) AS nb_segments
                FROM public.keywords k
                LEFT JOIN public.program_metadata pm
                  ON k.channel_program = pm.channel_program AND k.channel_name = pm.channel_name
                 AND COALESCE(NULLIF(((EXTRACT(DOW FROM k.start)::int + 1 + 6) % 7), 0), 7) = pm.weekday
                 AND CAST(k.start AS date) BETWEEN CAST(pm.program_grid_start AS date)
                                               AND CAST(pm.program_grid_end AS date),
                     json_array_elements(k.keywords_with_timestamp::json) AS kw
                WHERE k.country = 'france' AND LOWER(kw ->> 'theme') NOT LIKE '%indirect%'
                GROUP BY 1, 2, 3
            )
            SELECT m.keyword, m.categorie, m.count, s.nb_segments
            FROM public.core_query_keywords_macro_category m
            LEFT JOIN segments s USING (channel_title, week, keyword)
            WHERE s.nb_segments IS DISTINCT FROM m.count
        """)
        assert cur.fetchall() == []
        # green deal: French and Dutch rows in keyword_macro_category, counted once
        cur.execute("""
            SELECT channel_title, keyword, categorie, count, country
            FROM public.core_query_keywords_macro_category
            WHERE keyword IN ('ademe', 'green deal')
            ORDER BY keyword, categorie
        """)
        assert cur.fetchall() == [
            ('TF1', 'ademe', 'General', 2, 'france'),
            ('Arte', 'green deal', 'Bâtiments', 1, 'france'),
            ('Arte', 'green deal', 'Energie', 1, 'france'),
        ]


def test_core_query_keywords_macro_category_be(db_connection):
    """Belgium: the dictionary and keyword_macro_category of the channel's community (seed
    chaine_communaute_belgique). green deal is said on BX1 (French-speaking) in one segment with two themes, and on tvl
    (Dutch-speaking) in two segments: 1 and 2 segments by sector, not one per theme or per language."""
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT channel_title, theme, category, high_risk_of_false_positive, count
            FROM public.core_query_thematics_keywords_be
            ORDER BY channel_title, theme
        """)
        assert cur.fetchall() == [
            ('BX1', 'changement_climatique_constat', 'Transversal', False, 1),
            ('BX1', 'ressources', 'Concepts généraux', False, 1),
            ('TVL', 'changement_climatique_constat', 'Transversal', False, 2),
        ]
        cur.execute("""
            SELECT channel_title, channel_name, keyword, categorie, count
            FROM public.core_query_keywords_macro_category_be
            ORDER BY channel_title, categorie
        """)
        assert cur.fetchall() == [
            ('BX1', 'BX1', 'green deal', 'Bâtiments', 1),
            ('BX1', 'BX1', 'green deal', 'Energie', 1),
            ('TVL', 'tvl', 'green deal', 'Bâtiments', 2),
            ('TVL', 'tvl', 'green deal', 'Energie', 2),
        ]


def test_fixture_seeds_disabled_in_production():
    """The fixture seeds have the names of the production tables (public.keywords...): with the production
    environment of entrypoints/dbt.sh (DBT_ENV=prod, `docker` target, no DBT_ENABLE_FIXTURE_SEEDS), a `dbt seed` or
    `dbt build` without --select only loads the seeds meant for production (seeds/ref, seeds/themes)."""
    prod_seeds = list_enabled_seeds(DBT_ENV="prod", DBT_ENABLE_FIXTURE_SEEDS=None)
    assert all(path.startswith(("seeds/ref/", "seeds/themes/")) for path in prod_seeds), prod_seeds
    assert "seeds/themes/pollution_chimique_mots_cles.csv" in prod_seeds
    assert "seeds/themes/chaine_communaute_belgique.csv" in prod_seeds

    test_seeds = list_enabled_seeds(DBT_ENABLE_FIXTURE_SEEDS="true")
    assert "seeds/fixtures/keywords.csv" in test_seeds


def test_emission_jour_incremental(db_connection):
    """An incremental run recomputes the days whose cases changed and leaves the older days as they are;
    a full refresh gives back the table of the first build (run last: rebuilds the model)."""
    # end the transaction left open by the previous SELECTs: its lock on the table would block dbt
    db_connection.rollback()
    query = "SELECT * FROM public.emission_jour ORDER BY emission_cle, jour"
    with db_connection.cursor() as cur:
        cur.execute(query)
        full = cur.fetchall()
        cur.execute("SELECT emission_cle, jour, nb_cas FROM public.emission_jour WHERE nb_cas > 0 ORDER BY jour LIMIT 1")
        cas_cle, cas_jour, nb_cas = cur.fetchone()
        cur.execute("SELECT emission_cle, jour FROM public.emission_jour WHERE jour < %s ORDER BY jour LIMIT 1", (cas_jour,))
        ancien_cle, ancien_jour = cur.fetchone()
        # an older day changed by hand (kept by the incremental run), a case lost on a later day (recomputed)
        cur.execute(
            "UPDATE public.emission_jour SET env_heures = -1 WHERE emission_cle = %s AND jour = %s",
            (ancien_cle, ancien_jour),
        )
        cur.execute(
            "UPDATE public.emission_jour SET nb_cas = 0 WHERE emission_cle = %s AND jour = %s",
            (cas_cle, cas_jour),
        )
    db_connection.commit()

    run_dbt_command(["run", "--select", "emission_jour"])
    with db_connection.cursor() as cur:
        cur.execute(
            "SELECT env_heures FROM public.emission_jour WHERE emission_cle = %s AND jour = %s",
            (ancien_cle, ancien_jour),
        )
        assert cur.fetchone()[0] == -1
        cur.execute(
            "SELECT nb_cas FROM public.emission_jour WHERE emission_cle = %s AND jour = %s",
            (cas_cle, cas_jour),
        )
        assert cur.fetchone()[0] == nb_cas
        cur.execute("SELECT COUNT(*) FROM public.emission_jour")
        assert cur.fetchone()[0] == len(full)
    db_connection.rollback()

    run_dbt_command(["run", "--select", "emission_jour", "--full-refresh"])
    with db_connection.cursor() as cur:
        cur.execute(query)
        assert cur.fetchall() == full
    db_connection.rollback()


def test_publicites_start_date(db_connection):
    """Occurrences before ad_analysis_start_date are excluded (run last: rebuilds the model)."""
    # end the transaction left open by the previous SELECTs: its lock on the table would block dbt
    db_connection.rollback()
    run_dbt_command([
        "run", "--select", "publicites",
        "--vars", '{"ad_analysis_start_date": "2000-01-01 10:30:00"}',
    ])
    with db_connection.cursor() as cur:
        cur.execute("""
            SELECT occurrence_id
            FROM analytics.publicites
            WHERE occurrence_id LIKE 'pytest_%'
            ORDER BY occurrence_id
        """)
        rows = cur.fetchall()
    # pytest_occ_1, pytest_occ_1_duplicate and pytest_occ_2 are at 10:00, before the start date
    assert rows == [("pytest_occ_4",)]


def test_ad_airtime(db_connection):
    """The "hors pub" columns leave out the classified ads (airtime and keywords said during them), the historical
    columns are unchanged: the ad models, emission_jour and the shares rebuilt from 2025 (default start date 2026:
    no ad in the other tests), then restored."""
    db_connection.rollback()
    models = [
        "--select", "ad_airtime_intervals", "--select", "ad_airtime_program_day", "--select", "keywords_hors_pub",
        "--select", "emission_jour", "--select", "core_query_environmental_shares",
        "--select", "homepage_environment_by_media_by_month",
    ]
    run_dbt_command(["run", *models, "--full-refresh", "--vars", '{"ad_keyword_start_date": "2025-01-01"}'])
    try:
        with db_connection.cursor() as cur:
            cur.execute("""
                SELECT channel_name, start_paris, end_paris, nb_occurrences
                FROM public.ad_airtime_intervals
                WHERE channel_name IN ('arte', 'france2')
                ORDER BY channel_name, start_paris
            """)
            intervals = cur.fetchall()
            cur.execute("""
                SELECT pm.channel_program, ad.jour, ad.ad_minutes
                FROM public.ad_airtime_program_day ad
                JOIN public.program_metadata pm ON pm.id = ad.program_metadata_id
                WHERE ad.channel_name = 'france2'
                ORDER BY ad.jour, pm.channel_program
            """)
            program_days = cur.fetchall()
            cur.execute("""
                SELECT nom, volume_heures, pub_heures
                FROM public.emission_jour
                WHERE channel_name = 'france2' AND jour = '2025-04-07' AND pub_heures > 0
                ORDER BY nom
            """)
            emissions = cur.fetchall()
            cur.execute("""
                SELECT k.start, k.number_of_keywords, h.number_of_keywords, h.number_of_keywords_climat,
                       h.number_of_changement_climatique_constat, h.number_of_keywords_biodiversite
                FROM public.keywords_hors_pub h
                JOIN public.keywords k ON k.id = h.id AND k.start = h.start
                ORDER BY k.start
            """)
            hors_pub = cur.fetchall()
            cur.execute("""
                SELECT COUNT(*),
                       COUNT(*) FILTER (WHERE env_hors_pub_heures IS NULL OR climat_hors_pub_heures IS NULL
                                        OR biodiversite_hors_pub_heures IS NULL OR ressources_hors_pub_heures IS NULL
                                        OR pub_heures IS NULL),
                       COUNT(*) FILTER (WHERE env_hors_pub_heures > env_heures OR pub_heures > volume_heures)
                FROM public.emission_jour
            """)
            emission_checks = cur.fetchone()
            cur.execute("""
                SELECT sum_duration_minutes, sum_duration_minutes_hors_pub, "% environnement total",
                       "% environnement total hors pub", "% climat", "% climat hors pub", "% biodiversite",
                       "% biodiversite hors pub", "% ressources", "% ressources hors pub"
                FROM public.core_query_environmental_shares
                WHERE "Program Metadata - Channel Name__channel_title" = 'Arte' AND start = '2025-01-27'
            """)
            shares = cur.fetchall()
            cur.execute("""
                SELECT avg, avg_hors_pub FROM public.homepage_environment_by_media_by_month
                WHERE channel_title = 'Arte' AND start = '2025-01-01'
            """)
            homepage = cur.fetchall()
            cur.execute("""
                SELECT COUNT(*) FROM public.core_query_environmental_shares
                WHERE "% environnement total hors pub" IS DISTINCT FROM "% environnement total"
            """)
            nb_weeks_changed = cur.fetchone()[0]
        db_connection.rollback()
        # the sponsorship of arte (the jingle and the OTHER fragment are left out), the four 30 s ads of france2
        # (Paris time, UTC+2)
        assert intervals == [
            ("arte", datetime.datetime(2025, 2, 1, 20, 51), datetime.datetime(2025, 2, 1, 20, 51, 4), 1),
            ("france2", datetime.datetime(2025, 4, 7, 13, 10), datetime.datetime(2025, 4, 7, 13, 10, 30), 1),
            ("france2", datetime.datetime(2025, 4, 7, 13, 39, 50), datetime.datetime(2025, 4, 7, 13, 40, 20), 1),
            ("france2", datetime.datetime(2025, 4, 7, 13, 45), datetime.datetime(2025, 4, 7, 13, 45, 30), 1),
            ("france2", datetime.datetime(2025, 4, 7, 19, 50), datetime.datetime(2025, 4, 7, 19, 50, 30), 1),
        ]
        # JT 13h (13:00 - 13:40): 30 s at 13:10 and the 10 s of the ad crossing its end; the ads at 13:45 and
        # 19:50 are outside the monitored programs
        assert program_days == [("JT 13h", datetime.date(2025, 4, 7), pytest.approx(40 / 60))]
        # volume_heures keeps the airtime of the grid, pub_heures holds the ads
        assert [(nom, float(volume), float(pub)) for nom, volume, pub in emissions] == [
            ("JT 13h", pytest.approx(40 / 60), pytest.approx(40 / 60 / 60)),
        ]
        # the only keyword said during a classified ad: "climatique" of the arte segment of 20:50 (stored in UTC by
        # the seed), its only direct keyword
        assert hors_pub == [(datetime.datetime(2025, 2, 1, 19, 50), 1, 0, 0, 0, 0)]
        nb_rows, nb_null, nb_above = emission_checks
        assert nb_rows > 0 and nb_null == 0 and nb_above == 0
        # Arte, week of 2025-01-27: 10 min of environment out of 65, 9 of climate; the 20 s window of "climatique"
        # leaves the "hors pub" numerators; the sponsorship (20:51) is after the monitored programs: same
        # denominator; the historical columns are unchanged
        assert [tuple(map(float, row)) for row in shares] == [(
            65, 65, pytest.approx(10 / 65), pytest.approx((10 - 1 / 3) / 65), pytest.approx(9 / 65),
            pytest.approx((9 - 1 / 3) / 65), pytest.approx(0.0717948717948718), pytest.approx(0.0717948717948718),
            pytest.approx(0.1076923076923077), pytest.approx(0.1076923076923077),
        )]
        assert nb_weeks_changed == 1
        assert [tuple(map(float, row)) for row in homepage] == [
            (pytest.approx(100 * 10 / 65), pytest.approx(100 * (10 - 1 / 3) / 65)),
        ]
    finally:
        run_dbt_command(["run", *models, "--full-refresh"])


def test_keywords_occurrence_methods(db_connection):
    """The provisional and nominal methods, recomputed from public.keywords_occurrences (created by the import, absent
    from the test database before this test): counts by 20 s window, hrfp, stop words, ads, program days and the new
    columns of the shares. The occurrences are on the arte segment of 2025-02-01 20:50 (Paris) whose "climatique" is
    said during the classified sponsorship (20:51:00 - 20:51:04, test_ad_airtime); the models are rebuilt from 2025,
    then the table is dropped and the models restored."""
    from sqlalchemy import create_engine

    from postgres.schemas.models import Keywords_Occurrences

    db_connection.rollback()
    engine = create_engine(
        f"postgresql://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}@{os.getenv('POSTGRES_HOST')}:"
        f"{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"
    )
    Keywords_Occurrences.__table__.create(engine, checkfirst=True)
    segment_start = "2025-02-01 19:50:00+00"
    segment_ms = int(datetime.datetime(2025, 2, 1, 19, 50, tzinfo=datetime.timezone.utc).timestamp() * 1000)
    # keyword, theme, seconds after the start of the segment, in a stop word
    occurrences = [
        # said during the sponsorship (20:51:03 Paris): out of nominal, kept by provisional (window 3)
        ("climatique", "changement_climatique_constat", 63.084, False),
        # a repetition in a stop word (window 0): out of provisional, kept by nominal
        ("climatique", "changement_climatique_constat", 5, True),
        # indirect, next to the direct biodiversity occurrence of window 2: counted as direct (hrfp)
        ("naturelle", "biodiversite_concepts_generaux_indirectes", 25, False),
        ("biodiversité", "biodiversite_concepts_generaux", 45, False),
        # indirect without a direct occurrence of its subject nearby: not counted
        ("pétrole", "ressources_indirectes", 110, False),
    ]
    rows = [
        {
            "id": f"pytest_occ_{i}",
            "segment_id": "pytest_segment_arte",
            "segment_start": segment_start,
            "channel_name": "arte",
            "channel_title": "Arte",
            "channel_program": "28 minutes",
            "channel_program_type": "Information - Magazine",
            "program_metadata_id": None,
            "country": "france",
            "keyword": keyword,
            "theme": theme,
            "category": "",
            "timestamp_ms": segment_ms + int(seconds * 1000),
            "is_timestamp_estimated": False,
            "char_start": i * 10,
            "matched_text": keyword,
            "context": keyword,
            "context_keyword_start": 0,
            "is_in_stop_word": in_stop_word,
        }
        for i, (keyword, theme, seconds, in_stop_word) in enumerate(occurrences)
    ]
    # before the start date (occurrences_start_date): left out
    rows.append({**rows[0], "id": "pytest_occ_2024", "segment_id": "pytest_segment_2024",
                 "segment_start": "2024-02-03 19:50:00+00",
                 "timestamp_ms": segment_ms - 364 * 86400 * 1000})
    with engine.begin() as conn:
        conn.execute(Keywords_Occurrences.__table__.insert(), rows)
    models = [
        "--select", "keywords_occurrence_counts", "--select", "keywords_occurrence_program_day",
        "--select", "core_query_environmental_shares", "--select", "homepage_environment_by_media_by_month",
    ]
    variables = '{"occurrences_start_date": "2025-01-01", "ad_keyword_start_date": "2025-01-01"}'
    try:
        run_dbt_command(["run", "--select", "ad_airtime_intervals", "--select", "ad_airtime_program_day",
                         "--vars", variables])
        run_dbt_command(["run", *models, "--full-refresh", "--vars", variables])
        with db_connection.cursor() as cur:
            cur.execute("""
                SELECT method, jour, channel_title, duration_minutes, is_ad_classified, number_of_keywords,
                       number_of_keywords_climat, number_of_changement_climatique_constat,
                       number_of_keywords_biodiversite, number_of_biodiversite_concepts_generaux,
                       number_of_keywords_ressources
                FROM public.keywords_occurrence_counts
                ORDER BY method
            """)
            counts = cur.fetchall()
            cur.execute("""
                SELECT method, channel_program, ad_minutes, nb_weeks_ad_estimate, crise_env_minutes,
                       climat_total_minutes, biodiversite_total_minutes, ressource_total_minutes
                FROM public.keywords_occurrence_program_day
                ORDER BY method
            """)
            program_days = cur.fetchall()
            cur.execute("""
                SELECT "% environnement total", "sum_duration_minutes_provisional", "% environnement total provisional",
                       "% climat provisional", "% biodiversite provisional", "% ressources provisional",
                       "sum_duration_minutes_nominal", "% environnement total nominal"
                FROM public.core_query_environmental_shares
                WHERE "Program Metadata - Channel Name__channel_title" = 'Arte' AND start = '2025-01-27'
            """)
            shares = cur.fetchall()
            cur.execute("""
                SELECT COUNT(*) FROM public.core_query_environmental_shares
                WHERE "% environnement total provisional" IS NOT NULL
            """)
            nb_weeks_provisional = cur.fetchone()[0]
            cur.execute("""
                SELECT avg_provisional, avg_nominal FROM public.homepage_environment_by_media_by_month
                WHERE channel_title = 'Arte' AND start = '2025-01-01'
            """)
            homepage = cur.fetchall()
        db_connection.rollback()
        # nominal: climate in window 0, biodiversity in windows 1 (hrfp) and 2; provisional: climate in window 3.
        # The ads of arte are classified only up to 2000-01-02 (test_ad_coverage): nominal not meaningful
        assert counts == [
            ("nominal", datetime.date(2025, 2, 1), "Arte", 45, False, 3, 1, 1, 2, 2, 0),
            ("provisional", datetime.date(2025, 2, 1), "Arte", 45, False, 3, 1, 1, 2, 2, 0),
        ]
        # the sponsorship is after the end of the program (20:50): no ad minutes; no classified day before: no
        # estimate
        assert program_days == [
            ("nominal", "28 minutes", 0, 0, 1.0, pytest.approx(1 / 3), pytest.approx(2 / 3), 0),
            ("provisional", "28 minutes", 0, 0, 1.0, pytest.approx(1 / 3), pytest.approx(2 / 3), 0),
        ]
        # the historical share is unchanged (test_ad_airtime); the new ones on the 45 minutes of the program day with
        # occurrences; nominal empty as the ads are not classified
        assert [tuple(None if v is None else float(v) for v in row) for row in shares] == [(
            pytest.approx(10 / 65), 45, pytest.approx(1 / 45), pytest.approx(1 / 3 / 45), pytest.approx(2 / 3 / 45),
            0, None, None,
        )]
        assert nb_weeks_provisional == 1
        # 2025-02-01 is a Saturday: its week, the only one with occurrences, starts in January
        assert [tuple(None if v is None else float(v) for v in row) for row in homepage] == [
            (pytest.approx(100 / 45), None),
        ]
    finally:
        with engine.begin() as conn:
            Keywords_Occurrences.__table__.drop(conn, checkfirst=True)
        run_dbt_command(["run", "--select", "ad_airtime_intervals", "--select", "ad_airtime_program_day"])
        run_dbt_command(["run", *models, "--full-refresh"])
        engine.dispose()
