import copy
from typing import Literal, get_args

from pydantic import BaseModel, model_validator

from quotaclimat.data_ingestion.advertising.s03_classification.utils.schema_base import (
    MODEL_CONFIG,
    SHORT_TEXT,
)
from quotaclimat.data_ingestion.advertising.tools.prediction_status import (
    CONTENT_TYPES,
)

ContentType = Literal[CONTENT_TYPES]
Confidence = Literal["HIGH", "MEDIUM", "LOW"]
AdSubject = Literal["PRODUCT", "GENERAL"]
# Where the clip shows or says the brand
BrandSource = Literal["ON_SCREEN", "SPOKEN", "BOTH", "NOT_IDENTIFIABLE"]

# The brand is kept for every content type (a sponsorship shows its sponsor); the rest describes the advertised
# product, so it only has a meaning when the clip is an ad.
BRAND_FIELDS = ("brand_evidence", "brand_source", "brand_name")
AD_ONLY_FIELDS = (
    "ad_subject",
    "product_type",
    "product_name",
    "sector_reasoning",
    "sector_code",
    "sector_confidence",
)
# Nothing in the clip names the brand (brand_evidence null): brand_source is NOT_IDENTIFIABLE and the clip is not
# classified further, every later field is null.
NOT_IDENTIFIABLE = "NOT_IDENTIFIABLE"
WITHOUT_BRAND_FIELDS = ("brand_evidence", "brand_name", *AD_ONLY_FIELDS)
# The grammar takes any text in these fields, so it lets through the text "null" that the model copies from a quoted
# template, or Python's "None": both are read as null.
NULLABLE_TEXT_FIELDS = (
    "sponsorship_formula",
    "brand_evidence",
    "brand_name",
    "product_type",
    "product_name",
    "sector_reasoning",
)


def is_null_text(value) -> bool:
    return isinstance(value, str) and value.strip().lower() in ("null", "none")


def _empty_without_brand(schema: dict) -> None:
    """Writes the rule above into the schema that guides the generation (the endpoint's grammar): two variants of
    the answer, the same up to brand_evidence. With an evidence, brand_source says where it is; without one, it is
    NOT_IDENTIFIABLE and only nulls follow."""
    schema["additionalProperties"] = False
    identified, unidentified = copy.deepcopy(schema), copy.deepcopy(schema)
    evidence = schema["properties"]["brand_evidence"]["anyOf"]
    identified["properties"]["brand_evidence"] = next(s for s in evidence if s.get("type") == "string")
    sources = [source for source in get_args(BrandSource) if source != NOT_IDENTIFIABLE]
    identified["properties"]["brand_source"] = {"enum": sources, "type": "string"}
    unidentified["properties"]["brand_source"] = {"enum": [NOT_IDENTIFIABLE], "type": "string"}
    for field in WITHOUT_BRAND_FIELDS:
        unidentified["properties"][field] = {"type": "null"}
    title = schema.get("title")
    schema.clear()
    schema.update({"title": title, "anyOf": [identified, unidentified]})


def build_ad_classification_model(sector_codes) -> type[BaseModel]:
    sector_codes = list(sector_codes)
    if not sector_codes:
        raise ValueError("sector_codes must not be empty")
    SectorCode = Literal[*tuple(sector_codes)]  # type: ignore[valid-type]

    class AdClassification(BaseModel):
        # The keys of the prompt's output format, all required, in its order: the endpoint generates them in this
        # order, so the notes come before what they decide. What the clip shows comes before what it is, the evidence
        # of the brand before the brand (nothing follows once there is none), and what is sold before the sector.
        observations: SHORT_TEXT
        sponsorship_formula: SHORT_TEXT | None
        content_type: ContentType
        ad_type_confidence: Confidence
        ad_type_confidence_notes: SHORT_TEXT
        # The brand, for every content type
        brand_evidence: SHORT_TEXT | None
        brand_source: BrandSource
        brand_name: str | None
        # Only for an ad
        ad_subject: AdSubject | None
        product_type: str | None
        product_name: str | None
        sector_reasoning: SHORT_TEXT | None
        sector_code: SectorCode | None  # type: ignore[valid-type]
        sector_confidence: Confidence | None

        model_config = {**MODEL_CONFIG, "json_schema_extra": _empty_without_brand}

        @model_validator(mode="before")
        @classmethod
        def _null_text_is_null(cls, data: dict) -> dict:
            # A "null" or "None" evidence means that nothing names the brand: NOT_IDENTIFIABLE, which empties what follows.
            if is_null_text(data.get("brand_evidence")):
                data = {**data, "brand_source": NOT_IDENTIFIABLE}
            return {
                field: None
                if field in NULLABLE_TEXT_FIELDS and is_null_text(value)
                else value
                for field, value in data.items()
            }

        @model_validator(mode="after")
        def _clear_part_b(self):
            # The grammar already empties the fields after NOT_IDENTIFIABLE; this covers a model it doesn't guide (Claude).
            if self.content_type != "AD":
                for field in AD_ONLY_FIELDS:
                    setattr(self, field, None)
            if self.brand_source == NOT_IDENTIFIABLE:
                for field in WITHOUT_BRAND_FIELDS:
                    setattr(self, field, None)
            return self

    AdClassification.__name__ = "AdClassification"
    return AdClassification


def build_subcategory_model(sub_category_codes) -> type[BaseModel]:
    sub_category_codes = list(sub_category_codes)
    if not sub_category_codes:
        raise ValueError("sub_category_codes must not be empty")
    SubCategoryCode = Literal[*tuple(sub_category_codes)]  # type: ignore[valid-type]

    class SubCategoryClassification(BaseModel):
        # Like AdClassification: all required, in the order of the prompt's output format, so the notes are
        # generated before the code they decide.
        observations: SHORT_TEXT
        reasoning: SHORT_TEXT
        sub_category_code: SubCategoryCode | None  # type: ignore[valid-type]
        confidence: Confidence

        model_config = MODEL_CONFIG

    SubCategoryClassification.__name__ = "SubCategoryClassification"
    return SubCategoryClassification
