import re
from pathlib import Path

import jsonschema
import pytest

from quotaclimat.data_ingestion.advertising.s03_classification.sector_and_brand import classification_schema
from quotaclimat.data_ingestion.advertising.s03_classification.sector_and_brand.classification_schema import (
    AD_ONLY_FIELDS,
    WITHOUT_BRAND_FIELDS,
    build_ad_classification_model,
    build_subcategory_model,
)

# the prompts of e1_classify_ad and e4_classify_subcat (importing them would need the advertising dependencies, not
# installed for the tests)
PROMPT = Path(classification_schema.__file__).parent / "prompts" / "ad_type.yaml"
SUBCAT_PROMPT = PROMPT.with_name("subcat.yaml")
SubCategoryClassification = build_subcategory_model(["FOD1", "FOD2"])
AdClassification = build_ad_classification_model(["PCB", "AUT"])
NOTHING = dict.fromkeys(AdClassification.model_fields)
AD = {
    **NOTHING,
    "observations": "A toothpaste tube on a bathroom shelf.",
    "content_type": "AD",
    "ad_type_confidence": "HIGH",
    "ad_type_confidence_notes": "",
}
UNBRANDED = {
    **AD,
    "brand_evidence": "a blue tube",
    "brand_source": "NOT_IDENTIFIABLE",
    "brand_name": "Colgate",
    "ad_subject": "PRODUCT",
    "product_type": "dentifrice",
    "sector_code": "PCB",
    "sector_confidence": "HIGH",
}
BRANDED = {**UNBRANDED, "brand_evidence": "SIGNAL on the tube", "brand_source": "ON_SCREEN", "brand_name": "Signal"}


def grammar() -> dict:
    # the schema the endpoint turns into its generation grammar
    return AdClassification.model_json_schema()


def test_brand_not_identifiable_empties_every_field_after_it():
    answer = AdClassification.model_validate(UNBRANDED)
    assert all(getattr(answer, field) is None for field in WITHOUT_BRAND_FIELDS)
    assert answer.content_type == "AD"


def test_identified_brand_is_kept():
    assert AdClassification.model_validate(BRANDED).brand_name == "Signal"


def test_the_text_null_or_none_is_read_as_null():
    answer = AdClassification.model_validate({**BRANDED, "brand_name": " NULL ", "product_name": "None"})
    assert (answer.brand_name, answer.product_name) == (None, None)
    assert (answer.brand_source, answer.product_type, answer.sector_code) == ("ON_SCREEN", "dentifrice", "PCB")


@pytest.mark.parametrize("evidence", ["null", "None"])
def test_a_null_text_evidence_means_that_nothing_names_the_brand(evidence):
    answer = AdClassification.model_validate({**BRANDED, "brand_evidence": evidence})
    assert answer.brand_source == "NOT_IDENTIFIABLE"
    assert all(getattr(answer, field) is None for field in WITHOUT_BRAND_FIELDS)


def test_the_grammar_allows_only_nulls_once_no_evidence_names_the_brand():
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(UNBRANDED, grammar())
    jsonschema.validate({**AD, "brand_source": "NOT_IDENTIFIABLE"}, grammar())
    jsonschema.validate(BRANDED, grammar())


def test_the_grammar_ties_the_brand_source_to_the_evidence():
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({**AD, "brand_source": "ON_SCREEN"}, grammar())  # no evidence, yet a source
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({**AD, "brand_evidence": "SIGNAL on the tube", "brand_source": "NOT_IDENTIFIABLE"}, grammar())


def test_the_grammar_requires_every_key():
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({k: v for k, v in BRANDED.items() if k != "sector_reasoning"}, grammar())


def test_a_sponsorship_keeps_its_brand_but_no_product_nor_sector():
    sponsorship = {
        **BRANDED,
        "sponsorship_formula": "la météo avec Tramier",
        "content_type": "SPONSORSHIP",
        "brand_evidence": "la météo avec Tramier",
        "brand_source": "SPOKEN",
        "brand_name": "Tramier",
    }
    # the grammar leaves the product and sector of a clip that isn't an ad to the model...
    jsonschema.validate(sponsorship, grammar())
    # ...and the validation empties them
    answer = AdClassification.model_validate(sponsorship)
    assert (answer.brand_source, answer.brand_name) == ("SPOKEN", "Tramier")
    assert all(getattr(answer, field) is None for field in AD_ONLY_FIELDS)


def output_format_keys(prompt_path: Path) -> list[str]:
    prompt = prompt_path.read_text(encoding="utf-8")
    output_format = prompt.split("# Output format", 1)[1].split("user_prompt:", 1)[0]
    return re.findall(r'^\s*"(\w+)":', output_format, re.MULTILINE)


def test_the_schema_has_the_keys_of_the_prompt_output_format_in_its_order():
    # the endpoint generates the keys in the order of the schema, the prompt explains them in its own
    identified, unidentified = (list(v["properties"]) for v in grammar()["anyOf"])
    assert output_format_keys(PROMPT) == identified == unidentified


def test_the_subcategory_schema_has_the_keys_of_its_prompt_in_its_order_all_required():
    schema = SubCategoryClassification.model_json_schema()
    assert output_format_keys(SUBCAT_PROMPT) == list(schema["properties"]) == schema["required"]
    assert list(schema["properties"]).index("reasoning") < list(schema["properties"]).index("sub_category_code")


def test_the_subcategory_grammar_allows_null_but_only_the_codes_of_the_sector():
    answer = {"observations": "A camembert box.", "reasoning": "A cheese.", "sub_category_code": "FOD2", "confidence": "HIGH"}
    schema = SubCategoryClassification.model_json_schema()
    jsonschema.validate(answer, schema)
    jsonschema.validate({**answer, "sub_category_code": None, "confidence": "LOW"}, schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({**answer, "sub_category_code": "AUT11"}, schema)


def test_the_notes_come_before_what_they_decide():
    keys = list(grammar()["anyOf"][0]["properties"])
    assert keys.index("observations") < keys.index("sponsorship_formula") < keys.index("content_type")
    assert keys.index("brand_evidence") < keys.index("brand_source") < keys.index("brand_name")
    assert keys.index("brand_name") < min(keys.index(field) for field in AD_ONLY_FIELDS)
    assert keys.index("product_type") < keys.index("sector_reasoning") < keys.index("sector_code")
