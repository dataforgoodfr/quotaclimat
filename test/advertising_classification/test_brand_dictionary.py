import pandas as pd

from quotaclimat.data_ingestion.advertising.tools import brand_dictionary

TIERS = brand_dictionary.build(
    {
        "marques_type_1": pd.DataFrame([]),
        "marques_type_2": pd.DataFrame(
            [
                {"nom_marque": "Signal", "secteur": "PCB", "catégorie": "PCB1", "mots_clés_produit": "dentifrice"},
                {"nom_marque": "Signal", "secteur": "PCB", "catégorie": "PCB2", "mots_clés_produit": "brosse à dents"},
            ]
        ),
        "marques_type_3": pd.DataFrame([]),
    }
)


def match(ad_type: dict) -> dict:
    return brand_dictionary.match(TIERS, ad_type["brand_name"], brand_dictionary.sold(ad_type), None)


def test_keywords_found_in_the_product_type_when_the_product_has_a_name():
    result = match({"brand_name": "Signal", "product_type": "dentifrice", "product_name": "White Now"})
    assert (result["method"], result["subcat_code"]) == ("dict_tier2", "PCB1")


def test_answer_without_product_type_still_matched_on_its_product_name():
    # answers of e1_classify_ad written before product_type
    result = match({"brand_name": "Signal", "product_name": "brosse à dents"})
    assert (result["method"], result["subcat_code"]) == ("dict_tier2", "PCB2")


def test_product_name_alone_does_not_give_the_keyword():
    result = match({"brand_name": "Signal", "product_name": "White Now"})
    assert result["method"] == "dict_tier2_no_kw"
