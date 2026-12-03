from quotaclimat.data_processing.mediatree.keyword.keyword import THEME_KEYWORDS
from rrs.dictionary.subject import insecurity, environmental_health, purchase_power

def _scope_keywords(keywords: list, scope: str) -> list:
    """Keywords tagged with this scope or with "both" (purchase_power micro/macro split)."""
    return [k for k in keywords if k.get("scope") in (scope, "both")]


subjects = {
    "climate": {"keywords": THEME_KEYWORDS, "title": "Climat"},
    "insecurity": {"keywords": insecurity.keywords, "title": "Migrations"},
    "environmental_health": {"keywords": environmental_health.keywords, "title": "Santé environnementale"},
    # The two purchase_power subjects share one keyword file: each entry carries a "scope"
    # ("micro", "macro" or "both") that says which subject it feeds.
    "purchase_power": {
        "keywords": _scope_keywords(purchase_power.keywords, "micro"),
        "title": "Pouvoir d'achat (micro)",
    },
    "purchase_power_macro": {
        "keywords": _scope_keywords(purchase_power.keywords, "macro"),
        "title": "Pouvoir d'achat (macro)",
    },
}
