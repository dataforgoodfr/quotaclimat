"""Brand group proposals (quotaclimat/data_ingestion/advertising/s05_enrichment/e01_brand_groups), without any network:
the INPI responses are real ones (assets/), shortened, plus two results added to the search to test the
exact-name and status filters (FR5189659 "DIOR", 1000001 expired)."""

import io
from datetime import date
from pathlib import Path

from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import run as run_module

import requests

from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import (
    registries,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.inpi import (
    InpiClient,
    InpiQuotaExceeded,
    InpiUnavailable,
    Notice,
    looks_like_company,
    is_alive,
    parse_notice,
    name_key,
    parse_search,
    search_term,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.propose import (
    KnownCompanies,
    choose_holder,
    clean_siren,
    core_key,
    name_contains_brand,
    parse_nice_classes,
    propose_row,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.registries import (
    Company,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.run import (
    brands_to_process,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.sheet import (
    BrandInventorySheet,
)

ASSETS = Path(__file__).parent / "assets"
TODAY = date(2026, 10, 2)


def test_parse_search():
    results = parse_search((ASSETS / "inpi_search_dior.xml").read_bytes())
    assert [(r.application_number, r.mark, r.status, r.applicant) for r in results] == [
        (
            "5284729",
            "NOTHING BUT DIOR, J’ADORE",
            "Demande publiée",
            "PARFUMS CHRISTIAN DIOR",
        ),
        (
            "5237808",
            "DIOR ADDICT TOFFEE GLOW",
            "Marque enregistrée",
            "PARFUMS CHRISTIAN DIOR",
        ),
        ("5189659", "DIOR", "Marque enregistrée", "CHRISTIAN DIOR COUTURE"),
        ("1000001", "Dior", "Marque expirée", "OLD HOLDER"),
    ]


def test_parse_notice_current_holder_not_representative():
    notice = parse_notice((ASSETS / "inpi_notice_FR5189659.xml").read_bytes())
    assert notice == Notice(
        application_number="5189659",
        mark="DIOR",
        feature="Word",
        status="Marque enregistrée",
        holder_name="CHRISTIAN DIOR COUTURE",
        holder_siren="612035832",
        holder_is_company=True,
        classes={20, 24, 30, 40, 41, 42},
        holder_country="FR",
    )


def test_parse_notice_holder_registered_abroad():
    notice = parse_notice((ASSETS / "inpi_notice_foreign_holder.xml").read_bytes())
    assert (notice.holder_name, notice.holder_siren, notice.holder_country, notice.holder_is_company) == (
        "Inter IKEA Systems B.V.", None, "NL", True,
    )


def test_parse_notice_applicant_when_no_current_holder():
    xml = """<TradeMark><ApplicationNumber>1</ApplicationNumber>
        <ApplicantDetails><Applicant PersonType="PP">
          <ApplicantIdentifier identifierKindCode="FR">123456789</ApplicantIdentifier>
        </Applicant></ApplicantDetails></TradeMark>"""
    notice = parse_notice(xml)
    assert (notice.holder_siren, notice.holder_is_company, notice.classes) == (
        "123456789",
        False,
        set(),
    )


def test_search_term_without_punctuation():
    # an apostrophe in the Solr query makes the INPI answer HTTP 500
    assert search_term("Comme J'aime") == "Comme J aime"
    assert search_term("L’Oréal [Paris]") == "L Oréal Paris"
    assert search_term('Mc "Donald\'s"') == "Mc Donald s"
    assert search_term("!!!") == ""


def test_search_without_term_sends_nothing():
    session = FakeInpiSession()
    assert InpiClient("user", "password", delay_sec=0, session=session).search("?!") == []
    assert session.requests == []


def test_search_error_message(monkeypatch):
    session = FakeInpiSession()
    error = FakeResponse(status_code=500)
    error.url = "https://api-gateway.inpi.fr/services/apidiffusion/api/marques/search"
    error.text = "Erreur inattendue, requête SolR corrompue."
    monkeypatch.setattr(session, "request", lambda method, url, timeout, **kwargs: error)
    client = InpiClient("user", "password", delay_sec=0, session=session)
    try:
        client.search("Dior")
        raise AssertionError("no error raised")
    except requests.HTTPError as e:
        assert str(e) == "INPI search: HTTP 500 'Erreur inattendue, requête SolR corrompue.'"


def test_quota_wait_from_retry_after_header_and_request_counts(monkeypatch):
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import inpi

    waits = []
    monkeypatch.setattr(inpi.time, "sleep", waits.append)
    session = FakeInpiSession()
    answers = iter([
        FakeResponse(status_code=429, headers={"X-Rate-Limit-Retry-After-Seconds": "5"}),
        FakeResponse(search_page([("1", "ACME")], count=1), headers={"X-Rate-Limit-Remaining": "86"}),
    ])
    monkeypatch.setattr(session, "request", lambda method, url, timeout, **kwargs: next(answers))
    client = InpiClient("user", "password", delay_sec=0, session=session)
    assert [r.mark for r in client.search("Acme")] == ["ACME"]
    # the wait of the header (plus one second), then the same request again
    assert 6 in waits
    assert dict(client.request_counts) == {"login": 2, "search": 2}
    # with the quota left given by the last answer
    assert client.requests_summary == "4 INPI requests (login 2, search 2), 86 left in the quota"


def test_quota_wait_too_long_stops(monkeypatch):
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import inpi

    waits = []
    monkeypatch.setattr(inpi.time, "sleep", waits.append)
    session = FakeInpiSession()
    monkeypatch.setattr(
        session, "request",
        lambda method, url, timeout, **kwargs: FakeResponse(
            status_code=429, headers={"x-rate-limit-retry-after-seconds": "7200"}
        ),
    )
    try:
        InpiClient("user", "password", delay_sec=0, session=session).search("Acme")
        raise AssertionError("no error raised")
    except InpiQuotaExceeded as e:
        assert str(e).startswith("INPI quota exceeded after 3 INPI requests (login 2, search 1): retry after 7200 s (2.0 h)")
    # no useless wait
    assert 7201 not in waits


def test_quota_still_exceeded_after_waiting(monkeypatch):
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import inpi

    monkeypatch.setattr(inpi.time, "sleep", lambda seconds: None)
    session = FakeInpiSession()
    monkeypatch.setattr(session, "request", lambda method, url, timeout, **kwargs: FakeResponse(status_code=429))
    try:
        InpiClient("user", "password", delay_sec=0, session=session).search("Acme")
        raise AssertionError("no error raised")
    except InpiQuotaExceeded as e:
        assert "still exceeded" in str(e)


def test_method_not_allowed_stops(monkeypatch):
    session = FakeInpiSession()
    error = FakeResponse(status_code=405)
    error.url = "https://api-gateway.inpi.fr/services/apidiffusion/api/marques/search"
    error.text = '{"title":"Method Not Allowed","status":405,"detail":"Request method \'POST\' not supported"}'
    calls = []
    monkeypatch.setattr(session, "request", lambda method, url, timeout, **kwargs: calls.append(url) or error)
    try:
        InpiClient("user", "password", delay_sec=0, session=session).search("Acme")
        raise AssertionError("no error raised")
    except InpiUnavailable as e:
        assert str(e).startswith("INPI API unavailable after 3 INPI requests (login 2, search 1): INPI search: HTTP 405")
    # not tried again: the gateway refuses every search
    assert len(calls) == 1


def test_network_error_tried_again(monkeypatch):
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import inpi

    waits = []
    monkeypatch.setattr(inpi.time, "sleep", waits.append)
    session = FakeInpiSession()
    answers = iter([
        requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead(0 bytes read, 2 more expected)"),
        FakeResponse(search_page([("1", "ACME")], count=1)),
    ])

    def request(method, url, timeout, **kwargs):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(session, "request", request)
    client = InpiClient("user", "password", delay_sec=0, session=session)
    assert [r.mark for r in client.search("Acme")] == ["ACME"]
    assert inpi.NETWORK_RETRY_WAIT_SEC in waits


def test_network_error_raised_after_retries(monkeypatch):
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import inpi

    monkeypatch.setattr(inpi.time, "sleep", lambda seconds: None)
    session = FakeInpiSession()

    def request(method, url, timeout, **kwargs):
        raise requests.ConnectionError("reset")

    monkeypatch.setattr(session, "request", request)
    try:
        InpiClient("user", "password", delay_sec=0, session=session).search("Acme")
        raise AssertionError("no error raised")
    except requests.ConnectionError:
        pass


def test_is_alive():
    assert is_alive("Marque enregistrée")
    assert is_alive("MARQUE_RENOUVELÉE")
    assert is_alive("Demande publiée")
    assert not is_alive("Marque expirée")
    assert not is_alive("MARQUE_DÉCHUE")
    # international (WO) results have no status; European (EU) statuses are in English
    assert is_alive(None)
    assert is_alive("Registered")
    assert is_alive("Application published")
    assert not is_alive("Application withdrawn")
    assert not is_alive("Registration expired")
    assert not is_alive("Registration cancelled")


class FakeResponse:
    def __init__(self, content=b"", status_code=200, json_data=None, headers=None):
        self.content = content
        self.status_code = status_code
        self._json = json_data
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._json


class FakeInpiSession:
    """As the API gateway: GET authenticate sets the XSRF cookie (401), the login requires it in the header
    and rotates it, then search and notices from the assets."""

    def __init__(self):
        self.cookies = {}
        self.headers = {}
        self.requests = []
        self.login_body = None

    def get(self, url, timeout):
        assert url.endswith("/services/uaa/api/authenticate")
        self.cookies["XSRF-TOKEN"] = "token1"
        return FakeResponse(status_code=401)

    def post(self, url, json, timeout):
        assert url.endswith("/auth/login")
        if self.headers.get("X-XSRF-TOKEN") != "token1":
            return FakeResponse(status_code=403)
        self.login_body = json
        self.cookies["XSRF-TOKEN"] = "token2"
        return FakeResponse()

    def request(self, method, url, timeout, **kwargs):
        self.requests.append((method, url, kwargs, dict(self.headers)))
        if url.endswith("/search"):
            if kwargs["json"]["position"] > 0:
                # the asset is the first page of 451 results: the next ones are empty here
                return FakeResponse(search_page([], count=451))
            return FakeResponse((ASSETS / "inpi_search_dior.xml").read_bytes())
        if url.endswith("/notice/FR5189659"):
            return FakeResponse((ASSETS / "inpi_notice_FR5189659.xml").read_bytes())
        return FakeResponse(status_code=404)


def test_brand_notices_exact_name_in_force_only():
    session = FakeInpiSession()
    client = InpiClient("user", "password", delay_sec=0, session=session)
    notices = client.brand_notices("Dior")
    # partial matches ("DIOR ADDICT...") and the expired trademark are not fetched
    assert [n.application_number for n in notices] == ["5189659"]
    method, url, kwargs, headers = session.requests[0]
    assert (method, url.rsplit("/", 1)[-1]) == ("POST", "search")
    assert kwargs["json"]["collections"] == ["FR"]
    assert kwargs["json"]["query"] == '[Mark="Dior"]'
    assert session.login_body == {
        "username": "user",
        "password": "password",
        "rememberMe": True,
    }
    assert headers["X-XSRF-TOKEN"] == "token2"
    # first page, second (empty) page, then the notice
    assert [(r[1].rsplit("/", 1)[-1], r[2].get("json", {}).get("position")) for r in session.requests] == [
        ("search", 0), ("search", 100), ("FR5189659", None),
    ]


def test_parse_search_marks_escaped_twice():
    # as returned by the API for "Comme J'aime": the apostrophe escaped twice
    xml = search_page([("4365907", "COMME J&amp;apos;AIME"), ("5240557", "COMME J’AIME PAS CONFISERIE")], count=2)
    results = parse_search(xml)
    assert [r.mark for r in results] == ["COMME J'AIME", "COMME J’AIME PAS CONFISERIE"]
    assert name_key(results[0].mark) == name_key("Comme J'aime")


def test_brand_notices_reads_at_most_max_notices(monkeypatch):
    session = FakeInpiSession()
    urls = []

    def request(method, url, timeout, **kwargs):
        urls.append(url)
        if url.endswith("/search"):
            marks = [(str(n), "ACME") for n in range(5)] if kwargs["json"]["position"] == 0 else []
            return FakeResponse(search_page(marks, count=5))
        return FakeResponse((ASSETS / "inpi_notice_FR5189659.xml").read_bytes())

    monkeypatch.setattr(session, "request", request)
    notices = InpiClient("user", "password", delay_sec=0, session=session).brand_notices("Acme")
    # 5 trademarks in force named like the brand, only the first 3 notices read (INPI_MAX_NOTICES): the
    # notices make most of the requests of a run
    assert len(notices) == 3
    assert sum("/notice/" in url for url in urls) == 3


def search_page(marks: list[tuple[str, str]], count: int) -> bytes:
    """Search answer with these (application number, mark) results, out of count in total."""
    results = "".join(
        f'<result><fields><field name="ApplicationNumber"><value>{number}</value></field>'
        f'<field name="Mark"><value>{mark}</value></field>'
        f'<field name="MarkCurrentStatusCode"><value>Marque renouvelée</value></field></fields></result>'
        for number, mark in marks
    )
    return f"<trademarkSearch><metadata><count>{count}</count></metadata><results>{results}</results></trademarkSearch>".encode()


def test_brand_notices_skip_unreadable_notice(monkeypatch):
    """A notice the gateway refuses (HTTP 403, seen on EU19429104) is skipped, the other ones are read."""
    session = FakeInpiSession()

    def request(method, url, timeout, **kwargs):
        if url.endswith("/search"):
            return FakeResponse(search_page([("1", "ACME"), ("5189659", "ACME")], count=2))
        if url.endswith("/notice/FR1"):
            return FakeResponse(b"<!DOCTYPE html><html><head><title>gateway</title>", status_code=403)
        return FakeResponse((ASSETS / "inpi_notice_FR5189659.xml").read_bytes())

    monkeypatch.setattr(session, "request", request)
    client = InpiClient("user", "password", delay_sec=0, session=session)
    assert [n.notice_number for n in client.brand_notices("Acme")] == ["FR5189659"]


def test_brand_notices_other_notice_errors_raised(monkeypatch):
    session = FakeInpiSession()

    def request(method, url, timeout, **kwargs):
        if url.endswith("/search"):
            return FakeResponse(search_page([("1", "ACME")], count=1))
        return FakeResponse(status_code=500)

    monkeypatch.setattr(session, "request", request)
    client = InpiClient("user", "password", delay_sec=0, session=session)
    try:
        client.brand_notices("Acme")
        raise AssertionError("no error raised")
    except requests.HTTPError as e:
        assert e.response.status_code == 500


def test_brand_notices_european_and_international_when_no_french_one(monkeypatch):
    """VOLKSWAGEN: no French trademark, international (WO, without status) and European (EU) ones,
    the answer below is the real one, shortened."""
    wo_search = b"""<trademarkSearch><metadata><count>3</count></metadata><results>
      <result documentId="1892865"><xml href="https://api-gateway.inpi.fr/services/apidiffusion/api/marques/notice/WO1892865"/>
        <fields><field name="ApplicationNumber"><value>1892865</value></field>
        <field name="Mark"><value>VOLKSWAGEN</value></field>
        <field name="DEPOSANT"><value>Volkswagen Aktiengesellschaft</value></field></fields></result>
      <result documentId="19197838"><xml href="https://api-gateway.inpi.fr/services/apidiffusion/api/marques/notice/EU19197838"/>
        <fields><field name="ApplicationNumber"><value>19197838</value></field>
        <field name="Mark"><value>VOLKSWAGEN GROUP DIGITAL SOLUTIONS [ PORTUGAL ]</value></field>
        <field name="MarkCurrentStatusCode"><value>Application withdrawn</value></field></fields></result>
      <result documentId="1"><xml href="https://api-gateway.inpi.fr/services/apidiffusion/api/marques/notice/EU1"/>
        <fields><field name="ApplicationNumber"><value>1</value></field>
        <field name="Mark"><value>Volkswagen</value></field>
        <field name="MarkCurrentStatusCode"><value>Application withdrawn</value></field></fields></result>
    </results></trademarkSearch>"""
    # real WO notice, shortened: no PersonType, a legal entity, the name in free format lines
    wo_notice = b"""<TradeMark><RegistrationOfficeCode>WO</RegistrationOfficeCode><ApplicationNumber>1892865</ApplicationNumber>
      <MarkFeature>Word</MarkFeature>
      <GoodsServicesDetails><GoodsServices><ClassDescriptionDetails>
        <ClassDescription><ClassNumber>09</ClassNumber></ClassDescription>
      </ClassDescriptionDetails></GoodsServices></GoodsServicesDetails>
      <ApplicantDetails><Applicant>
        <ApplicantIdentifier>1742848</ApplicantIdentifier>
        <ApplicantLegalEntity>Joint Stock Company</ApplicantLegalEntity>
        <ApplicantIncorporationState>DE</ApplicantIncorporationState>
        <ApplicantAddressBook><FormattedNameAddress>
          <Name><FreeFormatName><FreeFormatNameDetails>
            <FreeFormatNameLine>Volkswagen Aktiengesellschaft</FreeFormatNameLine>
          </FreeFormatNameDetails></FreeFormatName></Name>
          <Address><AddressCountryCode>DE</AddressCountryCode></Address>
        </FormattedNameAddress></ApplicantAddressBook>
      </Applicant></ApplicantDetails></TradeMark>"""
    session = FakeInpiSession()
    requests_sent = []

    def request(method, url, timeout, **kwargs):
        collections = kwargs.get("json", {}).get("collections")
        requests_sent.append((url.rsplit("/", 1)[-1], collections))
        if url.endswith("/search"):
            return FakeResponse(search_page([], count=0) if collections == ["FR"] else wo_search)
        return FakeResponse(wo_notice)

    monkeypatch.setattr(session, "request", request)
    notices = InpiClient("user", "password", delay_sec=0, session=session).brand_notices("Volkswagen")
    assert requests_sent == [("search", ["FR"]), ("search", ["EU", "WO"]), ("WO1892865", None)]
    assert [(n.holder_name, n.holder_siren, n.holder_country, n.notice_number, n.classes) for n in notices] == [
        ("Volkswagen Aktiengesellschaft", None, "DE", "WO1892865", {9}),
    ]
    holder = choose_holder(notices, None)
    row = propose_row("Volkswagen", holder, None, None, None, KnownCompanies(), TODAY)
    # the holder's name contains the brand: the brand is the company
    assert row["entreprise"] == "Volkswagen"
    assert "titulaire INPI Volkswagen Aktiengesellschaft (société étrangère, pays DE), marque WO1892865" in row["commentaires"]


def test_eu_update_record_holder_from_search_result(monkeypatch):
    """Real EU notice, shortened: an update record with the holder identifier only (no name)."""
    eu_notice = b"""<TradeMark operationCode="Insert"><RegistrationOfficeCode>EM</RegistrationOfficeCode>
      <ApplicationNumber>019197838</ApplicationNumber><MarkCurrentStatusCode>Registered</MarkCurrentStatusCode>
      <ApplicantDetails><Applicant operationCode="Delete"><ApplicantIdentifier>2349167</ApplicantIdentifier></Applicant></ApplicantDetails>
      <RepresentativeDetails><Representative><RepresentativeLegalEntity>Legal Person</RepresentativeLegalEntity>
        <RepresentativeAddressBook><FormattedNameAddress><Name><FormattedName><LastName>GULDE &amp; PARTNER</LastName>
        </FormattedName></Name></FormattedNameAddress></RepresentativeAddressBook></Representative></RepresentativeDetails>
    </TradeMark>"""
    notice = parse_notice(eu_notice)
    # the representative is never taken for the holder
    assert (notice.holder_name, notice.holder_is_company) == (None, False)

    def eu_search(applicant):
        return f"""<trademarkSearch><metadata><count>1</count></metadata><results>
          <result><xml href="https://api-gateway.inpi.fr/services/apidiffusion/api/marques/notice/EU19197838"/>
          <fields><field name="ApplicationNumber"><value>19197838</value></field>
          <field name="Mark"><value>ACME</value></field>
          <field name="MarkCurrentStatusCode"><value>Registered</value></field>
          <field name="DEPOSANT"><value>{applicant}</value></field></fields></result></results></trademarkSearch>""".encode()

    for applicant, kept in [("Acme Holding GmbH", True), ("Jean Dupont", False)]:
        session = FakeInpiSession()
        answers = {"search": [FakeResponse(search_page([], count=0)), FakeResponse(eu_search(applicant))]}

        def request(method, url, timeout, answers=answers, **kwargs):
            if url.endswith("/search"):
                return answers["search"].pop(0)
            return FakeResponse(eu_notice)

        monkeypatch.setattr(session, "request", request)
        notices = InpiClient("user", "password", delay_sec=0, session=session).brand_notices("Acme")
        # a natural person is never kept
        assert [n.holder_name for n in notices] == ([applicant] if kept else [])


def test_looks_like_company():
    assert looks_like_company("Volkswagen Aktiengesellschaft")
    assert looks_like_company("Amazon Technologies, Inc.")
    assert looks_like_company("CARREFOUR SA")
    assert not looks_like_company("Jean Dupont")
    assert not looks_like_company(None)


def test_search_reads_all_pages(monkeypatch):
    """ALAIN AFFLELOU: the trademarks named exactly like the brand are old ones, after 200 more recent
    trademarks containing its words (most recent first)."""
    pages = {
        0: search_page([(str(i), f"ALAIN AFFLELOU {i}") for i in range(100)], count=215),
        100: search_page([(str(i), f"AFFLELOU {i}") for i in range(100, 200)], count=215),
        200: search_page([("4125732", "ALAIN AFFLELOU")] + [(str(i), f"X {i}") for i in range(14)], count=215),
    }
    session = FakeInpiSession()
    positions = []

    def request(method, url, timeout, **kwargs):
        positions.append(kwargs["json"]["position"])
        return FakeResponse(pages[kwargs["json"]["position"]])

    monkeypatch.setattr(session, "request", request)
    client = InpiClient("user", "password", delay_sec=0, session=session)
    results = client.search("Alain Afflelou")
    assert positions == [0, 100, 200]
    assert len(results) == 215
    assert [r.application_number for r in results if r.mark == "ALAIN AFFLELOU"] == ["4125732"]
    # never more than max_results
    positions.clear()
    assert len(client.search("Alain Afflelou", max_results=100)) == 100
    assert positions == [0]


def notice(number, siren, name, classes):
    return Notice(
        number, "X", "Word", "Marque enregistrée", name, siren, True, set(classes)
    )


def test_holder_registered_abroad_without_siren(monkeypatch):
    """IKEA: the trademark holders are companies registered abroad, without SIREN."""
    foreign = parse_notice((ASSETS / "inpi_notice_foreign_holder.xml").read_bytes())
    old = Notice("1084780", "IKEA", "Word", "Marque renouvelée", "INTER-IKEA AG", None, True, {20}, "CH")
    holder = choose_holder([foreign, old], {20})
    assert (holder.name, holder.siren, holder.country, holder.other_holders) == (
        "Inter IKEA Systems B.V.", "", "NL", ["INTER-IKEA AG (CH)"],
    )

    lookups = []
    monkeypatch.setattr(registries, "wikidata_ultimate_parent", lambda siren: lookups.append("wikidata"))
    monkeypatch.setattr(registries, "gleif_lei", lambda siren: lookups.append("gleif siren"))
    monkeypatch.setattr(
        registries, "gleif_lei_by_name", lambda name, country: Company(name, "LEI_IKEA") if country == "NL" else None
    )
    monkeypatch.setattr(registries, "gleif_ultimate_parent", lambda lei: Company("Stichting INGKA Foundation", "LEI_PARENT"))

    class FakeInpi:
        def brand_notices(self, brand):
            return [foreign, old]

    row = run_module.propose("IKEA", "FHI", FakeInpi(), {"FHI": {20, 21}}, KnownCompanies(), TODAY)
    # no SIREN: neither Wikidata nor GLEIF by SIREN
    assert lookups == []
    assert (row["entreprise"], row["societe_mere_ultime"], row["e_statut"], row["smu_statut"]) == (
        "IKEA", "Stichting INGKA Foundation", "non vérifié", "à vérifier",
    )
    assert row["commentaires"].startswith(
        "job 2026-10-02 : entreprise : titulaire INPI Inter IKEA Systems B.V. (société étrangère, pays NL)"
    )
    assert "LEI du titulaire trouvé par son nom et son pays : LEI_IKEA" in row["commentaires"]

    # the company already in the tab with its ultimate parent (another IKEA brand): reused, no lookup
    monkeypatch.setattr(registries, "gleif_lei_by_name", lambda name, country: lookups.append("gleif name"))
    known = KnownCompanies.from_rows([{
        "marque": "IKEA", "entreprise": "IKEA", "societe_mere_ultime": "INGKA", "smu_statut": "vérifié",
    }])
    row = run_module.propose("IKEA Food", "FHI", FakeInpi(), {"FHI": {20}}, known, TODAY)
    assert (row["entreprise"], row["societe_mere_ultime"], row["smu_statut"], lookups) == ("IKEA", "INGKA", "vérifié", [])
    assert "entreprise et société mère ultime reprises de la marque IKEA" in row["commentaires"]


def test_choose_holder_by_sector_classes():
    notices = [
        notice("3", "111", "COUTURE", {25, 30}),
        notice("2", "222", "PARFUMS", {3}),
        notice("1", "222", "PARFUMS", {3, 35}),
    ]
    holder = choose_holder(notices, {3})
    assert (holder.siren, holder.application_number, holder.other_holders) == (
        "222",
        "2",
        [],
    )
    # without the sector's classes: the holder of the most trademarks, others listed
    holder = choose_holder(notices, None)
    assert (holder.siren, holder.other_holders) == ("222", ["COUTURE (111)"])
    assert holder.in_sector_classes
    # no trademark in the sector's classes (Amazon): all trademarks, flagged for the human check
    holder = choose_holder(notices, {12})
    assert (holder.siren, holder.in_sector_classes) == ("222", False)
    row = propose_row("Acme", holder, None, None, None, KnownCompanies(), TODAY)
    assert "aucune marque lue dans les classes de Nice du secteur" in row["commentaires"]
    assert choose_holder([], {12}) is None


def test_parse_nice_classes():
    rows = [
        ("PCB", "3; 5; 8"),
        ("AUT", "12,37"),
        ("FSI", 36),
        ("PUB", None),
        (None, "3"),
    ]
    assert parse_nice_classes(rows) == {"PCB": {3, 5, 8}, "AUT": {12, 37}, "FSI": {36}}


def test_propose_row_company_and_ultimate_parent():
    """Free: the holder FREE is the company, named like the brand; its ultimate parent from GLEIF
    (consolidation) before Wikidata, to check."""
    holder = choose_holder([notice("5205049", "421938861", "FREE", {38})], None)
    row = propose_row(
        "Free",
        holder,
        wikidata_parent=Company("Iliad Holding", "Q1239347"),
        gleif_lei=Company("FREE", "LEI_FREE"),
        gleif_parent=Company("ILIAD", "LEI_ILIAD", "342376332", "FR"),
        known=KnownCompanies(),
        today=TODAY,
    )
    assert row == {
        "marque": "Free",
        "entreprise": "Free",
        "pays_siege_social": "FR",
        "siren": "421938861",
        # looked up afterwards by run.fill_departments
        "departement_siege_social": "",
        "societe_mere_ultime": "ILIAD",
        "smu_pays": "FR",
        "smu_siren": "342376332",
        "smu_departement": "",
        "e_statut": "non vérifié",
        "smu_statut": "à vérifier",
        "commentaires": (
            "job 2026-10-02 : entreprise : titulaire INPI FREE (SIREN 421938861), marque FR5205049 ; "
            "LEI du titulaire trouvé par son SIREN : LEI_FREE ; GLEIF : société mère ultime ILIAD (LEI LEI_ILIAD) ; "
            "Wikidata : société mère ultime Iliad Holding (Q1239347) ; société mère ultime retenue : gleif"
        ),
    }


def test_name_contains_brand():
    assert name_contains_brand("FREE", "Free")
    assert name_contains_brand("SOCIETE FRANCAISE DU RADIOTELEPHONE - SFR", "SFR")
    assert name_contains_brand("Association des Centres Distributeurs E. LECLERC (A.C.D. Lec)", "E.Leclerc")
    assert name_contains_brand("McDonald's International Property Company", "Mc Donald's")
    assert name_contains_brand("L'OREAL", "L’Oréal")
    # whole words only
    assert not name_contains_brand("FREEDOM HOLDING", "Free")
    assert not name_contains_brand("RENAULT s.a.s.", "Dacia")
    assert not name_contains_brand("ACME", "")


def test_core_key():
    assert core_key("RENAULT s.a.s.") == core_key("Renault SA") == core_key("Groupe Renault") == "renault"
    assert core_key("Inter IKEA Systems B.V.") == "interikeasystems"
    # nothing left without the company words: the whole name
    assert core_key("Groupe SA") == "groupesa"


def test_company_already_in_the_tab():
    """Dacia, held by "RENAULT s.a.s.": the company Renault already in the tab (written for the brand
    Renault, or renamed by a human), with its ultimate parent and its status."""
    known = KnownCompanies.from_rows([
        {"marque": "Renault", "entreprise": "Renault", "societe_mere_ultime": "Renault SA (draft)", "smu_statut": "à vérifier"},
        {"marque": "Alpine", "entreprise": "Renault", "societe_mere_ultime": "Renault SA", "smu_statut": "vérifié"},
    ])
    dacia = choose_holder([notice("2", "780129987", "RENAULT s.a.s.", {12})], None)
    row = propose_row("Dacia", dacia, None, None, None, known, TODAY)
    # the verified ultimate parent wins
    assert (row["entreprise"], row["societe_mere_ultime"], row["e_statut"], row["smu_statut"]) == (
        "Renault", "Renault SA", "non vérifié", "vérifié",
    )
    # a company without a holder named like it: the holder (no company in the tab)
    row = propose_row("Dacia", dacia, None, None, None, KnownCompanies(), TODAY)
    assert row["entreprise"] == "RENAULT s.a.s."
    # a company in the tab without ultimate parent: reused, the ultimate parent looked up
    known = KnownCompanies.from_rows([{"marque": "Renault", "entreprise": "Renault"}])
    row = propose_row("Dacia", dacia, None, None, Company("RENAULT", "LEI_R"), known, TODAY)
    assert (row["entreprise"], row["societe_mere_ultime"], row["smu_statut"]) == ("Renault", "RENAULT", "à vérifier")
    assert "entreprise reprise de la marque Renault" in row["commentaires"]


def test_propose_row_parents():
    holder = choose_holder([notice("1", "123", "ACME SAS", {3})], None)
    # no GLEIF parent: Wikidata
    row = propose_row("Acme", holder, Company("Acme Group", "Q1"), None, None, KnownCompanies(), TODAY)
    assert row["societe_mere_ultime"] == "Acme Group"
    # Wikidata parent without label (SFR): not proposed, the QID kept in the commentaires
    row = propose_row("Acme", holder, Company("", "Q20967159"), None, None, KnownCompanies(), TODAY)
    assert row["societe_mere_ultime"] == ""
    assert "Wikidata : société mère ultime sans libellé (Q20967159)" in row["commentaires"]
    row = propose_row("Acme", holder, None, None, None, KnownCompanies(), TODAY)
    assert "aucune société mère trouvée" in row["commentaires"]
    nothing = propose_row("Acme", None, None, None, None, KnownCompanies(), TODAY)
    # nothing found: no status, for a human to fill in
    assert (nothing["marque"], nothing["entreprise"], nothing["e_statut"], nothing["smu_statut"]) == ("Acme", "", "", "")
    assert row["smu_statut"] == ""
    assert "aucune marque en vigueur à ce nom" in nothing["commentaires"]


def test_print_rows_tab_separated():
    out = io.StringIO()
    run_module.print_rows([{"marque": "Acme", "entreprise": "ACME\tSAS", "commentaires": "ligne 1\nligne 2", "x": "ignored"}], out)
    lines = out.getvalue().splitlines()
    assert lines[0] == "----- BRAND GROUPS PROPOSALS (tab-separated) -----"
    assert lines[1].split("\t") == [
        "marque", "entreprise", "pays_siege_social", "siren", "departement_siege_social", "e_statut",
        "societe_mere_ultime", "smu_pays", "smu_siren", "smu_departement", "smu_statut", "actionnaire_maj_ultime",
        "amu_statut", "commentaires",
    ]
    assert lines[2].split("\t") == ["Acme", "ACME SAS"] + [""] * 11 + ["ligne 1 ligne 2"]
    assert lines[3] == "----- END OF BRAND GROUPS PROPOSALS -----"


def test_brands_to_process():
    rows = [
        ("Dior", "COSM", 100),
        ("DIOR", "COSM", 300),
        ("Dior", "LUXE", 50),
        ("Škoda", "AUTO", 200),
        ("Already Listed", "FOOD", 1000),
        ("", "FOOD", 10),
        # empty answers of the classification model, not brands
        ("null", "FOOD", 5000),
        ("None", "FOOD", 5000),
    ]
    assert brands_to_process(rows, {"alreadylisted"}, max_brands=10) == [
        ("DIOR", "COSM"),
        ("Škoda", "AUTO"),
    ]
    assert brands_to_process(rows, set(), max_brands=1) == [("Already Listed", "FOOD")]


def test_gleif_and_wikidata(monkeypatch):
    calls = []

    def fake_get(url, headers, timeout, params=None):
        calls.append((url, params, headers))
        if url.endswith("/lei-records"):
            return FakeResponse(
                json_data={
                    "data": [
                        {
                            "id": "FUNDLEI",
                            "attributes": {
                                "entity": {
                                    "category": "FUND",
                                    "legalName": {"name": "FONDS"},
                                }
                            },
                        },
                        {
                            "id": "96950005T49LGF6G2042",
                            "attributes": {
                                "entity": {
                                    "category": "GENERAL",
                                    "legalName": {"name": "CHRISTIAN DIOR COUTURE"},
                                }
                            },
                        },
                    ]
                }
            )
        if url.endswith("/ultimate-parent"):
            return FakeResponse(status_code=404)
        return FakeResponse(
            json_data={
                "results": {
                    "bindings": [
                        {
                            "parent": {
                                "value": "http://www.wikidata.org/entity/Q504998"
                            },
                            "parentLabel": {"value": "LVMH"},
                        },
                    ]
                }
            }
        )

    monkeypatch.setattr(registries.requests, "get", fake_get)
    assert registries.gleif_lei("612035832", delay_sec=0) == Company(
        "CHRISTIAN DIOR COUTURE", "96950005T49LGF6G2042"
    )
    assert calls[0][1] == {
        # GLEIF stores SIRENs with or without spaces (EDF: "552 081 317"), the comma is an OR
        "filter[entity.registeredAs]": "612035832,612 035 832",
        "filter[entity.jurisdiction]": "FR",
    }
    assert registries.gleif_ultimate_parent("96950005T49LGF6G2042", delay_sec=0) is None
    assert registries.wikidata_ultimate_parent("612035832", delay_sec=0) == Company(
        "LVMH", "Q504998"
    )
    assert 'wdt:P1616 "612035832"' in calls[2][1]["query"]
    assert all("QuotaClimat" in c[2]["User-Agent"] for c in calls)
    # company registered abroad: by exact legal name and country
    assert registries.gleif_lei_by_name("CHRISTIAN DIOR COUTURE", "FR", delay_sec=0) == Company(
        "CHRISTIAN DIOR COUTURE", "96950005T49LGF6G2042"
    )
    assert calls[-1][1] == {"filter[entity.legalName]": "CHRISTIAN DIOR COUTURE", "filter[entity.legalAddress.country]": "FR"}
    # never put anything else than a SIREN in the SPARQL query
    assert registries.wikidata_ultimate_parent('1" } DROP', delay_sec=0) is None


def test_wikidata_ultimate_parent_without_label(monkeypatch):
    """SFR: the parent has no label in fr, en nor mul, the label service returns its QID."""
    queries = []

    def fake_get(url, headers, timeout, params=None):
        queries.append(params["query"])
        return FakeResponse(json_data={"results": {"bindings": [{
            "parent": {"value": "http://www.wikidata.org/entity/Q20967159"},
            "parentLabel": {"value": "Q20967159"},
        }]}})

    monkeypatch.setattr(registries.requests, "get", fake_get)
    assert registries.wikidata_ultimate_parent("343059564", delay_sec=0) == Company("", "Q20967159")
    assert 'wikibase:language "fr,en,mul"' in queries[0]
    # the chain of parent organizations up to an item without parent
    assert "wdt:P749+ ?parent" in queries[0] and "FILTER NOT EXISTS { ?parent wdt:P749 ?above }" in queries[0]


def test_registry_retried_on_overloaded_service(monkeypatch):
    """Wikidata query service answering HTTP 502: tried again after a wait."""
    answers = iter([
        FakeResponse(status_code=502),
        FakeResponse(json_data={"results": {"bindings": [{
            "parent": {"value": "http://www.wikidata.org/entity/Q1"}, "parentLabel": {"value": "Acme Group"},
        }]}}),
    ])
    waits = []
    monkeypatch.setattr(registries.time, "sleep", waits.append)
    monkeypatch.setattr(registries.requests, "get", lambda url, headers, timeout, params=None: next(answers))
    assert registries.wikidata_ultimate_parent("123456789", delay_sec=0) == Company("Acme Group", "Q1")
    assert waits == [0, registries.RETRY_WAIT_SEC]


def test_brand_proposed_when_a_registry_fails(monkeypatch):
    """Wikidata still failing after its retries: the INPI holder is kept, the failure noted."""
    def failing(siren):
        raise registries.requests.HTTPError("502 Server Error: Bad Gateway")

    monkeypatch.setattr(registries, "wikidata_ultimate_parent", failing)
    monkeypatch.setattr(registries, "gleif_lei", lambda siren: None)
    monkeypatch.setattr(registries, "head_office_department", lambda siren: "92")
    holder_notice = notice("1", "781452511", "ACME SAS", {3})

    class FakeInpi:
        def brand_notices(self, brand):
            return [holder_notice]

    row = run_module.propose("Acme", None, FakeInpi(), {}, KnownCompanies(), TODAY)
    assert (row["entreprise"], row["siren"], row["departement_siege_social"], row["societe_mere_ultime"]) == (
        "Acme", "781452511", "92", "",
    )
    assert "Wikidata indisponible pendant le job, société mère à rechercher" in row["commentaires"]
    assert "aucune société mère trouvée" not in row["commentaires"]

    # the department lookup failing: the SIREN kept, the department left to a human
    def failing_department(siren):
        raise registries.requests.HTTPError("503 Server Error")

    monkeypatch.setattr(registries, "head_office_department", failing_department)
    monkeypatch.setattr(registries, "wikidata_ultimate_parent", lambda siren: Company("Acme Group", "Q1"))
    row = run_module.propose("Acme", None, FakeInpi(), {}, KnownCompanies(), TODAY)
    assert (row["siren"], row["departement_siege_social"], row["societe_mere_ultime"]) == ("781452511", "", "Acme Group")
    assert (
        "Recherche d'entreprises indisponible pendant le job, département du siège de l'entreprise à rechercher"
        in row["commentaires"]
    )
    assert "société mère à rechercher" not in row["commentaires"]


def test_siren_and_department_of_a_company_already_in_the_tab(monkeypatch):
    """Dacia, held by RENAULT s.a.s.: the SIREN and department of the company Renault of the tab, never
    the holder's when the tab has none (the holder can be another legal entity)."""
    lookups = []
    monkeypatch.setattr(registries, "head_office_department", lambda siren: lookups.append(siren) or "78")
    dacia = notice("2", "780129987", "RENAULT s.a.s.", {12})

    class FakeInpi:
        def brand_notices(self, brand):
            return [dacia]

    tab = {"marque": "Renault", "entreprise": "Renault", "societe_mere_ultime": "Renault SA", "smu_statut": "vérifié"}
    # SIREN typed by a human, read as a number by the sheet: leading zeros put back
    known = KnownCompanies.from_rows([{**tab, "siren": "5 520 135", "departement_siege_social": "92"}])
    row = run_module.propose("Dacia", "AUT", FakeInpi(), {}, known, TODAY)
    assert (row["entreprise"], row["siren"], row["departement_siege_social"], lookups) == ("Renault", "005520135", "92", [])

    # a SIREN without department: looked up
    known = KnownCompanies.from_rows([{**tab, "siren": "780129987"}])
    row = run_module.propose("Dacia", "AUT", FakeInpi(), {}, known, TODAY)
    assert (row["siren"], row["departement_siege_social"], lookups) == ("780129987", "78", ["780129987"])

    # no SIREN in the tab: left empty, for a human
    row = run_module.propose("Dacia", "AUT", FakeInpi(), {}, KnownCompanies.from_rows([tab]), TODAY)
    assert (row["siren"], row["departement_siege_social"]) == ("", "")
    assert "SIREN de l'entreprise à compléter" in row["commentaires"]
    # another row of the company with its SIREN completes the first one
    known = KnownCompanies.from_rows([tab, {"marque": "Alpine", "entreprise": "Renault", "siren": "780129987"}])
    row = run_module.propose("Dacia", "AUT", FakeInpi(), {}, known, TODAY)
    assert (row["societe_mere_ultime"], row["siren"]) == ("Renault SA", "780129987")


def test_clean_siren():
    assert clean_siren("552 081 317") == "552081317"
    assert clean_siren("552.081.317") == "552081317"
    assert clean_siren("5520135") == "005520135"
    assert clean_siren("") == clean_siren(None) == clean_siren("à vérifier") == clean_siren("55208131766522") == ""


def test_head_office_department(monkeypatch):
    calls = []

    def fake_get(url, headers, timeout, params=None):
        calls.append((url, params))
        return FakeResponse(json_data={"results": [
            {"siren": "999999999", "siege": {"departement": "13"}},
            {"siren": "552081317", "siege": {"departement": "75", "code_postal": "75008"}},
        ]})

    monkeypatch.setattr(registries.requests, "get", fake_get)
    assert registries.head_office_department("552081317", delay_sec=0) == "75"
    assert calls[0] == ("https://recherche-entreprises.api.gouv.fr/search", {"q": "552081317", "per_page": 5})
    # only the company with exactly this SIREN
    assert registries.head_office_department("111111111", delay_sec=0) is None
    # never anything else than a SIREN in the request
    assert registries.head_office_department("ACME", delay_sec=0) is None
    assert len(calls) == 2


class FakeSheetsSession:
    def __init__(self, tabs):
        self.tabs = tabs
        self.appended = []

    def get(self, url, timeout, params=None):
        tab = url.split("/values/")[1].split("!")[0].strip("'")
        if tab not in self.tabs:
            return FakeResponse(status_code=400)
        rows = self.tabs[tab][:1] if url.endswith("!1:1") else self.tabs[tab]
        return FakeResponse(json_data={"values": rows})

    def post(self, url, json, timeout, params=None):
        self.appended.append((url, params, json))
        return FakeResponse()


def test_sheet_read_and_append_by_column_name():
    session = FakeSheetsSession(
        {"Marques": [["marque", "groupe", "statut", "siren"], ["Dior", "LVMH"]]}
    )
    sheet = BrandInventorySheet(session, "SHEET_ID")
    assert sheet.read("Marques") == [
        {"marque": "Dior", "groupe": "LVMH", "statut": "", "siren": ""}
    ]
    assert sheet.read("Unknown tab") == []
    assert sheet.header("Unknown tab") == []
    sheet.append(
        "Marques",
        [
            {
                "marque": "Acme",
                "groupe": "ACME",
                "statut": "non vérifié",
                "lei": "dropped",
            }
        ],
    )
    url, params, body = session.appended[0]
    assert url.endswith("/values/'Marques'!A1:append")
    assert params == {"valueInputOption": "RAW", "insertDataOption": "INSERT_ROWS"}
    assert body == {"values": [["Acme", "ACME", "non vérifié", ""]]}


# ---- identity of the companies and of their ultimate parents, completion of the rows of the tab ----

from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups import complete as complete_module  # noqa: E402
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.complete import (  # noqa: E402
    Registries,
    complete_row,
    complete_rows,
    is_the_holder,
    noted_holder,
)
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.propose import Identity  # noqa: E402
from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.sheet import column_letter  # noqa: E402


def test_lei_record_siren_with_spaces_and_country():
    record = {"id": "549300X3UK4GG3FNMO06", "attributes": {"entity": {
        "legalName": {"name": "ELECTRICITE DE FRANCE"}, "registeredAs": "552 081 317", "jurisdiction": "FR",
        "legalAddress": {"country": "FR"},
    }}}
    assert registries._company_from_lei_record(record) == Company(
        "ELECTRICITE DE FRANCE", "549300X3UK4GG3FNMO06", "552081317", "FR"
    )
    # registered abroad: its registration number is no SIREN
    record["attributes"]["entity"].update(registeredAs="33012345", jurisdiction="NL", legalAddress={"country": "NL"})
    assert registries._company_from_lei_record(record).siren == ""
    assert registries.gleif_lei("ACME", delay_sec=0) is None


def test_wikidata_parent_siren_and_country(monkeypatch):
    """One line per SIREN x country of the parent: one company, the first 9-digit SIREN."""
    def fake_get(url, headers, timeout, params=None):
        assert "wdt:P17/wdt:P297 ?country" in params["query"]
        return FakeResponse(json_data={"results": {"bindings": [
            {"parent": {"value": "http://www.wikidata.org/entity/Q504998"}, "parentLabel": {"value": "LVMH"},
             "siren": {"value": "775 670 417"}, "country": {"value": "FR"}},
            {"parent": {"value": "http://www.wikidata.org/entity/Q504998"}, "parentLabel": {"value": "LVMH"},
             "siren": {"value": "123"}},
        ]}})

    monkeypatch.setattr(registries.requests, "get", fake_get)
    assert registries.wikidata_ultimate_parent("612035832", delay_sec=0) == Company("LVMH", "Q504998", "775670417", "FR")
    assert registries.wikidata_item("Q504998", delay_sec=0) == Company("LVMH", "Q504998", "775670417", "FR")
    assert registries.wikidata_item("Q1 } DROP", delay_sec=0) is None


def test_parent_reused_with_its_identity():
    known = KnownCompanies.from_rows([
        {"marque": "Renault", "entreprise": "Renault", "pays_siege_social": "FR", "siren": "780129987",
         "departement_siege_social": "78", "societe_mere_ultime": "Renault SA", "smu_statut": "vérifié"},
        # the identity of the parent written on another row of the company
        {"marque": "Alpine", "entreprise": "Renault", "societe_mere_ultime": "Renault SA", "smu_pays": "FR",
         "smu_siren": "441639465", "smu_departement": "92"},
    ])
    dacia = choose_holder([notice("2", "780129987", "RENAULT s.a.s.", {12})], None)
    row = propose_row("Dacia", dacia, None, None, None, known, TODAY)
    assert {k: row[k] for k in ("pays_siege_social", "siren", "departement_siege_social", "smu_pays", "smu_siren",
                                "smu_departement", "smu_statut")} == {
        "pays_siege_social": "FR", "siren": "780129987", "departement_siege_social": "78",
        "smu_pays": "FR", "smu_siren": "441639465", "smu_departement": "92", "smu_statut": "vérifié",
    }


def test_foreign_company_country():
    holder = choose_holder([Notice("1", "IKEA", "Word", "Marque", "Inter IKEA Systems B.V.", None, True, {20}, "NL")], None)
    row = propose_row("IKEA", holder, None, None, Company("INGKA", "LEI_P", "", "NL"), KnownCompanies(), TODAY)
    assert (row["pays_siege_social"], row["siren"], row["smu_pays"], row["smu_siren"]) == ("NL", "", "NL", "")


def test_noted_holder():
    assert noted_holder(
        "job 2026-10-02 : entreprise : titulaire INPI Association des Centres Distributeurs E. LECLERC (A.C.D. Lec) "
        "(SIREN 784434268), marque FR123 ; autres titulaires : X (111111111)"
    ) == complete_module.NotedHolder("Association des Centres Distributeurs E. LECLERC (A.C.D. Lec)", Identity("FR", "784434268"))
    assert noted_holder("titulaire INPI Inter IKEA Systems B.V. (société étrangère, pays NL), marque EU1") == (
        complete_module.NotedHolder("Inter IKEA Systems B.V.", Identity("NL"))
    )
    assert noted_holder("corrigé à la main") is None
    assert noted_holder(None) is None


def test_is_the_holder():
    assert is_the_holder("FREE", "Free", "Free")
    assert is_the_holder("RENAULT s.a.s.", "Renault", "Dacia")
    assert is_the_holder("SOCIETE FRANCAISE DU RADIOTELEPHONE - SFR", "SFR", "SFR")
    # another legal entity, or a company corrected by a human
    assert not is_the_holder("RENAULT TRUCKS", "Renault", "Renault Trucks")
    assert not is_the_holder("ACME HOLDING", "Danone", "Activia")


class FakeRegistries:
    """Registry answers by function, recording the calls."""

    def __init__(self, monkeypatch, **answers):
        self.calls = []
        for name in ("wikidata_ultimate_parent", "gleif_lei", "gleif_lei_by_name", "gleif_ultimate_parent",
                     "gleif_lei_record", "wikidata_item", "head_office_department"):
            monkeypatch.setattr(registries, name, self._answer(name, answers.get(name, {})))

    def _answer(self, name, by_args):
        def answer(*args):
            self.calls.append((name, *args))
            value = by_args.get(args[0] if len(args) == 1 else args)
            if isinstance(value, Exception):
                raise value
            return value
        answer.__name__ = name
        return answer


JOB_NOTE = "job 2026-10-02 : entreprise : titulaire INPI FREE (SIREN 421938861), marque FR5205049"


def test_complete_company_identity_from_the_job_note(monkeypatch):
    fake = FakeRegistries(monkeypatch, head_office_department={"421938861": "75"})
    row = {"marque": "Free", "entreprise": "Free", "e_statut": "non vérifié", "societe_mere_ultime": "Iliad",
           "smu_statut": "vérifié", "commentaires": JOB_NOTE}
    cells = complete_row(row, KnownCompanies.from_rows([row]), Registries())
    assert cells == {"pays_siege_social": "FR", "siren": "421938861", "departement_siege_social": "75"}
    assert fake.calls == [("head_office_department", "421938861")]

    # company corrected by a human: the holder of the note is not it
    human = {**row, "entreprise": "Iliad"}
    assert complete_row(human, KnownCompanies.from_rows([human]), Registries()) == {}

    # never a cell already filled in, nor another country than the one written by a human
    filled = {**row, "pays_siege_social": "DE", "departement_siege_social": "13"}
    assert complete_row(filled, KnownCompanies.from_rows([filled]), Registries()) == {}


def test_complete_from_another_row_of_the_company(monkeypatch):
    fake = FakeRegistries(monkeypatch)
    rows = [
        {"marque": "Renault", "entreprise": "Renault", "pays_siege_social": "FR", "siren": "780129987",
         "departement_siege_social": "78", "societe_mere_ultime": "Renault SA", "smu_statut": "vérifié",
         "smu_pays": "FR", "smu_siren": "441639465", "smu_departement": "92"},
        # written by a human, without anything else
        {"marque": "Dacia", "entreprise": "Renault"},
    ]
    assert complete_rows(rows, Registries()) == [(1, "Dacia", {
        "pays_siege_social": "FR", "siren": "780129987", "departement_siege_social": "78",
        "societe_mere_ultime": "Renault SA", "smu_statut": "vérifié",
        "smu_pays": "FR", "smu_siren": "441639465", "smu_departement": "92",
    })]
    assert fake.calls == []


def test_complete_ultimate_parent_searched_again(monkeypatch):
    """Ultimate parent and status both empty (a human cleared 'à vérifier'): searched again, GLEIF finding the
    LEI of the SIREN stored with spaces."""
    fake = FakeRegistries(
        monkeypatch,
        gleif_lei={"552081317": Company("ELECTRICITE DE FRANCE", "LEI_EDF", "552081317", "FR")},
        gleif_ultimate_parent={"LEI_EDF": Company("ETAT FRANCAIS", "LEI_ETAT", "110000015", "FR")},
        head_office_department={"552081317": "75", "110000015": "75"},
    )
    row = {"marque": "EDF", "entreprise": "EDF", "pays_siege_social": "FR", "siren": "552081317",
           "societe_mere_ultime": "", "smu_statut": "", "commentaires": "corrigé à la main"}
    cells = complete_row(row, KnownCompanies.from_rows([row]), Registries())
    assert cells == {
        "departement_siege_social": "75", "societe_mere_ultime": "ETAT FRANCAIS", "smu_statut": "à vérifier",
        "smu_pays": "FR", "smu_siren": "110000015", "smu_departement": "75",
    }
    # still 'à vérifier' without parent: not searched again
    fake.calls.clear()
    waiting = {**row, "departement_siege_social": "75", "smu_statut": "à vérifier"}
    assert complete_row(waiting, KnownCompanies.from_rows([waiting]), Registries()) == {}
    assert fake.calls == []


def test_complete_foreign_holder_parent(monkeypatch):
    FakeRegistries(
        monkeypatch,
        gleif_lei_by_name={("Inter IKEA Systems B.V.", "NL"): Company("Inter IKEA Systems B.V.", "LEI_IKEA", "", "NL")},
        gleif_ultimate_parent={"LEI_IKEA": Company("Stichting INGKA Foundation", "LEI_P", "", "NL")},
    )
    row = {"marque": "IKEA", "entreprise": "IKEA",
           "commentaires": "job : entreprise : titulaire INPI Inter IKEA Systems B.V. (société étrangère, pays NL)"}
    assert complete_row(row, KnownCompanies.from_rows([row]), Registries()) == {
        "pays_siege_social": "NL", "societe_mere_ultime": "Stichting INGKA Foundation", "smu_statut": "à vérifier",
        "smu_pays": "NL",
    }


def test_complete_parent_identity_from_the_job_note(monkeypatch):
    """The ultimate parent written by the job: its identity from the LEI noted for it, only while the parent of
    the row is still that one."""
    FakeRegistries(
        monkeypatch,
        gleif_lei_record={"LEIILIAD000000000000": Company("ILIAD", "LEIILIAD000000000000", "342376332", "FR")},
        head_office_department={"342376332": "75"},
    )
    note = JOB_NOTE + " ; GLEIF : société mère ultime ILIAD (LEI LEIILIAD000000000000) ; Wikidata : société mère ultime Iliad Holding (Q1)"
    row = {"marque": "Free", "entreprise": "Free", "pays_siege_social": "FR", "siren": "421938861",
           "departement_siege_social": "75", "societe_mere_ultime": "Iliad", "smu_statut": "vérifié",
           "commentaires": note}
    assert complete_row(row, KnownCompanies.from_rows([row]), Registries()) == {
        "smu_pays": "FR", "smu_siren": "342376332", "smu_departement": "75",
    }
    changed = {**row, "societe_mere_ultime": "Xavier Niel"}
    assert complete_row(changed, KnownCompanies.from_rows([changed]), Registries()) == {}


def test_complete_failures_and_budget(monkeypatch):
    FakeRegistries(monkeypatch, head_office_department={"421938861": requests.HTTPError("503")})
    rows = [
        {"marque": "Free", "entreprise": "Free", "siren": "421938861", "societe_mere_ultime": "Iliad"},
        {"marque": "Acme", "entreprise": "Acme", "siren": "781452511", "societe_mere_ultime": "Acme Group"},
    ]
    lookups = Registries(max_requests=1)
    # the failed lookup leaves the cell empty; the budget stops before the second row
    assert complete_rows(rows, lookups) == []
    assert (lookups.requests_sent, lookups.failures) == (1, 1)


def test_sheet_fill_empty_cells():
    session = FakeSheetsSession({"Marques": [
        ["marque", "entreprise", "siren", "departement_siege_social"],
        ["Free", "Free", "", ""],
        ["Moved", "X", "", ""],
        ["Acme", "Acme", "781452511"],
    ]})
    sheet = BrandInventorySheet(session, "SHEET_ID")
    written = sheet.fill_empty_cells("Marques", [
        (0, "Free", {"siren": "421938861", "departement_siege_social": "75", "unknown": "x"}),
        # the row moved since it was read: not written
        (1, "Dacia", {"siren": "780129987"}),
        # a human filled the cell in the meantime: kept
        (2, "Acme", {"siren": "999999999", "departement_siege_social": "92"}),
    ])
    assert written == 3
    url, params, body = session.appended[0]
    assert url.endswith("/values:batchUpdate")
    assert body == {"valueInputOption": "RAW", "data": [
        {"range": "'Marques'!C2", "values": [["421938861"]]},
        {"range": "'Marques'!D2", "values": [["75"]]},
        {"range": "'Marques'!D4", "values": [["92"]]},
    ]}
    assert [column_letter(n) for n in (1, 26, 27, 52)] == ["A", "Z", "AA", "AZ"]


# ---- uniformization of the rows of a company ----

from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.uniformize import (  # noqa: E402
    uniformize_rows,
    with_notes,
)


def _cells(changes):
    return {c.index: {column: new for column, (_, new) in c.cells.items()} for c in changes}


def test_uniformize_parent_and_shareholder_written_on_one_row():
    """The ultimate parent and the majority shareholder written on one row of the company are written on the
    others, with their identity; the spelling of the company does not matter."""
    rows = [
        {"marque": "Activia", "entreprise": "Danone", "siren": "552032534"},
        {"marque": "Evian", "entreprise": "DANONE", "societe_mere_ultime": "Danone SA", "smu_statut": "vérifié",
         "smu_pays": "FR", "smu_siren": "552 032 534", "smu_departement": "75"},
        {"marque": "Volvic", "entreprise": "Danone", "actionnaire_maj_ultime": "Flottant", "amu_statut": "non vérifié"},
        {"marque": "Free", "entreprise": "Free", "societe_mere_ultime": "Iliad"},
    ]
    changes = uniformize_rows(rows)
    assert _cells(changes) == {
        0: {"societe_mere_ultime": "Danone SA", "smu_statut": "vérifié", "smu_pays": "FR", "smu_siren": "552032534",
            "smu_departement": "75", "actionnaire_maj_ultime": "Flottant", "amu_statut": "non vérifié"},
        1: {"siren": "552032534", "actionnaire_maj_ultime": "Flottant",
            "amu_statut": "non vérifié"},
        2: {"siren": "552032534", "societe_mere_ultime": "Danone SA", "smu_statut": "vérifié", "smu_pays": "FR",
            "smu_siren": "552032534", "smu_departement": "75"},
    }
    # the source lines in the note
    assert changes[0].sources["societe_mere_ultime"] == 3
    assert changes[0].sources["actionnaire_maj_ultime"] == 4


def test_uniformize_highest_row_wins():
    rows = [
        {"marque": "Free", "entreprise": "Free", "societe_mere_ultime": "Iliad", "smu_statut": "non vérifié",
         "smu_pays": "FR"},
        # another parent with its identity: replaced, its identity cleared
        {"marque": "Freebox", "entreprise": "Free", "societe_mere_ultime": "Iliad Holding", "smu_statut": "vérifié",
         "smu_pays": "FR", "smu_siren": "999999999", "smu_departement": "75"},
        # the same parent, verified: its identity and its status win
        {"marque": "Free Mobile", "entreprise": "Free", "societe_mere_ultime": "ILIAD", "smu_statut": "vérifié",
         "smu_siren": "342376332"},
    ]
    assert _cells(uniformize_rows(rows)) == {
        0: {"smu_statut": "vérifié"},
        1: {"societe_mere_ultime": "Iliad", "smu_siren": "", "smu_departement": ""},
        2: {"societe_mere_ultime": "Iliad", "smu_pays": "FR", "smu_siren": ""},
    }


def test_uniformize_parent_to_check_only_when_no_other():
    """A parent 'à vérifier' (not used by dbt) does not win over a lower one used by dbt."""
    rows = [
        {"marque": "Dacia", "entreprise": "Renault", "societe_mere_ultime": "Nissan", "smu_statut": "à vérifier"},
        {"marque": "Alpine", "entreprise": "Renault", "societe_mere_ultime": "Renault SA", "smu_statut": ""},
        {"marque": "Renault", "entreprise": "Renault"},
    ]
    assert _cells(uniformize_rows(rows)) == {
        0: {"societe_mere_ultime": "Renault SA", "smu_statut": ""},
        2: {"societe_mere_ultime": "Renault SA"},
    }
    only_to_check = [rows[0], rows[2]]
    assert _cells(uniformize_rows(only_to_check)) == {
        1: {"societe_mere_ultime": "Nissan", "smu_statut": "à vérifier"},
    }


def test_uniformize_nothing_to_change():
    rows = [
        {"marque": "Free", "entreprise": "Free", "siren": "421 938 861", "societe_mere_ultime": "Iliad"},
        {"marque": "Freebox", "entreprise": "Free", "siren": "421938861", "societe_mere_ultime": "Iliad"},
        # alone, or without company: left as they are
        {"marque": "Acme", "entreprise": "Acme", "societe_mere_ultime": "Acme Group"},
        {"marque": "Inconnue", "entreprise": ""},
        {"marque": "Inconnue 2", "entreprise": ""},
    ]
    assert uniformize_rows(rows) == []


def test_uniformize_note_in_commentaires():
    rows = [
        {"marque": "Free", "entreprise": "Free", "societe_mere_ultime": "Iliad"},
        {"marque": "Freebox", "entreprise": "Free", "societe_mere_ultime": "Xavier Niel", "commentaires": "job 2026-10-02 : x"},
    ]
    [change] = with_notes(uniformize_rows(rows), rows, TODAY)
    assert change.cells["commentaires"] == (
        "job 2026-10-02 : x",
        f"job 2026-10-02 : x ; job {TODAY.isoformat()} : valeurs de l'entreprise Free uniformisées sur la ligne la "
        "plus haute qui les donne : societe_mere_ultime Iliad (ligne 2, avant : Xavier Niel)",
    )


def test_sheet_replace_cells():
    session = FakeSheetsSession({"Marques": [
        ["marque", "entreprise", "societe_mere_ultime", "commentaires"],
        ["Free", "Free", "Iliad", ""],
        ["Freebox", "Free", "Xavier Niel", "x"],
        ["Moved", "Free", "", ""],
        ["Edited", "Free", "Edited by a human", ""],
    ]})
    sheet = BrandInventorySheet(session, "SHEET_ID")
    written = sheet.replace_cells("Marques", [
        (1, "Freebox", {"societe_mere_ultime": ("Xavier Niel", "Iliad"), "commentaires": ("x", "x ; note"),
                        "unknown": ("", "y")}),
        # the row moved since it was read: not written
        (2, "Free Mobile", {"societe_mere_ultime": ("", "Iliad")}),
        # a human changed a cell in the meantime: the whole row is left as it is
        (3, "Edited", {"societe_mere_ultime": ("", "Iliad"), "commentaires": ("", "note")}),
    ])
    assert written == 2
    url, params, body = session.appended[0]
    assert url.endswith("/values:batchUpdate")
    assert body == {"valueInputOption": "RAW", "data": [
        {"range": "'Marques'!C3", "values": [["Iliad"]]},
        {"range": "'Marques'!D3", "values": [["x ; note"]]},
    ]}


def test_run_uniformize_writes_the_cells_and_the_note():
    session = FakeSheetsSession({"Marques": [
        ["marque", "entreprise", "societe_mere_ultime", "smu_statut", "commentaires"],
        ["Free", "Free", "Iliad", "vérifié", ""],
        ["Freebox", "Free", "", "", ""],
    ]})
    sheet = BrandInventorySheet(session, "SHEET_ID")
    assert run_module.uniformize(sheet, dry_run=True, today=TODAY) == 0
    assert session.appended == []
    assert run_module.uniformize(sheet, dry_run=False, today=TODAY) == 3
    _, _, body = session.appended[0]
    assert [d["range"] for d in body["data"]] == ["'Marques'!C3", "'Marques'!D3", "'Marques'!E3"]
    assert body["data"][2]["values"][0][0].startswith(f"job {TODAY.isoformat()} : valeurs de l'entreprise Free")


def test_airtime_by_brand_adds_spellings():
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.airtime import airtime_by_brand

    assert airtime_by_brand([("Free", 60), ("FREE", 30.0), ("Dior", None), (None, 10), ("", 5)]) == {
        name_key("Free"): 90.0,
        name_key("Dior"): 0.0,
    }


def test_airtime_updates_only_changed_rows():
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.airtime import airtime_updates

    inventory = [
        {"marque": "Free", "temps_antenne_min": "1,5"},  # same value, French decimal separator
        {"marque": "Dior", "temps_antenne_min": "3"},
        {"marque": "Never broadcast", "temps_antenne_min": ""},
        {"marque": "", "temps_antenne_min": "7"},  # no brand: left as it is
        {"marque": "Acme", "temps_antenne_min": "0"},
    ]
    seconds = {name_key("Free"): 90.0, name_key("Dior"): 125.0}
    assert airtime_updates(inventory, seconds) == [
        (1, "Dior", {"temps_antenne_min": ("3", 2.1)}),
        (2, "Never broadcast", {"temps_antenne_min": ("", 0)}),
    ]


class FakeConnection:
    def __init__(self, rows):
        self.rows = rows
        self.params = None

    def execute(self, query, params=None):
        self.params = params
        rows = self.rows

        class Result:
            def all(self):
                return rows

        return Result()


def test_update_airtime_writes_the_column():
    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.airtime import update_airtime

    session = FakeSheetsSession({"Marques": [
        ["marque", "entreprise", "temps_antenne_min"],
        ["Free", "Free", "1"],
        ["Dior", "Christian Dior Couture", "2"],
    ]})
    sheet = BrandInventorySheet(session, "SHEET_ID")
    connection = FakeConnection([("FREE", 600), ("Dior", 120)])
    assert update_airtime(sheet, connection, date(2026, 1, 1), date(2026, 12, 31), dry_run=True) == 0
    assert session.appended == []
    assert update_airtime(sheet, connection, date(2026, 1, 1), date(2026, 12, 31)) == 1
    assert connection.params == {"start": date(2026, 1, 1), "end": date(2026, 12, 31)}
    _, _, body = session.appended[0]
    assert body == {"valueInputOption": "RAW", "data": [{"range": "'Marques'!C2", "values": [[10]]}]}


def test_update_airtime_needs_the_column():
    import pytest

    from quotaclimat.data_ingestion.advertising.s05_enrichment.e01_brand_groups.airtime import update_airtime

    sheet = BrandInventorySheet(FakeSheetsSession({"Marques": [["marque"], ["Free"]]}), "SHEET_ID")
    with pytest.raises(RuntimeError, match="temps_antenne_min"):
        update_airtime(sheet, FakeConnection([]), date(2026, 1, 1), date(2026, 12, 31))


def test_parse_args_airtime():
    import pytest

    args = run_module.parse_args(["--airtime-only", "--airtime-start", "2026-01-01", "--airtime-end", "2026-12-31"])
    assert (args.airtime_only, args.airtime_start, args.airtime_end) == (True, date(2026, 1, 1), date(2026, 12, 31))
    assert run_module.parse_args([]).airtime_start is None
    for argv in (["--airtime-only"], ["--airtime-start", "2026-01-01"],
                 ["--airtime-start", "2026-12-31", "--airtime-end", "2026-01-01"]):
        with pytest.raises(SystemExit):
            run_module.parse_args(argv)
