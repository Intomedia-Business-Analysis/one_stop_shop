"""Retention v2: hvem Christine skal ringe til, regnet ud fra CSV-udtrækkene.

Porteret fra BA_scripts/retention_fase1 (kobling.py, forbrug.py, percentil.py),
hvor reglerne er forklaret og afstemt. Tallene her skal give de samme som dér.

X, "på vej ned": kundens artikelvisninger i de seneste 6 hele måneder mod de
samme 6 måneder året før, for kunder med 1-5 brugere og mindst 30 visninger året før.
Y, "ikke kommet i gang": nystartede kunder (første betalte abonnement inden for
12 måneder), målt på gennemsnitlige artikelvisninger pr. måned i de første 2
hele måneder efter startmåneden. Har kunden haft en hel måned over grænsen
efter de to målemåneder, er den kommet i gang og er ikke med (27-10-2026,
erstatter "læst noget i seneste hele måned").
En kunde er brand + Pipedrive-ID.

Kunder med 1-5 brugere (udvidet fra 1 bruger 05-11-2026): brugertallet er summen af
aftalebrugerne på kundens konti (adgangsaftalerne i B2B admin), og har kunden ingen
aftalebrugere, summen af abonnenterne (16-11-2026). Tallet er 1-5, ingen konto har
domæneadgang, og kunden har mindst ét aktivt, betalt abonnement. Kunder uden
brugertal i 20_konti er ikke med.

Filerne (20_konti, 21_abonnementer, 22_forbrug) ligger i en mappe
på appserveren. Hvert udtræk er en ny fil med datostempel (22_forbrug_13102026.csv),
aldrig overskrivning, og den nyeste pr. præfiks bruges. Vinduet ruller med
datostemplet på forbrugsfilen: seneste hele måned er måneden før.
"""

import logging
import os
from functools import lru_cache
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

BRANDS = ["Watch", "Finans"]
# Under 30 visninger året før fylder små tal (4 til 0 = -100 %) listen.
MINIMUM = 30
# Kunder med 1 til MAKS_BRUGERE brugere (samlet over konti) kommer med på listen.
MAKS_BRUGERE = 5
# Zuora skriver teksten "none" og ikke NULL.
MANGLER_PIPEDRIVE = {"none", ""}
# Sitenavne fra 21 og 23, der hedder noget andet i 22_forbrug (fundet 08-12-2026)
SITE_NAVNE = {"Finans": "finans.dk", "energywatch.eu": "energywatch.com", "amwatch.dk": "amwatch.com",
              "kommunikationsforum.dk": "kforum.dk"}


def _datamappe() -> Path:
    # Samme princip som USAGE_SNAPSHOT_DIR i v1: standardmappen på
    # Operations-drevet, og RETENTION_V2_DATA_DIR i .env overstyrer.
    standard = Path.home() / "intomedia" / "Operations - Dokumenter" / "Business Analysis" / "Retention_v2"
    return Path(os.getenv("RETENTION_V2_DATA_DIR") or standard)


def nyeste(praefiks: str) -> Path:
    filer = list(_datamappe().glob(f"{praefiks}_*.csv"))
    if not filer:
        raise FileNotFoundError(f"Ingen {praefiks}_*.csv i {_datamappe()}")
    # Datostemplet står sidst i navnet som DDMMYYYY.
    return max(filer, key=lambda f: pd.to_datetime(f.stem[-8:], format="%d%m%Y"))


def _laes(sti: Path) -> pd.DataFrame:
    # Som tekst, med tomme celler som "" og aldrig NaN.
    return pd.read_csv(sti, dtype=str, keep_default_na=False)


def data():
    """(x, y, udtræksdato) regnet på de nyeste filer.

    Cachet på filnavnene, så CSV'erne kun læses igen, når der kommer et nyt udtræk.
    """
    return _beregn(*(nyeste(p) for p in ("20_konti", "21_abonnementer", "22_forbrug")))


@lru_cache(maxsize=1)
def _beregn(konti_fil, abonnementer_fil, forbrug_fil):
    konti, abonnementer = _laes(konti_fil), _laes(abonnementer_fil)
    # Unikke nøgler: ellers dobles kunder i stilhed.
    assert konti["account_number"].is_unique, "account_number er ikke unik i 20_konti"
    assert abonnementer["dim_subscription_id"].is_unique, "dim_subscription_id er ikke unik i 21_abonnementer"

    udtraek = pd.to_datetime(forbrug_fil.stem[-8:], format="%d%m%Y")
    # Seneste hele måned. Udtrækkets egen måned er ikke slut og bruges aldrig.
    m = udtraek.to_period("M") - 1

    # --- Kunder med 1-5 brugere: ingen domæneadgang, mindst ét aktivt, betalt abonnement ---
    aktive_abb = abonnementer[abonnementer["subscription_status"] == "Active"]
    aktive_konti = aktive_abb.merge(konti[["account_number", "brand", "pipedrive_id"]], on="account_number")
    aktive_konti = aktive_konti[~aktive_konti["pipedrive_id"].isin(MANGLER_PIPEDRIVE)]
    # Betalt = har betalt og ingen prøve. Prøver, ukendte og abonnementer, der
    # mangler slagsdata i 21
    betalt_ids = set(abonnementer.loc[(abonnementer["har_betalt"] == "1") & (abonnementer["har_proeve"] != "1"), "dim_subscription_id"])
    proeve_ids = set(abonnementer.loc[(abonnementer["har_proeve"] == "1") & (abonnementer["har_betalt"] != "1"), "dim_subscription_id"])
    betalte = aktive_konti.loc[aktive_konti["dim_subscription_id"].isin(betalt_ids), ["brand", "pipedrive_id"]].drop_duplicates()

    # Brugerne lægges sammen over kundens konti. Domæneadgang på én konto tæller for kunden.
    brugere = konti[(konti["brugere_i_alt"] != "") & ~konti["pipedrive_id"].isin(MANGLER_PIPEDRIVE)].copy()
    for kolonne in ("brugere_aftale", "brugere_abonnement", "har_domaene"):
        brugere[kolonne] = pd.to_numeric(brugere[kolonne])
    pr_kunde = brugere.groupby(["brand", "pipedrive_id"], as_index=False).agg(
        aftale=("brugere_aftale", "sum"), abonnement=("brugere_abonnement", "sum"),
        domaene=("har_domaene", "max"))
    # Har kunden aftalebrugere, tælles de (adgangsaftalen i B2B admin). Ellers abonnenterne.
    pr_kunde["antal"] = pr_kunde["aftale"].where(pr_kunde["aftale"] > 0, pr_kunde["abonnement"])
    faa_brugere = pr_kunde[(pr_kunde["antal"].between(1, MAKS_BRUGERE)) & (pr_kunde["domaene"] == 0)]
    medie = betalte.merge(faa_brugere[["brand", "pipedrive_id", "antal"]], on=["brand", "pipedrive_id"])
    assert not medie.duplicated(["brand", "pipedrive_id"]).any(), "en kunde står to gange blandt kunder med 1-5 brugere"
    # Kunder uden brugertal er ikke med. Tallet vises, så en gammel 20-fil ses med det samme.
    uden_tal = len(betalte) - len(betalte.merge(pr_kunde[["brand", "pipedrive_id"]], on=["brand", "pipedrive_id"]))
    logger.warning("Retention v2: %d aktive, betalte kunder har intet brugertal i %s og er ikke med", uden_tal, konti_fil.name)

    # --- Forbrug: kun Watch og Finans, kun rækker koblet til en kunde ---
    forbrug = _laes(forbrug_fil)
    forbrug = forbrug[forbrug["brand"].isin(BRANDS) & (forbrug["pipedrive_id"] != "")].copy()
    forbrug["artikelvisninger"] = pd.to_numeric(forbrug["artikelvisninger"])

    # --- X ---
    nu = [str(m - i) for i in range(5, -1, -1)]
    aaret_foer = [str(m - 12 - i) for i in range(5, -1, -1)]

    def sum_for(maaneder):
        return forbrug[forbrug["maaned"].isin(maaneder)].groupby(["brand", "pipedrive_id"])["artikelvisninger"].sum()

    x = pd.DataFrame({"aaret_foer": sum_for(aaret_foer), "aaret": sum_for(nu)}).fillna(0).astype(int).reset_index()
    x = x.merge(medie[["brand", "pipedrive_id", "antal"]], on=["brand", "pipedrive_id"])
    x = x[x["aaret_foer"] >= MINIMUM].copy()
    x["aendring"] = x["aaret"] / x["aaret_foer"] - 1

    # --- Y: nystartede, startet de seneste 12 måneder ---
    # Startdato = kundens tidligste aktive, betalte abonnement på tværs af konti.
    # En prøve tæller ikke: nystartet betyder, at kunden er begyndt at betale.
    aktive_konti = aktive_konti.assign(start=pd.to_datetime(aktive_konti["subscription_startdate"], errors="coerce"))
    betalte_abb = aktive_konti[aktive_konti["dim_subscription_id"].isin(betalt_ids)]
    start = betalte_abb.groupby(["brand", "pipedrive_id"], as_index=False)["start"].min()
    medie_start = medie.merge(start, on=["brand", "pipedrive_id"])
    i_vinduet = medie_start["start"].dt.to_period("M").between(m - 11, m)
    nye = medie_start[i_vinduet]
    # Tidligere abonnementer hos samme kunde, også på inaktive K-numre.
    alle = abonnementer.merge(konti[["account_number", "brand", "pipedrive_id"]], on="account_number")
    alle = alle.assign(start_tidl=pd.to_datetime(alle["subscription_startdate"], errors="coerce"),
                       slut_tidl=pd.to_datetime(alle["subscription_enddate"], errors="coerce"))
    par = nye[["brand", "pipedrive_id", "start"]].merge(
        alle[["brand", "pipedrive_id", "start_tidl", "slut_tidl", "dim_subscription_id"]],
        on=["brand", "pipedrive_id"])
    tidligere = par[par["start_tidl"] < par["start"]]
    # Det seneste tidligere abonnement er det, kunden kom fra. Uden slutdato
    # først, så den aldrig vælges som den seneste.
    seneste = (tidligere.sort_values(["slut_tidl", "start_tidl", "dim_subscription_id"], na_position="first")
               .drop_duplicates(["brand", "pipedrive_id"], keep="last"))
    # Skift fra et betalt abonnement tæller ikke som nystartet. Ny kunde eller
    # kunde fra en prøve gør.
    kom_fra_betalt = seneste.loc[~seneste["dim_subscription_id"].isin(proeve_ids), ["brand", "pipedrive_id"]]
    y = nye.merge(kom_fra_betalt, on=["brand", "pipedrive_id"], how="left", indicator=True)
    y = y[y["_merge"] == "left_only"].copy()

    # Forbrug de første 2 hele måneder efter startmåneden. Kun kunder, der har
    # haft begge måneder, kan måles. En måned uden række i 22 har forbrug 0.
    y["startmaaned"] = y["start"].dt.to_period("M")
    y = y[y["startmaaned"] + 2 <= m].copy()
    pr_maaned = forbrug.groupby(["brand", "pipedrive_id", "maaned"])["artikelvisninger"].sum()
    summer = 0
    for nr in (1, 2):
        noegle = pd.MultiIndex.from_arrays([y["brand"], y["pipedrive_id"], (y["startmaaned"] + nr).astype(str)])
        summer = summer + pr_maaned.reindex(noegle).fillna(0).to_numpy()
    y["pr_maaned"] = summer / 2
    # Kommet i gang = mindst én hel måned over grænsen efter de to målemåneder.
    # Gemmes som kundens højeste måned, så y_liste bruger samme grænse til begge
    # dele (27-10-2026). En kunde uden måneder efter målingen får 0.
    efter = pr_maaned.reset_index()  # brand, pipedrive_id, maaned, artikelvisninger
    efter["maaned"] = pd.PeriodIndex(efter["maaned"], freq="M")
    efter = efter.merge(y[["brand", "pipedrive_id", "startmaaned"]], on=["brand", "pipedrive_id"])
    efter = efter[(efter["maaned"] > efter["startmaaned"] + 2) & (efter["maaned"] <= m)]
    hoejeste = efter.groupby(["brand", "pipedrive_id"], as_index=False)["artikelvisninger"].max()
    y = y.merge(hoejeste.rename(columns={"artikelvisninger": "max_siden"}), on=["brand", "pipedrive_id"], how="left")
    y["max_siden"] = y["max_siden"].fillna(0)

    return (x[["brand", "pipedrive_id", "antal", "aaret_foer", "aaret", "aendring"]],
            y[["brand", "pipedrive_id", "antal", "start", "pr_maaned", "max_siden"]],
            udtraek.strftime("%d-%m-%Y"))


# -------------------------------------
#   Værdi (arr), bruges af Oversigt
# -------------------------------------
def arr_pr_kunde() -> pd.DataFrame:
    """Beregner hver kundes arr, som bruges i Oversigt.
    Arr = sum af alle kundens aktive, betalte abonnementer, hvor hver
    abonnement har en fast pris. Cachet på filnavnene ligesom data().
    """
    return _arr_pr_kunde(nyeste("20_konti"), nyeste("21_abonnementer"))


@lru_cache(maxsize=1)
def _arr_pr_kunde(konti_fil, abonnementer_fil) -> pd.DataFrame:
    konti = _laes(konti_fil)
    abonnementer = _laes(abonnementer_fil)
    # merge abonnemeter med konti [[...]] på account_number
    konti_og_abonnementer = abonnementer.merge(konti[["account_number", "brand", "pipedrive_id"]], on="account_number")
    # fjern rækker med pipedrive_id i MANGLER_PIPEDRIVE
    abo_med_pipedrive_id = konti_og_abonnementer[~konti_og_abonnementer["pipedrive_id"].isin(MANGLER_PIPEDRIVE)].copy()
    # gør arr_nu til tal (numeric)
    abo_med_pipedrive_id["arr_nu"] = pd.to_numeric(abo_med_pipedrive_id["arr_nu"], errors="coerce")
    # groupby brand og pipedrive_id, sum af arr_nu
    pr_kunde = abo_med_pipedrive_id.groupby(["brand", "pipedrive_id"], as_index=False)["arr_nu"].sum()
    return pr_kunde


@lru_cache(maxsize=1)
def _forbrug_pr_maaned(forbrug_fil):
    """Artikelvisninger pr. kunde og måned (summeret over sites) og datoen, data går til.

    data_til er seneste sidste_dato i filen, men aldrig senere end dagen før udtrækket,
    fordi udtræksdagen kun er delvist med. Er data ældre, bliver den sidste måned delvist målt.
    """
    # regel: læs filen med _laes
    forbrug = _laes(forbrug_fil)
    # regel: data_til = største sidste_dato, men højst dagen før udtrækket
    udtraek = pd.to_datetime(forbrug_fil.stem[-8:], format="%d%m%Y")
    data_til = min(pd.to_datetime(forbrug["sidste_dato"].max()), udtraek - pd.Timedelta(days=1))
    # regel: kun BRANDS og rækker med pipedrive_id (samme filter som forbrug i _beregn)
    forbrug = forbrug[forbrug["brand"].isin(BRANDS) & (forbrug["pipedrive_id"] != "")].copy()
    # regel: artikelvisninger til tal
    forbrug["artikelvisninger"] = pd.to_numeric(forbrug["artikelvisninger"])
    # regel: summér artikelvisninger pr. brand, pipedrive_id og maaned (as_index=False)
    pr_maaned = forbrug.groupby(["brand", "pipedrive_id", "maaned"], as_index=False)["artikelvisninger"].sum()
    return pr_maaned, data_til


def efter_opkald(registreringer: pd.DataFrame) -> tuple:
    """Forbrug efter Christines første opkald: snit pr. dag før og pr. måned efter.

    registreringer har kolonnerne brand, pipedrive_id og foerste (datoen for kundens
    første registrering). Giver (tabel, data_til): én række pr. kunde, sorteret efter
    foerste, og datoen data går til.
    Før = de 6 hele måneder før registreringsmåneden. Efter = hver måned fra måneden
    efter registreringen til og med data_til's måned, og den sidste kan være delvist målt.
    En måned uden række i 22_forbrug er 0 visninger. Red flag: seneste måned efter er 0
    eller lavere end før.
    """
    pr_maaned, data_til = _forbrug_pr_maaned(nyeste("22_forbrug"))
    sidste = data_til.to_period("M")
    raekker = []
    for r in registreringer.sort_values("foerste").itertuples():
        # regel: start = registreringsmåneden (r.foerste som dato, og så som måned)
        start = pd.to_datetime(r.foerste).to_period("M")
        # regel: kunde = kundens rækker i pr_maaned (samme brand og pipedrive_id som r)
        kunde = pr_maaned[(pr_maaned["brand"] == r.brand) & (pr_maaned["pipedrive_id"] == r.pipedrive_id)]
        # regel: visninger = opslag fra maaned til artikelvisninger for kunden
        visninger = dict(zip(kunde["maaned"], kunde["artikelvisninger"]))
        # regel: foer_maaneder = de 6 måneder før start, ældste først
        foer_maaneder = [start - i for i in range(6, 0, -1)]
        # regel: visninger_foer = summen af visninger i de måneder, 0 hvis måneden mangler
        visninger_foer = sum(visninger.get(str(m), 0) for m in foer_maaneder)
        # regel: dage_foer = summen af dage i de måneder
        dage_foer = sum(m.days_in_month for m in foer_maaneder)
        # regel: foer = visninger_foer delt med dage_foer
        foer = visninger_foer / dage_foer
        # regel: efter = snit pr. dag for hver måned fra måneden efter start til og med sidste
        efter = {}
        for m in pd.period_range(start + 1, sidste, freq="M"):
            # regel: dage = data_til.day i den sidste måned, ellers hele måneden
            dage = data_til.day if m == sidste else m.days_in_month
            # regel: efter[måned] = visninger i måneden (0 hvis den mangler) delt med dage
            efter[str(m)] = visninger.get(str(m), 0) / dage
        # regel: seneste = snittet i den sidste måned, None hvis kunden venter
        seneste = efter.get(str(sidste))
        # regel: red_flag = None hvis kunden venter, ellers True hvis seneste er 0 eller lavere end foer
        red_flag = None if seneste is None else (seneste == 0 or seneste < foer)
        # regel: læg én række for kunden i raekker
        raekker.append({"brand": r.brand, "pipedrive_id": r.pipedrive_id, "foerste": r.foerste,
                        "foer": foer, **efter, "red_flag": red_flag})
    return pd.DataFrame(raekker), data_til


def vaerdi_i_risiko(x_pct: float, y_graense: float, farver: dict, brand: str = "") -> pd.Series:
    """ARR på arbejdslistens kunder pr. farve. Kunder uden registrering er "ikke ringet".

    farver er router._seneste_farver(): {(brand, pipedrive_id): (farve, dato)}.
    """
    x, y, _ = data()
    kunder = pd.concat([x_liste(x, x_pct), y_liste(y, y_graense)])[["brand", "pipedrive_id"]].drop_duplicates()
    # Percentilen regnes inden for brandet, så brandfilteret kommer bagefter.
    if brand:
        kunder = kunder[kunder["brand"] == brand]
    med_arr = kunder.merge(arr_pr_kunde(), on=["brand", "pipedrive_id"], how="left")
    assert len(med_arr) == len(kunder), "arr_pr_kunde har flere rækker pr. kunde"
    med_arr["farve"] = [farver.get(k, ("ikke ringet", None))[0] for k in zip(med_arr["brand"], med_arr["pipedrive_id"])]
    return med_arr.groupby("farve")["arr_nu"].sum()


def x_liste(x: pd.DataFrame, percentil: float) -> pd.DataFrame:
    """De `percentil` % mest faldende kunder i hvert brand, største fald øverst.

    Percentilen rangerer inden for brandet. Kunder, der er gået i nul (-100 %),
    står øverst, og blandt dem kommer den, der mistede flest visninger, først.
    """
    graense = x.groupby("brand")["aendring"].transform(lambda s: s.quantile(percentil / 100))
    return x[x["aendring"] <= graense].sort_values(["aendring", "aaret_foer"], ascending=[True, False])


def y_liste(y: pd.DataFrame, graense: float) -> pd.DataFrame:
    """Nystartede, der aldrig har haft en hel måned over `graense` visninger, ældste start først.

    De første 2 måneder måles som snit, månederne derefter hver for sig.
    """
    return y[(y["pr_maaned"] <= graense) & (y["max_siden"] <= graense)].sort_values("start")


# -------------------------------------
#   Drill-down pr. kunde
# -------------------------------------
def detalje(brand: str, pipedrive_id: str) -> pd.DataFrame:
    """Kundens panel: en række pr. site med aftaler, brugere, ARR og visninger de seneste 6 hele mdr.

    Mest læste site øverst. Brugere lægges sammen over aftaler på samme site, så en person
    på to aftaler tælles to gange.
    """
    aftaler, abonnementer, forbrug = _detalje_data(
        *(nyeste(p) for p in ("20_konti", "21_abonnementer", "23_aftaler", "22_forbrug")))
    kundens_aftaler = aftaler[(aftaler["brand"] == brand) & (aftaler["pipedrive_id"] == pipedrive_id)]
    kundens_abonnementer = abonnementer[(abonnementer["brand"] == brand) & (abonnementer["pipedrive_id"] == pipedrive_id)]
    kundens_forbrug = forbrug[(forbrug["brand"] == brand) & (forbrug["pipedrive_id"] == pipedrive_id)]
    panel = pd.DataFrame({
        "aftaler": kundens_aftaler.groupby("site")["aftale_id"].nunique(),
        "brugere": kundens_aftaler.groupby("site")["brugere"].sum(),
        "arr": kundens_abonnementer.groupby("site")["arr_nu"].sum(),
        "visninger": kundens_forbrug.groupby("site")["artikelvisninger"].sum(),
    }).fillna(0)
    return panel.sort_values("visninger", ascending=False).reset_index()


@lru_cache(maxsize=1)
def _detalje_data(konti_fil, abonnementer_fil, aftaler_fil, forbrug_fil):
    kunder = _laes(konti_fil)[["account_number", "brand", "pipedrive_id"]]

    # 23: sitene står som en kommasepareret liste. En række pr. site, kun artikeladgang.
    aftaler = _laes(aftaler_fil)
    aftaler["site"] = aftaler["sites"].str.split(",")
    aftaler_sites = aftaler.explode("site")
    # COMPANY DATA er et dataprodukt. En fejlstavet pakke (ARTICLEE) falder også ud,
    # accepteret 10-12-2026.
    artikel_aftaler = aftaler_sites[aftaler_sites["site"].str.endswith(" LOCKED ARTICLE")].copy()
    artikel_aftaler["site"] = artikel_aftaler["site"].str.removesuffix(" LOCKED ARTICLE").replace(SITE_NAVNE)
    artikel_aftaler["brugere"] = pd.to_numeric(artikel_aftaler["brugere"])
    aftaler_kunder = artikel_aftaler.merge(kunder, on="account_number")
    assert len(aftaler_kunder) == len(artikel_aftaler), "23_aftaler har konti, der ikke findes i 20_konti"

    # 21: et site pr. abonnement (slået op i fct_revenue). Kun artikeladgang og kun
    # abonnementer med ARR.
    abonnementer = _laes(abonnementer_fil)
    artikel_abonnementer = abonnementer[abonnementer["site"].str.endswith(" LOCKED ARTICLE")].copy()
    artikel_abonnementer["site"] = artikel_abonnementer["site"].str.removesuffix(" LOCKED ARTICLE").replace(SITE_NAVNE)
    artikel_abonnementer["arr_nu"] = pd.to_numeric(artikel_abonnementer["arr_nu"], errors="coerce")
    med_arr = artikel_abonnementer[artikel_abonnementer["arr_nu"] > 0]
    abonnementer_kunder = med_arr.merge(kunder, on="account_number")
    assert len(abonnementer_kunder) == len(med_arr), "21_abonnementer har konti, der ikke findes i 20_konti"

    # 22: de seneste 6 hele måneder. Udtrækkets egen måned er ikke slut og tæller ikke.
    forbrug = _laes(forbrug_fil)
    udtraek = pd.to_datetime(forbrug_fil.stem[-8:], format="%d%m%Y")
    seneste_maaned = udtraek.to_period("M") - 1
    seks_maaneder = [str(seneste_maaned - i) for i in range(6)]
    forbrug_6_mdr = forbrug[forbrug["maaned"].isin(seks_maaneder)].copy()
    forbrug_6_mdr["artikelvisninger"] = pd.to_numeric(forbrug_6_mdr["artikelvisninger"])

    return aftaler_kunder, abonnementer_kunder, forbrug_6_mdr
