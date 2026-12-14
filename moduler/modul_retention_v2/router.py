"""Retention v2: Arbejdsliste (én side, HTMX).

Backend regner og gemmer, frontend viser (fase 2, logikplacering):
- beregning.py regner X og Y ud fra CSV'erne
- denne fil henter seneste farve og org-navn fra SQL, flette dem på listerne,
  og gemmer Christines registreringer i dbo.RetentionOutcomesV2 og Pipedrive
- skabelonerne viser kun, HTMX henter færdig HTML

v1 (modul_retention) er urørt og importeres ikke herfra.
"""

import datetime as dt
import html
import logging
import os

import pandas as pd
from fastapi import APIRouter, Depends, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from auth import get_current_user, resolve_resource_access
from db import get_conn
from env import load_env
from nav_utils import register_nav_globals
from os_trust import session

from . import beregning

load_env()
logger = logging.getLogger(__name__)

templates = Jinja2Templates(directory="templates")
register_nav_globals(templates)
templates.env.filters["dk"] = lambda n: f"{int(n):,}".replace(",", ".")

router = APIRouter()

# Samme id i nav_utils.CATEGORIES og her: resolve_resource_access slår op på
# præcis dette id. Sales Operations og admin, ikke marketing og management
# (besluttet 2026-08-10 for retention).
RES_ID = "retention-v2"
MIN_ROLLE = "sales_operations"
EKSKLUDEREDE_ROLLER = ["marketing", "management"]

BRANDS = ["Watch", "Finans"]
FARVER = ["rød", "gul", "grøn"]
FARVE_KLASSE = {"rød": "rod", "gul": "gul", "grøn": "gron"}
LISTER = {"paa_vej_ned": "På vej ned", "ikke_i_gang": "Ikke kommet i gang"}
# Opfølgning beregnes ud fra oprettet og gemmes ikke. Grøn skal ikke følges op.
OPFOELGNING_DAGE = {"rød": 30, "gul": 60}

# Standard i filteret (Kenneth 15-10): de 10 % mest faldende, og nystartede
# uden visninger.
X_STANDARD = 10
Y_STANDARD = 0

# Christines kapacitet pr. måned (Kenneth 15-10), vises i KPI'en "Registreret".
KAPACITET = 200

# Finans og Watch ligger i samme Pipedrive, så ét token dækker begge.
PIPEDRIVE_TOKEN = "PD_TOKEN_WATCH_DK_FINANS"
PIPEDRIVE_URL = "https://api.pipedrive.com/api/v2/activities"


def _kraev_adgang(user: dict) -> None:
    if resolve_resource_access(user, RES_ID, MIN_ROLLE, exclude_roles=EKSKLUDEREDE_ROLLER) == "none":
        raise HTTPException(403, "Ingen adgang til Arbejdslisten")


def _dev() -> bool:
    # DEV_MODE springer kun login over, ikke SQL. Lokalt er der ingen database,
    # og et klik på Gem må aldrig ramme det rigtige Pipedrive.
    return os.getenv("DEV_MODE") == "1"


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

def _seneste_farver() -> dict:
    """{(brand, pipedrive_id): (farve, dato)}: kundens seneste registrering."""
    if _dev():
        return {}
    conn = get_conn()
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("""
            SELECT brand, pipedrive_id, farve, oprettet FROM (
                SELECT brand, pipedrive_id, farve, oprettet,
                       ROW_NUMBER() OVER (PARTITION BY brand, pipedrive_id
                                          ORDER BY oprettet DESC, id DESC) AS rn
                FROM dbo.RetentionOutcomesV2
            ) t WHERE rn = 1""")
        return {(r["brand"], str(r["pipedrive_id"])): (r["farve"], pd.Timestamp(r["oprettet"]).date())
                for r in cur.fetchall()}
    finally:
        conn.close()


def _lister() -> dict:
    """{(brand, pipedrive_id): listekode}: listen fra kundens seneste registrering, der har en."""
    if _dev():
        return {}
    conn = get_conn()
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("""
                    SELECT brand, pipedrive_id, liste FROM (
                        SELECT brand, pipedrive_id, liste, ROW_NUMBER()
                        OVER (PARTITION BY brand, pipedrive_id
                               ORDER BY oprettet DESC, id DESC) AS rn
                        FROM dbo.RetentionOutcomesV2
                        WHERE liste IS NOT NULL
                        ) t WHERE rn = 1""")
        return {(r["brand"], str(r["pipedrive_id"])): r["liste"] for r in cur.fetchall()}
    finally:
        conn.close()

def _org_navne() -> dict:
    """{pipedrive_id: org_name}. Mangler navnet, viser siden ID'et."""
    if _dev():
        return {}
    conn = get_conn()
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("SELECT DISTINCT org_id, org_name FROM dbo.PipedriveDeals WHERE account = 'watch_medier' AND org_id IS NOT NULL AND org_name IS NOT NULL")
        raekker = cur.fetchall()
    finally:
        conn.close()
    navne = {str(r["org_id"]).strip(): r["org_name"].strip() for r in raekker}
    if len(navne) != len(raekker):
        # To navne på samme organisation: ét af dem vinder i stilhed.
        logger.warning("PipedriveDeals har flere navne pr. org_id (%d rækker, %d org_id)", len(raekker), len(navne))
    return navne


def _maaneds_farver() -> dict:
    """{farve: antal} registreringer i indeværende måned (samtaler, ikke kunder)."""
    if _dev():
        return {}
    conn = get_conn()
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("""SELECT farve, COUNT(*) AS antal FROM dbo.RetentionOutcomesV2
                       WHERE oprettet >= DATEFROMPARTS(YEAR(GETDATE()), MONTH(GETDATE()), 1)
                       GROUP BY farve""")
        return {r["farve"]: r["antal"] for r in cur.fetchall()}
    finally:
        conn.close()


def _foerste_opkald() -> pd.DataFrame:
    """Kundens første registrering: kolonnerne brand, pipedrive_id og foerste."""
    if _dev():
        return pd.DataFrame(columns=["brand", "pipedrive_id", "foerste"])
    conn = get_conn()
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("""
                    SELECT brand, pipedrive_id, MIN(oprettet) AS foerste
                    FROM dbo.RetentionOutcomesV2
                    GROUP BY brand, pipedrive_id
                    """)
        foerste = pd.DataFrame(cur.fetchall(), columns=["brand", "pipedrive_id", "foerste"])
        foerste["pipedrive_id"] = foerste["pipedrive_id"].astype(str)
        return foerste
    finally:
        conn.close()


def _historik(brand: str, pipedrive_id: int) -> list:
    """De 5 seneste registreringer på kunden, nyeste først."""
    if _dev():
        return []
    conn = get_conn()
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("""SELECT TOP 5 farve, kommentar, oprettet FROM dbo.RetentionOutcomesV2
                       WHERE brand = %s AND pipedrive_id = %s ORDER BY oprettet DESC, id DESC""",
                    (brand, pipedrive_id))
        return [{"farve": r["farve"], "farve_klasse": FARVE_KLASSE.get(r["farve"]), "kommentar": r["kommentar"],
                 "dato": pd.Timestamp(r["oprettet"]).strftime("%d-%m-%Y")} for r in cur.fetchall()]
    finally:
        conn.close()


def _gem(brand: str, pipedrive_id: int, farve: str, kommentar: str, aktivitet_id, liste) -> None:
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("""INSERT INTO dbo.RetentionOutcomesV2 (brand, pipedrive_id, farve, kommentar, pipedrive_activity_id, liste)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (brand, pipedrive_id, farve, kommentar or None, aktivitet_id, liste))
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Pipedrive
# ---------------------------------------------------------------------------

def _indhold(farve: str, kommentar: str):
    """(emne, note) på Pipedrive-aktiviteten. Bruges BÅDE til at sende og til
    forhåndsvisningen, så det Christine ser er præcis det, der bliver sendt.

    farve skal være en af FARVER (eller tekst fra forhåndsvisningen), aldrig
    brugerinput: den står uescapet i HTML'en. Noten escapes.
    """
    # Ét afsnit pr. linje, også inde i noten. Pipedrives tidslinje viser slet
    # ikke <br> (set i testen 16-10: linjerne løb sammen), kun afsnit.
    note = f"<p><b>Farve:</b> {farve}</p>"
    note += "".join(f"<p>{html.escape(linje)}</p>" for linje in kommentar.splitlines() if linje.strip())
    note += "<p>Registreret i One Stop Shop (retention).</p>"
    return f"Retention: {farve}", note


def _pipedrive_aktivitet(pipedrive_id: int, farve: str, kommentar: str):
    """(aktivitets-id, None) ved succes, ellers (None, tekst der siger hvorfor).

    Kaster aldrig: en fejl her må ikke forhindre, at registreringen gemmes.
    """
    token = os.getenv(PIPEDRIVE_TOKEN)
    if not token:
        return None, f"{PIPEDRIVE_TOKEN} mangler i .env, så intet er sendt til Pipedrive."
    emne, note = _indhold(farve, kommentar)
    payload = {"subject": emne, "type": "call", "done": True,
               "due_date": dt.date.today().isoformat(), "org_id": pipedrive_id, "note": note}
    try:
        r = session().post(PIPEDRIVE_URL, headers={"x-api-token": token}, json=payload, timeout=20)
        krop = r.json()
        if r.status_code >= 400 or not krop.get("success"):
            raise RuntimeError(f"Pipedrive {r.status_code}: {krop.get('error') or krop}")
        return int(krop["data"]["id"]), None
    except Exception:
        logger.exception("Pipedrive-aktivitet fejlede")
        return None, "Pipedrive-aktiviteten kunne ikke oprettes. Registreringen er gemt i hubben."


# ---------------------------------------------------------------------------
# Visning
# ---------------------------------------------------------------------------

def _opfoelgning(farve, dato):
    """Datoen, kunden skal følges op: registreringen + 30 (rød) eller 60 (gul) dage."""
    return dato + dt.timedelta(days=OPFOELGNING_DAGE[farve]) if farve in OPFOELGNING_DAGE else None


def _kunde(r, farver: dict, navne: dict, idag: dt.date) -> dict:
    farve, dato = farver.get((r.brand, r.pipedrive_id), (None, None))
    opfoelgning = _opfoelgning(farve, dato)
    # Klaret: grøn, eller opfølgningen er ikke nået endnu. Grånes, men flyttes ikke.
    klaret = farve == "grøn" or (opfoelgning is not None and opfoelgning > idag)
    return {"navn": navne.get(r.pipedrive_id, r.pipedrive_id), "brand": r.brand, "pipedrive_id": r.pipedrive_id, "brugere": r.antal,
            "farve": farve, "farve_klasse": FARVE_KLASSE.get(farve),
            "opfoelgning": opfoelgning.strftime("%d-%m-%Y") if opfoelgning else "", "klaret": klaret}


def _valgt_brand(brand: str, tom_tilladt: bool = False) -> str:
    # Tom betyder "Begge" i filteret. En registrering skal altid have et brand.
    if not (brand in BRANDS or (tom_tilladt and brand == "")):
        raise HTTPException(400, "Ukendt brand")
    return brand


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@router.get("/retention_v2", response_class=HTMLResponse)
def arbejdsliste(request: Request, user=Depends(get_current_user)):
    _kraev_adgang(user)
    return templates.TemplateResponse(request, "retention_v2.html", {
        "user": user, "x_standard": X_STANDARD, "y_standard": Y_STANDARD})


@router.get("/retention_v2/liste", response_class=HTMLResponse)
def liste(request: Request, brand: str = "", x: float = Query(X_STANDARD, ge=0, le=100),
          y: float = Query(Y_STANDARD, ge=0), user=Depends(get_current_user)):
    _kraev_adgang(user)
    brand = _valgt_brand(brand, tom_tilladt=True)
    x_df, y_df, udtraek = beregning.data()
    # Percentilen regnes inden for brandet, så brandfilteret kommer bagefter.
    x_df, y_df = beregning.x_liste(x_df, x), beregning.y_liste(y_df, y)
    if brand:
        x_df, y_df = x_df[x_df["brand"] == brand], y_df[y_df["brand"] == brand]

    farver, navne, idag = _seneste_farver(), _org_navne(), dt.date.today()
    lister = _lister()
    opfoelgninger = []
    for (kunde_brand, pid), (farve, dato) in farver.items():
        naar = _opfoelgning(farve, dato)
        if naar is None or (brand and kunde_brand != brand):
            continue
        opfoelgninger.append({"navn": navne.get(pid, pid), "brand": kunde_brand, "pipedrive_id": pid, "liste": lister.get((kunde_brand, pid)),
                              "farve": farve, "farve_klasse": FARVE_KLASSE[farve],
                              "registreret": dato, "naar": naar, "klaret": naar > idag})
    opfoelgninger.sort(key=lambda r: r["naar"])
    x_raekker = [{**_kunde(r, farver, navne, idag), "foer": r.aaret_foer, "aaret": r.aaret,
                  "aendring": f"{r.aendring * 100:.0f} %"} for r in x_df.itertuples()]
    y_raekker = [{**_kunde(r, farver, navne, idag), "start": r.start.strftime("%d-%m-%Y"),
                  "snit": f"{r.pr_maaned:.1f}".replace(".", ",")} for r in y_df.itertuples()]
    return templates.TemplateResponse(request, "_retention_v2_liste.html", {
        "x_raekker": x_raekker, "y_raekker": y_raekker, "opfoelgninger": opfoelgninger, "x_pct": f"{x:g}", "y_graense": f"{y:g}", "udtraek": udtraek, "lister": LISTER})


@router.get("/retention_v2/kpi", response_class=HTMLResponse)
def kpi(request: Request, user=Depends(get_current_user)):
    # Uafhængig af filteret: tallene handler om Christines arbejde, ikke om listens udsnit.
    _kraev_adgang(user)
    maaned, idag = _maaneds_farver(), dt.date.today()
    # Forfalden = rød eller gul, og opfølgningsdatoen er nået (det modsatte af "klaret" på listen).
    forfalden = sum(1 for farve, dato in _seneste_farver().values()
                    if _opfoelgning(farve, dato) is not None and _opfoelgning(farve, dato) <= idag)
    return templates.TemplateResponse(request, "_retention_v2_kpi.html", {
        "antal": sum(maaned.values()), "kapacitet": KAPACITET, "forfalden": forfalden,
        "rod": maaned.get("rød", 0), "gul": maaned.get("gul", 0), "gron": maaned.get("grøn", 0)})


@router.get("/retention_v2/oversigt", response_class=HTMLResponse)
def oversigt(request: Request, user=Depends(get_current_user)):
    _kraev_adgang(user)
    return templates.TemplateResponse(request, "retention_v2_oversigt.html", {
        "user": user})


@router.get("/retention_v2/oversigt/kpi", response_class=HTMLResponse)
def oversigt_kpi(request: Request, user=Depends(get_current_user)):
    _kraev_adgang(user)
    kunder = beregning.arr_pr_kunde()
    pr_brand = kunder.groupby("brand")["arr_nu"].sum()
    return templates.TemplateResponse(request, "_retention_v2_oversigt_kpi.html", {
        "user": user, "watch": pr_brand.get("Watch", 0), "finans": pr_brand.get("Finans", 0)})


@router.get("/retention_v2/oversigt/risiko", response_class=HTMLResponse)
def oversigt_risiko(request: Request, brand: str = "", user=Depends(get_current_user)):
    # Altid standardfilteret: de 10 % mest faldende, og nystartede uden visninger. Brandfilteret kan vælges.
    _kraev_adgang(user)
    brand = _valgt_brand(brand, tom_tilladt=True)
    pr_farve = beregning.vaerdi_i_risiko(X_STANDARD, Y_STANDARD, _seneste_farver(), brand)
    return templates.TemplateResponse(request, "_retention_v2_oversigt_risiko.html", {
        "brand": brand, "x_pct": X_STANDARD, "y_graense": Y_STANDARD, "total": pr_farve.sum(),
        "farver": [(f, pr_farve.get(f, 0)) for f in ["ikke ringet", *FARVER]]})


@router.get("/retention_v2/oversigt/efter_opkald", response_class=HTMLResponse)
def oversigt_efter_opkald(request: Request, brand: str = "", user=Depends(get_current_user)):
    _kraev_adgang(user)
    brand = _valgt_brand(brand, tom_tilladt=True)
    foerste = _foerste_opkald()
    if brand:
        foerste = foerste[foerste["brand"] == brand]
    tabel, data_til = beregning.efter_opkald(foerste)
    maaneder = [k for k in tabel.columns if k not in ("brand", "pipedrive_id", "foerste", "foer", "red_flag")]
    maaneder = maaneder[-6:]
    farver, navne = _seneste_farver(), _org_navne()
    lister = _lister()
    raekker = []
    for r in tabel.to_dict("records"):
        farve, _ = farver.get((r["brand"], r["pipedrive_id"]), (None, None))
        raekker.append({
            "navn": navne.get(r["pipedrive_id"], r["pipedrive_id"]), "brand": r["brand"], "pipedrive_id": r["pipedrive_id"],
            "liste": lister.get((r["brand"], r["pipedrive_id"])),
            "farve": farve, "farve_klasse": FARVE_KLASSE.get(farve),
            "foerste": pd.Timestamp(r["foerste"]).strftime("%d-%m-%Y"),
            "foer": f"{r['foer']:.2f}".replace(".", ","),
            "maanedstal": ["" if pd.isna(r[m]) else f"{r[m]:.2f}".replace(".", ",") for m in maaneder],
            "red_flag": r["red_flag"]
        })
    return templates.TemplateResponse(request, "_retention_v2_oversigt_efter.html", {
        "raekker": raekker, "maaneder": maaneder,
        "lister": LISTER,
        "delvis": f"{data_til.day} af {data_til.days_in_month} dage"})


def _forhaandsvisning(navn: str, farve: str, kommentar: str) -> dict:
    # Ukendt eller manglende farve vises som en opfordring, aldrig som brugerinput.
    farve = farve if farve in FARVER else "vælg en farve"
    emne, note = _indhold(farve, kommentar.strip()[:2000])
    return {"emne": emne, "note": note, "navn": navn}


@router.post("/retention_v2/preview", response_class=HTMLResponse)
def preview(request: Request, farve: str = Form(""), kommentar: str = Form(""), navn: str = Form(""),
            user=Depends(get_current_user)):
    # POST og ikke GET, så hvert tastestop ikke tælles som sidevisning, og noten ikke havner i URL'er.
    _kraev_adgang(user)
    return templates.TemplateResponse(request, "_retention_v2_preview.html", _forhaandsvisning(navn, farve, kommentar))


@router.get("/retention_v2/form", response_class=HTMLResponse)
def form(request: Request, brand: str, pipedrive_id: int, liste: str = "", user=Depends(get_current_user)):
    _kraev_adgang(user)
    brand = _valgt_brand(brand)
    navn = _org_navne().get(str(pipedrive_id), str(pipedrive_id))
    return templates.TemplateResponse(request, "_retention_v2_form.html", {
        "brand": brand, "pipedrive_id": pipedrive_id, "navn": navn, "liste": liste, "farver": FARVER, "farve_klasse": FARVE_KLASSE,
        "historik": _historik(brand, pipedrive_id), **_forhaandsvisning(navn, "", "")})


@router.get("/retention_v2/detaljer", response_class=HTMLResponse)
def detaljer(request: Request, brand: str, pipedrive_id: int, user=Depends(get_current_user)):
    _kraev_adgang(user)
    brand = _valgt_brand(brand)
    panel = beregning.detalje(brand, str(pipedrive_id))
    return templates.TemplateResponse(request, "_retention_v2_detaljer.html", {
        "raekker": panel.to_dict("records")})


@router.post("/retention_v2/registrer", response_class=HTMLResponse)
def registrer(request: Request, brand: str = Form(), pipedrive_id: int = Form(), farve: str = Form(),
              kommentar: str = Form(""), liste: str = Form(""), user=Depends(get_current_user)):
    _kraev_adgang(user)
    brand = _valgt_brand(brand)
    if farve not in FARVER:
        raise HTTPException(400, "Ukendt farve")
    if liste and liste not in LISTER:
        raise HTTPException(400, "Ukendt liste")
    kommentar = kommentar.strip()[:2000]
    navn = _org_navne().get(str(pipedrive_id), str(pipedrive_id))
    kvittering = {"navn": navn, "farve": farve, "farve_klasse": FARVE_KLASSE[farve],
                  "opfoelgning": "", "pipedrive": None, "fejl": None}

    if _dev():
        kvittering["fejl"] = "DEV_MODE: intet er gemt og intet er sendt til Pipedrive."
        return templates.TemplateResponse(request, "_retention_v2_form.html", {"kvittering": kvittering})

    # Pipedrive først, så aktivitets-id'et kan stå i den ene INSERT (tabellen
    # får kun INSERT, aldrig UPDATE). Fejler Pipedrive, gemmes rækken alligevel.
    aktivitet_id, pd_fejl = _pipedrive_aktivitet(pipedrive_id, farve, kommentar)
    try:
        _gem(brand, pipedrive_id, farve, kommentar, aktivitet_id, liste or None)
    except Exception:
        logger.exception("INSERT i RetentionOutcomesV2 fejlede")
        kvittering["fejl"] = "Registreringen kunne IKKE gemmes i hubben. Prøv igen, og sig til, hvis det gentager sig."
        if aktivitet_id:
            kvittering["fejl"] += " Aktiviteten er allerede oprettet i Pipedrive."
        return templates.TemplateResponse(request, "_retention_v2_form.html", {"kvittering": kvittering})

    if farve in OPFOELGNING_DAGE:
        kvittering["opfoelgning"] = (dt.date.today() + dt.timedelta(days=OPFOELGNING_DAGE[farve])).strftime("%d-%m-%Y")
    kvittering["pipedrive"] = "Aktivitet oprettet i Pipedrive." if aktivitet_id else pd_fejl
    svar = templates.TemplateResponse(request, "_retention_v2_form.html", {"kvittering": kvittering})
    svar.headers["HX-Trigger"] = "liste-opdater"  # listen genindlæses, og kunden grånes
    return svar
