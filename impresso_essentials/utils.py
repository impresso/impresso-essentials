#!/usr/bin/env python
# coding: utf-8

from collections import namedtuple
import sys
import json
import os
import logging
import pathlib
import time
from typing import Any, Generator, Literal, Optional
from datetime import timedelta, date
import signal
from contextlib import ExitStack, contextmanager
import jsonschema
import importlib_resources
import numpy as np
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from dask.bag.core import Bag
from dask.diagnostics import ProgressBar

if sys.version < "3.11":
    # python 3.10
    from typing_extensions import Self
    from strenum import StrEnum
else:
    from typing import Self
    from enum import StrEnum

logger = logging.getLogger(__name__)

POSSIBLE_GRANULARITIES = ["corpus", "provider", "title", "year"]

# a simple data structure to represent input directories
# a `Document.zip` file is expected to be found in `IssueDir.path`
# TODO add src type and medium to all issueDirs?
# IssueDir = namedtuple("IssueDir", ["provider", "alias", "date", "edition", "path", "src_type", "src_medium"])
IssueDir = namedtuple("IssueDir", ["provider", "alias", "date", "edition", "path"])


class DataStage(StrEnum):
    """Enum all stages requiring a versioning manifest.

    Each member corresponds to a data stage and the associated string is used to name
    each generated manifest accordingly.
    """

    CANONICAL = "canonical"
    CAN_CONSOLIDATED = "canonical-consolidated"
    REBUILT = "rebuilt"
    PASSIM = "passim"
    EMB_WORDS = "emb-words"
    EMB_SENTS = "emb-sents"
    EMB_DOCS = "emb-docs"
    EMB_ENTITIES = "emb-entities"
    EMB_PARAGRAPHS = "emb-paragraphs"
    EMB_IMAGES = "emb-images"
    CLASSIF_IMAGES = "classif-images"
    # EMBED_ARTICLES = "embeddings-article"
    ENTITIES = "entities"
    NEWS_AGENCIES = "newsagencies"
    MEDIA_AGENCIES = "mediaagencies"
    LANGIDENT = "langident"
    LINGPROC = "lingproc"
    OCRQA = "ocrqa"
    TEXTQALM = "textqalm"
    LANGIDENT_OCRQA = "langid-ocrqa"  # new merged version of lingproc and ocrqa
    TEXT_REUSE = "textreuse"
    TOPICS = "topics"
    SOLR_TEXT = "solr-text-ingestion"
    MYSQL_CIS = "mysql-ingestion"

    @classmethod
    def has_value(cls: Self, value: str) -> bool:
        """Check if enum contains given value

        Args:
            cls (Self): This DataStage class
            value (str): Value to check

        Returns:
            bool: True if the value provided is in this enum's values, False otherwise.
        """
        return value in cls._value2member_map_


class SourceType(StrEnum):
    """Enum all types of media sources in Impresso."""

    NP = "newspaper"
    # includes radio bulletins, radio audio broadcasts, and radio tapuscripts
    RB = "radio_broadcast"
    RM = "radio_magazine"
    RS = "radio_schedule"
    MG = "monograph"
    EC = "encyclopedia"

    @classmethod
    def has_value(cls: Self, value: str) -> bool:
        """Check if enum contains given value

        Args:
            cls (Self): This source type
            value (str): Value to check

        Returns:
            bool: True if the value provided is in this enum's values, False otherwise.
        """
        return value in cls._value2member_map_


class SourceMedium(StrEnum):
    """Enum all mediums of media sources in Impresso."""

    PT = "print"
    TPS = "typescript"
    AO = "audio"

    @classmethod
    def has_value(cls: Self, value: str) -> bool:
        """Check if enum contains given value

        Args:
            cls (Self): This source medium
            value (str): Value to check

        Returns:
            bool: True if the value provided is in this enum's values, False otherwise.
        """
        return value in cls._value2member_map_


########################################
###### ALIAS TO PROVIDER MAPPINGS ######

# changed to dict to include the partner/data origin
PARTNER_TO_MEDIA = {
    "SNL": [
        "BDC",
        "CDV",
        "DLE",
        "EDA",
        "EXP",
        "IMP",
        "JDF",
        "JDV",
        "LBP",
        "LCE",
        "LCG",
        "LCR",
        "LCS",
        "LES",
        "LNF",
        "LSE",
        "LSR",
        "LTF",
        "LVE",
        "EVT",
        "BLB",
        "BNN",
        "DFS",
        "DVF",
        "EZR",
        "FZG",
        "HRV",
        "LAB",
        "LLE",
        "MGS",
        "NTS",
        "NZG",
        "SGZ",
        "SRT",
        "WHD",
        "ZBT",
        "CON",
        "DTT",
        "FCT",
        "GAV",
        "GAZ",
        "LLS",
        "OIZ",
        "SAX",
        "SDT",
        "SMZ",
        "VDR",
        "VHT",
    ],
    "LeTemps": ["JDG", "GDL"],
    "NZZ": ["NZZ"],
    "SWA": ["arbeitgeber", "handelsztg"],
    "FedGaz": ["FedGazDe", "FedGazFr"],
    "BNL": [
        "actionfem",
        "armeteufel",
        "avenirgdl",
        "buergerbeamten",
        "courriergdl",
        "deletz1893",
        "demitock",
        "diekwochen",
        "dunioun",
        "gazgrdlux",
        "indeplux",
        "kommmit",
        "landwortbild",
        "lunion",
        "luxembourg1935",
        "luxland",
        "luxwort",
        "luxzeit1844",
        "luxzeit1858",
        "obermosel",
        "onsjongen",
        "schmiede",
        "tageblatt",
        "volkfreu1869",
        "waechtersauer",
        "waeschfra",
        "arbeiter1878",
        "arlequin",
        "beilagekirchlicheranzeiger",
        "bulletinackerbauverein",
        "caecilia",
        "charribarri",
        "clarte",
        "courieresch",
        "cycliste",
        "deletzeburger1872",
        "derarbeiter1889",
        "diamond",
        "dossierinformatioundokumentatioun",
        "echo1890",
        "econom1871",
        "eschervolkszeitung",
        "escherzeitung",
        "floreal",
        "fortschrit1870",
        "freiejugend",
        "freihet",
        "gemengemwinfo",
        "gewerkschaftler",
        "granducal",
        "gratislux",
        "gukuk",
        "handwerker",
        # "hemecht",
        "hemecht1944",
        "hollywood",
        "jonghemecht",
        "jungekommunist",
        "jungewelt",
        "kampf",
        "keisecker",
        "keiseckerinfo",
        "kirchanzeiger1871",
        "kladderadatsch",
        "kommunistischegwerkschaftler",
        "kulturkampf",
        "land1866",
        "landwirth",
        "laterne",
        "letzebuergerfleer",
        "letzeburgerin",
        "lew",
        "luxanzeiger",
        "luxbauern",
        "luxbulllondon",
        "luxbullmontreal",
        "luxembourg1919",
        "luxemburgerin",
        "luxemburgervolkszeitung1871",
        "luxemburgerzeitung1868",
        "luxillustrierte",
        "luxlibre",
        "luxvolk1888",
        "luxvolksbote",
        # "memoriala",
        # "memorialarlon",
        # "memorialc",
        # "memorialrecueilspecial",
        "mitteilungsblatt1941",
        "monatsrevue1911",
        "natioun",
        "neuezeit1911",
        "neuezeit1936",
        "noteconjoncture",
        "obstbaufreund",
        "oeffentlicheranzeiger",
        "oesling",
        "olympia",
        "omnibus",
        "onszeidong1941",
        # "ordo",
        "proletarier",
        "renaissance",
        "revue",
        "revue1855",
        "revue1939",
        "signal",
        # "socbotmem",
        # "socnatbul",
        # "socnatfauna",
        "sozrepublik",
        "spanienheute",
        # "statec_annuaire55",
        # "themecht",
        "touringclubluxembourgeois",
        "tribuene",
        "tribuneclanjeunes",
        "vaterland1869",
        "verband1945",
        "verordnungsblatt",
        "voixdesjeunes",
        "volksfreund1848",
        "volksstimme1896",
        "volksstimme1917",
        "volksstimme1935",
        "volkstribuene",
        "waehler1872",
        "wahrheit",
        "wahrheit1941",
        "wegweiser",
    ],
    "BNF": [
        "excelsior",
        "lafronde",
        "marieclaire",
        "oeuvre",
        "jdpl",
        "legaulois",
        "lematin",
        "lepji",
        "lepetitparisien",
        "oecaen",
        "oerennes",
        "abendland",
        "armeecoloniale",
        "bulletincol",
        "bulletinoffcol",
        "bsgecm",
        "bsecm",
        "bcaf",
        "bocfo",
        "candide",
        "cesoir",
        "cinejournal",
        "combat",
        "courriermarna",
        "demokratischeztg",
        "vsve",
        "elouma",
        "europecolonies",
        "francelibre",
        "franceboheme",
        "franceeuropeor",
        "francerussie",
        "franceyougoslavie",
        "francesoir",
        "freeeurope",
        "gringoire",
        "nyherald",
        "actionfrancaise1899",
        "actionfrancaise1908",
        "lafrique1844",
        "alsacefrancaise",
        "aurore1943",
        "lauto",
        "echangouleme",
        "echoalger",
        "echoran",
        "europeartistique",
        "europecoloniale",
        "europedabord",
        "europedanubienne",
        "europefinanciere1",
        "europefinanciere2",
        "europefuture",
        "europeill",
        "europeillrev",
        "europeindcom",
        "europenouvelle",
        "europeor1919",
        "europeorroum",
        "europejq",
        "europepscil",
        "humanite",
        "ikdam",
        "intransigeant",
        "unionfrancaise",
        "univers",
        "lacharente",
        "lacroix",
        "defensenationalparis",
        "democratiepacifique",
        "depechetoulouse",
        "depechecolill",
        "lafranceparis",
        "gazettecoloniale",
        "lagrimace",
        "jeuneeurope1930",
        "jeuneeuroperev",
        "lajustice",
        "laliberte",
        "libertecol",
        "nouvellefrancemars",
        "petitepresse",
        "lapresse",
        "pressecolill",
        "quinzainecol",
        "renaissancecol",
        "revueorienth",
        "vielatine",
        "bonnetrouge",
        "bouffon",
        "canardenchaine",
        "lecaucase",
        "leconstitutionnel",
        "lecorsaire",
        "lecourrier",
        "courriercolill",
        "courrierlondres",
        "cridespeuples",
        "cripeuple1871",
        "figaro1826",
        "figaro1839",
        "figaro1854",
        "figarosupl",
        "franctireur",
        "grandechonord",
        "lejournal",
        "mondecolill",
        "lepays",
        "lepetitjournal",
        "petitmarocain",
        "lepeuple",
        "progrescol",
        "letemps",
        "annalescol",
        "lesbalkans",
        "lescolonies",
        "etatsuniseurope",
        "lettresfrancaises",
        "tablettescol",
        "liberation",
        "notretemps",
        "nouvellestcheco",
        "oenantes",
        "paixtravail",
        "parisbalkans",
        "pariseurope",
        "parismidi",
        "revuecol",
        "revuecolan",
        "rhcf",
        "rqcm",
        "terreeurope",
        "chicagotribune",
        "paristribune",
        "togocameroun",
        "vendredi",
    ],
    # TODO add OCR-Embedded PDF titles
    "BCUL": [
        "ACI",
        "Castigat",
        "CL",
        "Croquis",
        "FAMDE",
        "FAN",
        # "feuilleP",  # (no OCR)
        # "feuillePMA",  # (no OCR)
        "GAVi",
        "AV",
        "JY2",
        "JV",
        "JVE",
        "JH",
        "OBS",
        "Bombe",
        "Cancoire",
        "Fronde",
        "Griffe",
        "Guepe1851",
        "Guepe1887",
        "RLA",
        "Charivari",
        "CharivariCH",
        "Grelot",
        "Moniteur",
        # "Moustique",  # (no OCR)
        "ouistiti",
        # "PDN",  # (no OCR)
        "PDL",
        "PJ",
        "TouSuIl",
        "VVS1",
        "MESSAGER",
        "PS",
        "NV",
        "ME",
        "MB",
        "NS",
        # "RN",  # (no OCR)
        "FAM",
        "FAV1",
        "EM",
        "esta",
        "PAT",
        "VVS",
        "NV1",
        "NV2",
        # "RN1",  # (no OCR)
        # "RN2",  # (no OCR)
        # BCUL2 ingestion batch - ABBYY format (more in text-embedded-pdf)
        "ABal",
        "AChal",
        "ALT",
        "CHU",
        "GER",
        "ARB",
        "CREC",
        "DETO",
        "FDL",
        "MARG",
        "RLP",
        "POM",
        "RL",
        "RLD",
        "RLS",
        "BIST",
        "Rollan1",
        "Rollan2",
        "CLib",
        "CLN",
        "FRON",
        "KANG",
        "MOU2",
        "PT",
        "SEM",
        "MEP",
        "NRev",
        "NRL",
        "NRH",
        "PL",
        "PV",
        "RPR",
        "AS",
        "DP",
        "Rollan3",
    ],
    "BL": [
        # all commented out aliases are not part of the first Nuance NLP ingest
        "AATA",
        "AGE52",
        "AGMO",
        "AHEC",
        "ALBN",
        "ALST",
        # "ANJO",
        "ANWT",
        "ARGB",
        "AUBO",
        "BBLT",
        "BCE1",
        "BCL2",
        # "BDPO",
        "BEHI",
        "BELL",
        "BFNP",
        # "BGCH",
        "BGFP",
        "BGJO",
        # "BHCH",
        "BHFA",
        "BKNW",
        "BLHD",
        # "BLMY",
        "BLOT",
        # "BLSD",
        # "BLWJ",
        # "BNER",
        # "BNPT",
        # "BNWL",
        "BPDH",
        "BPHF",
        "BQGA",
        "BRAD",
        "BRBN",
        "BREM",
        "BREN",
        "BRGA",
        "BRIF",
        "BRLB",
        "BRLU",
        "BRMG",
        "BRMW",
        "BRNP",
        # "BROR",
        "BRPR",
        # "BRPT",
        "BRSS",
        "BRST",
        "BRTB",
        # "BTEP",
        "BWNW",
        "BWTE",
        "CBEP",
        "CCEX",
        "CCGZ",
        "CCWA",
        "CFTM",
        "CGFG",
        "CGGA",
        # "CHOR",
        "CHPL",
        # "CHPN",
        "CHSO",
        "CHTI",
        # "CHTR",
        # "CHTT",
        "CICN",
        "CKTC",
        "CLDF",
        "CLNW",
        "CLTP",
        "CMCH",
        # "CMGA",
        "CMSN",
        # "CNMR",
        "CNSN",
        # "COGE",
        "COUR",
        "CPAD",
        "CRWN",
        "CSMP",
        "CSTT",
        "CWPG",
        # "CWPR",
        "DCEA",
        "DCWR",
        "DDEN",
        "DDIS",
        # "DGMH",
        "DHEX",
        "DJWN",
        # "DNLN",
        "DPLT",
        "DRHE",
        "DSNR",
        # "DUCR",
        # "DYMR",
        "EAST",
        "EAWN",
        "ECLA",
        "ECWP",
        "ELAD",
        "ENGL",
        # "ERLN",
        "ERTG",
        # "ESSD",
        "EVST",
        "EVT25",
        "EVTL",
        # "EXLN",
        "EXPR",
        "FBFC",
        "FFPR",
        "FMNW",
        "FODE",
        "FONU",
        # "FRJO",
        "FWEX",
        # "GCLN",
        "GEVP",
        # "GLAD",
        "GLCH",
        "GLCO",
        "GLSE",
        # "GNDL",
        "GOTM",
        # "GWHD",
        "HAGZ",
        "HBOV",
        "HLCM",
        "HLLN",
        # "HLPA",
        "HMSA",
        "HOUR",
        "HOWL",
        # "HPNW",
        # "HPTE",
        "HTWD",
        # "HUCE",
        "HWCH",
        "ICPG",
        "ILNP",
        "ILOL",
        "ILT53",
        "ILWT",
        "IMNW",
        # "IMTS",
        # "IPJO",
        "IREX",
        "ISNT",
        "ISTM",
        "ISWA",
        "IWGZ",
        # "IWOR",
        # "JOJL",
        "JSMN",
        "JWRC",
        "KEAD",
        "KTGA",
        # "LAGER",
        "LCCR",
        "LCHH",
        "LCPP",
        "LDGS",
        # "LECH",
        # "LEMR",
        "LEVP",
        "LFPR",
        "LHPN",
        "LHTC",
        "LIAL",
        # "LINP",
        "LITG",
        "LIVC",
        "LIWL",
        "LJGA",
        "LJPN",
        "LLAD",
        "LMNA",
        "LNCH",
        # "LNDH",
        "LNLF",
        "LNM1",
        "LNM2",
        "LNM3",
        "LNPC",
        "LNPT",
        "LONM",
        "LOPA",
        "LOPH",
        "LPNGA",
        "LPNL",
        "LRNW",
        "LSCA",
        "LSCR",
        "LSCT",
        "LSGA",
        "LSIR",
        "LTIM",
        "LTLG",
        # "LVMR",
        "LWC",
        "LWI",
        "MATN",
        # "MCLN",
        "MEWT",
        "MEXA",
        "MNTM",
        "MOGA",
        "MOMA",
        # "MOPT",
        "MRHD",
        # "MRTM",
        "MRTT",
        "MTPN",
        "NATN",
        "NCCO",
        "NCEF",
        "NCGA",
        "NCRF",
        "NDTM",
        # "NECT",
        "NGLB",
        "NLON",
        "NLRD",
        # "NOGN",
        "NOGU",
        # "NREC",
        # "NRLR",
        # "NRSR",
        # "NRWC",
        "NSCS",
        "NTNL",
        "NTPR",
        "NTRG",
        "NTSD",
        "NUNT",
        "NWGZ",
        "NWLT",
        "NWTM",
        "NWTS",
        "OBTM",
        # "ODFW",
        "OKJL",
        "OLEN",
        # "OPTE",
        "ORDA",
        "PADV",
        "PATR",
        "PDHD",
        "PELL",
        "PHCW",
        "PICT",
        "PITM",
        "PLDM",
        "PLNT",
        "PLOB",
        "PLTO",
        # "PMGU",
        # "PMGZ",
        # "PNCH",
        "PNPC",
        "POEX",
        "POLL",
        "PORC",
        "POTG",
        "PPLP",
        "PRPL",
        "PSEV",
        "PSHE",
        "PUCA",
        "PWRM",
        "RADL",
        "RBLD",
        # "RDNP",
        "REFM",
        "REPR",
        "RIOB",
        "RUEX",
        "RYRK",
        "SATR",
        "SCPR",
        # "SDLN",
        "SEGL",
        "SESD",
        "SGCV",
        "SGHL",
        "SHCA",
        "SHEP",
        # "SHIN",
        "SHPA",
        "SHRE",
        "SHSD",
        "SJCH",
        "SJWL",
        "SLAD",
        "SLTL",
        "SMHE",
        "SMSD",
        # "SNSR",
        "SOFR",
        # "SOHD",
        "SPRT",
        "SSCH",
        "SSEX",
        "STEX",
        # "STGY",
        "STUE",
        "SUGA",
        "SUNW",
        "SURY",
        "SWME",
        "SWRJ",
        "TALN",
        "TCAA",
        "TCDN",
        "TDAY",
        "TDIA",
        # "TEFP",
        "TFPR",
        "THML",
        "TIGA",
        "TMEW",
        "TNAJ",
        "TNEW",
        "TONI",
        "TPRD",
        "TPRS",
        "TRBT",
        "TRSN",
        # "TSUN",
        "TTK22",
        "TTLK",
        "TUNI",
        "UNIV",
        "VERL",
        "VIND",
        "WAEX",
        "WAHD",
        "WBGZ",
        "WDEX",
        "WENW",
        "WFSC",
        "WGMC",
        "WHEP",
        "WJBS",
        "WKAD",
        "WKCH",
        "WKEC",
        "WKGB",
        "WKIN",
        "WKIT",
        "WKJL",
        "WKML",
        "WKNW",
        "WKRV",
        "WKTN",
        "WKTS",
        "WLSA",
        "WLTM",
        # "WMCF",
        "WMTG",
        "WMTM",
        # "WOJL",
        "WRLD",
        # "WRWA",
        "WSBN",
        "WTCH",
        # "YOHD",
        "YOHP",
    ],
    "SWISSINFO": [
        "SOC_CJ",
        "SOC_CP",
        "SOC_SO",
        "SOC_TH",
        "SOC_VS",
    ],
    "INA": [
        "CAPVD",
        "CFCE",
        "ConsEuro",
        "EcoEH",
        "EdSpe",
        "EnjeuxInt",
        "EnquetesEC",
        "EuroDemain",
        "FChiffres",
        "GASM",
        "GrEnquetes",
        "HierAuj",
        "Horizon",
        "InterActu",
        "InterSoir",
        "JSDS",
        # "JSports",
        "LFPAF",
        "LVFCB",
        "MEEuro",
        "MFVP",
        "MagONU",
        "MagS",
        "MdContemp",
        "MdReligieux",
        # "NoCollec",
        "ParisVP",
        "PerspFr",
        "PortesMd",
        "ProbEuro",
        "ProbInt",
        "ProdProdFr",
        "ProgresVie",
        "RActuFR",
        "RDN",
        "RJournalFr",
        "RVichy",
        "RueDE",
        "SciMarche",
        "SciTech",
        "SoirFr",
        "TelSonne",
        "TrParis",
        "TrProgres",
        "URI",
        "VoixParis",
    ],
    "SUB": [
        "hamb_echo",
        "hamb_volksbl",
        "hamb_beob",
        "neu_hamb_bl",
        "berg_eisb_z",
        "norddt_ztg",
        "hamb_corr",
        "harb_anz",
        "berg_wbl_nu",
        "harb_anz_nachr",
        "alt_merc",
        "hamb_beob_arch",
        "hamb_corr_boers",
        "berg_ztg_anz",
        "eisb_ztg",
        "rel_cour",
        "hamb_tagbl",
        "stats_gel_holl",
        "staats_gel_hamb",
        "zuerst_schiffb",
        "gerichts_ztg",
        "reichs_post_r",
        "billst_ztg",
        "buerger_ztg",
        "berg_ztg",
        "alt_mercur",
        "hamb_volksz",
        "hamb_fremdbl",
        "priv_holl_avis",
        "hamb_alt_volksbl",
        "berg_wbl_eisb",
        "hans_warte",
        "hamb_rel_cour",
        "volksbl_harb",
        "hamb_corr_neu",
    ],
    "RTS": [
        "ecoute_paix",
        "mag_eco",
        "ombres_eco",
        "j_mat",
        "j_soir",
        "j_midi",
        "petitdej",
        "mag_info",
        "trib_prem",
        "infopile",
        "enquest",
        "parole_prem",
        "forum",
        "forum_lau",
        "geneve_info",
        "j13h",
        "j13h2",
        "j_nuit",
        "miroir_monde",
        "inst_monde",
        "miroir_temps",
        "paris_parle",
        "vie_monde",
        "chron_instit",
        "nu_parle",
        "chron_unesco",
        # "courrier_cr", no data
        "monde_sem",
        "monde_ant",
        "suisse_euro",
        "canal_euro",
        "min_oecu",
        "terre_ciel",
        "paraboles",
        "culte",
        "bigbang",
        "vie_va",
        "nickel",
        "causerie_uni",
        "dos_sci",
        "mag_sci1",
        "mag_sci2",
        "ana_media",
        "hist_ondes",
        # "mag_tv1", no data
        "mag_tv2",
        "mem_ondes",
    ],
    "LOC": [
        "dailydispatch",
        "eveningstar",
        "memphisdailyappeal",
        "newyorktribune",
        "sanfranciscocall",
        "seattlestar",
    ],
    "KBR": [
        "algemeennieuws",
        "amidelordre",
        "avenir",
        "avenirluxembourg",
        "avondecho",
        "belge",
        "labelgique",
        "bienpublic",
        "brusselerzeitung",
        "bruxellois",
        "catholiquedespaysbas",
        "charivaribe",
        "courrierpaysbas",
        "courrierdafrique",
        "courrierdelescaut",
        "dedag",
        "derniereheure",
        "drapeauvoix",
        "echodeliege",
        "echoduparlement",
        "etoilebelge",
        "gazetvanmechelen",
        "independance",
        "independancebelge",
        "independanceangl",
        "journalbruxelles",
        "journalcharleroi",
        "journaldenamur",
        "journaldetournai",
        "journaldeverviers",
        "journaldesflandres",
        "journalduborinage",
        "journalducentre",
        "hetlaatsteuur",
        "lanterne",
        "librebelgique",
        "lynx",
        "malmedyerkreisblatt",
        "meuse",
        "nieuwegids",
        "nieuwsblad",
        "patriebelge",
        "patriote",
        "petitbleuexposition",
        "petitbleu",
        "peuple",
        "peuplewallon",
        "presse",
        "rexjette",
        "rhenanie",
        "reforme",
        "regiondecharleroi",
        "soir",
        "telegraphe",
        "vaderland",
        "vaderlandhet",
        "versavenir",
        "vingtiemesiecle",
        "vlaamscheland",
        "vlaanderenjongdietschland",
        "vlaemschbelgie",
        "vlaemschebelgen",
        "cineradio",
    ],
}

PARTNER_TO_COUNTRY = {
    "SNL": "CH",
    "LeTemps": "CH",
    "NZZ": "CH",
    "SWA": "CH",
    "FedGaz": "CH",
    "BNL": "LU",
    "BNF": "FR",
    "BCUL": "CH",
    "BL": "UK",
    "KB": "NL",
    "SWISSINFO": "CH",
    "RTS": "CH",
    "INA": "FR",
    "SUB": "DE",
    "LOC": "US",
    "KBR": "BE",
}
# flatten the known journals into a sorted list
ALL_MEDIA = sorted([j for part_j in PARTNER_TO_MEDIA.values() for j in part_j])
MEDIA_TO_COUNTRY = {
    alias: PARTNER_TO_COUNTRY[p] for p, p_aliases in PARTNER_TO_MEDIA.items() for alias in p_aliases
}
PARTNERS_WITHOUT_OLR = [
    "NZZ",
    "SWA",
    "FedGaz",
    "BCUL",
    "SWISSINFO",
    "INA",
    "SUB",
    "RTS",
    "BL",
    "KBR",
]

# values can either be a list of aliases or "all"
SOURCE_MEDIUMS_TO_PARTNERS_TO_MEDIA = {
    SourceMedium.PT: {
        "SNL": "all",
        "LeTemps": "all",
        "NZZ": "all",
        "SWA": "all",
        "FedGaz": "all",
        "BNL": "all",
        "BNF": "all",
        "BCUL": "all",
        "BL": "all",
        "SUB": "all",
        "LOC": "all",
        "KBR": "all",  # consider setting cineradio as radiomagazine
        # "KB": {# SourceMedium.PT: [], # all KB NP titles should be listed},
    },
    SourceMedium.TPS: {
        "KB": ["ANP"],
        "SWISSINFO": "all",
    },
    SourceMedium.AO: {"RTS": "all", "INA": "all"},  # "RTS": [RTS_titles],
}
# define list of media aliases that are not print (newspapers)
NON_PRINT_MEDIA = {
    SourceMedium.TPS: ["SOC_CJ", "SOC_CP", "SOC_SO", "SOC_TH", "SOC_VS", "ANP"],
    SourceMedium.AO: PARTNER_TO_MEDIA["RTS"] + PARTNER_TO_MEDIA["INA"],
}
PARTNERS_TO_SRC_MEDIUM_TO_MEDIA = {
    "SNL": {SourceMedium.PT: "all"},
    "LeTemps": {SourceMedium.PT: "all"},
    "NZZ": {SourceMedium.PT: "all"},
    "SWA": {SourceMedium.PT: "all"},
    "FedGaz": {SourceMedium.PT: "all"},
    "BNL": {SourceMedium.PT: "all"},
    "BNF": {SourceMedium.PT: "all"},
    "BCUL": {SourceMedium.PT: "all"},
    "BL": {SourceMedium.PT: "all"},
    "KB": {
        SourceMedium.TPS: ["ANP"],
        # SourceMedium.PT: [], # all KB NP titles should be listed
    },
    "SWISSINFO": {SourceMedium.TPS: "all"},
    "RTS": {SourceMedium.AO: "all"},
    "INA": {SourceMedium.AO: "all"},
    "SUB": {SourceMedium.PT: "all"},
    "LOC": {SourceMedium.PT: "all"},
    "KBR": {SourceMedium.PT: "all"},
}
PARTNERS_TO_SRC_TYPE_TO_MEDIA = {
    "SNL": {SourceType.NP: "all"},
    "LeTemps": {SourceType.NP: "all"},
    "NZZ": {SourceType.NP: "all"},
    "SWA": {SourceType.NP: "all"},
    "FedGaz": {SourceType.NP: "all"},
    "BNL": {
        SourceType.RM: ["revue"],
        SourceType.NP: [j for j in PARTNER_TO_MEDIA["BNL"] if j != "revue"],
    },
    "BNF": {SourceType.NP: "all"},
    "BCUL": {SourceType.NP: "all"},
    "BL": {SourceType.NP: "all"},
    "KB": {
        SourceType.RB: ["ANP"],
        # SourceType.NP: [], # all KB NP titles should be listed
    },
    "SWISSINFO": {SourceType.RB: "all"},
    "RTS": {SourceType.RB: "all"},
    "INA": {SourceType.RB: "all"},
    "SUB": {SourceType.NP: "all"},
    "LOC": {SourceType.NP: "all"},
    "KBR": {SourceType.NP: "all"},
}


def get_provider_for_alias(media_alias: str) -> str:
    """Get the provider for a given media alias.

    Args:
        media_alias (str): The media alias to get the provider for.

    Returns:
        str: The provider for the given media alias.
    """
    for provider, aliases in PARTNER_TO_MEDIA.items():
        if media_alias in aliases:
            return provider

    raise ValueError(
        f"Unknown media alias: {media_alias}! Please check the list of known media aliases."
    )


def get_src_info_for_alias(
    media_alias: str, provider: str | None = None, medium: bool | None = True
) -> str:
    """Get the provider for a given media alias.

    Args:
        media_alias (str): The media alias to get the provider for.
        provider (str | None, optional): The provider for the media. If None, the
            provider will be determined from the media alias. Defaults to None.

    Returns:
        str: The source medium for the given media alias.
    """
    if not provider:
        provider = get_provider_for_alias(media_alias)

    info_dict = PARTNERS_TO_SRC_MEDIUM_TO_MEDIA if medium else PARTNERS_TO_SRC_TYPE_TO_MEDIA

    for medium, aliases in info_dict[provider].items():
        # aliases can be a list of aliases or "all"
        if aliases == "all":
            return medium
        if media_alias in aliases:
            return medium

    raise ValueError(
        f"Could not find the source {'medium' if medium else 'type'} for {media_alias}!"
    )


##################################
###### VALIDATION FUNCTIONS ######


def validate_stage(data_stage: str, return_value_str: bool = False) -> DataStage | str | None:
    """Validate the provided data stage if it's in the DataStage Enum (key or value).

    Args:
        data_stage (str): Data stage key or value to validate.
        return_value_str (bool, optional): Whether to return the data stage's value if
            it was valid. Defaults to False.

    Raises:
        e: The provided str is neither a data stage key nor value.

    Returns:
        DataStage | str | None: The corresponding DataStage or value string if valid.
    """
    try:
        if DataStage.has_value(data_stage):
            stage = DataStage(data_stage)
        else:
            stage = DataStage[data_stage]
        return stage.value if return_value_str else stage
    except ValueError as e:
        err_msg = f"{e} \nProvided data stage '{data_stage}' is not a valid data stage."
        logger.critical(err_msg)
        raise e


def validate_granularity(value: str) -> Optional[str]:
    """Validate that the granularity value provided is valid.

    Statistics are computed on three granularity levels:
    corpus, title and year.
    TODO: add provider?

    Args:
        value (str): Granularity value to validate

    Raises:
        ValueError: The provided granularity isn't one of corpus, title and year.

    Returns:
        Optional[str]: The provided value, in lower case, or None if not valid.
    """
    lower = value.lower()
    if lower in POSSIBLE_GRANULARITIES:
        return lower
    # only incorrect granularity values will not be returned
    logger.critical("Provided granularity '%s' isn't valid.", lower)
    raise ValueError


def validate_source(
    source: str, return_value_str: bool = False, medium: bool = True
) -> SourceType | SourceMedium | str | None:
    """Validate the provided source type if it's in the SourceType Enum (key or value).

    Args:
        source (str): Source type or medium key or value to validate.
        return_value_str (bool, optional): Whether to return the source type or medium's value if
            it was valid. Defaults to False.
        medium (bool, optional): Whether to validate a source medium (True) or key (False).
            Defaults to True.

    Raises:
        e: The provided str is neither a source type key nor value.

    Returns:
        SourceType | str | None | SourceMedium: The SourceType or value string if valid.
    """
    src_class = SourceMedium if medium else SourceType
    try:
        if src_class.has_value(source):
            src = src_class(source)
        else:
            src = src_class[source]
        return src.value if return_value_str else src
    except ValueError as e:
        word = "medium" if medium else "type"
        err_msg = f"{e} \nProvided source {word} '{source}' is not a valid source {word}."
        logger.critical(err_msg)
        raise e


_SCHEMA_REGISTRY_CACHE: dict[str, Registry] = {}


def _build_schema_registry(package: str) -> Registry:
    """Register every schema in `package` by its own `$id`, for offline `$ref` resolution.

    Mirrors the approach used by impresso-schemas' own test suite
    (impresso-schemas/tests/conftest.py's `schema_registry` fixture): every
    `*.schema.json` file found in `package` is loaded and registered under its `$id`, so
    that cross-file `$ref`s between schemas (referencing each other by their published
    `$id` URL) resolve locally instead of requiring network access.

    Args:
        package (str): Package whose bundled schemas should be registered.

    Returns:
        Registry: Registry with every schema found in `package` registered by its `$id`.
    """
    file_manager = ExitStack()
    try:
        schema_root = get_pkg_resource(file_manager, "", package)
        resources = []
        for schema_path in pathlib.Path(schema_root).rglob("*.schema.json"):
            with open(schema_path, "r", encoding="utf-8") as f:
                schema = json.load(f)
            schema_id = schema.get("$id")
            if isinstance(schema_id, str):
                resources.append(
                    (schema_id, Resource.from_contents(schema, default_specification=DRAFT202012))
                )
        return Registry().with_resources(resources)
    finally:
        file_manager.close()


def _get_schema_registry(package: str) -> Registry:
    """Return the (cached) schema registry for `package`, building it if needed.

    Args:
        package (str): Package whose bundled schemas should be registered.

    Returns:
        Registry: Registry with every schema found in `package` registered by its `$id`.
    """
    if package not in _SCHEMA_REGISTRY_CACHE:
        _SCHEMA_REGISTRY_CACHE[package] = _build_schema_registry(package)
    return _SCHEMA_REGISTRY_CACHE[package]


def validate_against_schema(
    json_to_validate: dict[str, Any],
    path_to_schema: str = "schemas/json/versioning/manifest.schema.json",
    package: str = "impresso_essentials",
) -> None:
    """Validate a dict corresponding to a JSON against a provided JSON schema.

    Any cross-file `$ref` inside the schema (or transitively, inside a schema it references),
    pointing at another schema registered in `package` via its `$id` URL, is resolved locally
    rather than fetched over the network.

    Args:
        json_to_validate (dict[str, Any]): JSON data to validate against a schema.
        path_to_schema (str, optional): Path to the JSON schema to validate against.
            Defaults to "impresso-schemas/json/versioning/manifest.schema.json".
        package (str, optional): Package in which `path_to_schema`, and any schema it
            references via `$ref`, should be looked up. Defaults to "impresso_essentials".

    Raises:
        e: The provided JSON could not be validated against the provided schema.
    """
    file_manager = ExitStack()
    schema_path = get_pkg_resource(file_manager, path_to_schema, package)
    with open(os.path.join(schema_path), "r", encoding="utf-8") as f:
        json_schema = json.load(f)
    file_manager.close()

    registry = _get_schema_registry(package)
    validator_cls = jsonschema.validators.validator_for(json_schema)
    validator = validator_cls(json_schema, registry=registry)

    try:
        validator.validate(json_to_validate)
    except jsonschema.ValidationError as e:
        logger.error(
            "The provided JSON could not be validated against its schema: %s.",
            json_to_validate,
        )
        raise e


def user_confirmation(question: str, default: str | None = None) -> bool:
    """Ask a yes/no question via raw_input() and return their answer.

    Args:
        question (str): String question presented to the user.
        default (str | None, optional): Presumed answer if the user just hits <Enter>.
            Should be one of "yes", "no" and None. Defaults to None.

    Raises:
        ValueError: The default value provided is not valid.

    Returns:
        bool: User's answer to the asked question.
    """
    valid = {"yes": True, "y": True, "no": False, "n": False}
    if default is None:
        prompt = " [y/n] "
    elif default == "yes":
        prompt = " [Y/n] "
    elif default == "no":
        prompt = " [y/N] "
    else:
        err_msg = f"Invalid default answer: '{default}'"
        raise ValueError(err_msg)

    while True:
        sys.stdout.write(question + prompt)
        choice = input().lower()
        if default is not None and choice == "":
            return valid[default]
        if choice in valid:
            return valid[choice]
        sys.stdout.write("Please respond with 'yes' or 'no' (or 'y' or 'n').\n")


def user_question(variable_to_confirm: str) -> None:
    """Ask the user if the identified variable is correct.

    Args:
        variable_to_confirm (str): Variable to be checked by the user.
    """
    answer = user_confirmation(
        f"\tIs the following the correct item to work with?\n  {variable_to_confirm}",
        None,
    )

    if not answer:
        logger.info("Variable not confirmed, exiting.")
        sys.exit()
    else:
        logger.info("Variable confirmed.")


def timestamp(ts_format: str = "%Y-%m-%dT%H:%M:%SZ", with_space: bool = False) -> str:
    """Return an iso-formatted timestamp.

    Args:
        ts_format (str, optional): Timestamp format to use for the returned timestamp.
            Defaults to "%Y-%m-%dT%H:%M:%SZ".
        with_space (bool, optional): Format the timestamp with spaces. If True, the
            format used will be "%Y-%m-%d %H:%M:%S". Defaults to False.

    Returns:
        str: Timestamp formatted according to a provided format.
    """
    if with_space:
        ts_format = "%Y-%m-%d %H:%M:%S"
    return time.strftime(ts_format, time.gmtime())


class Timer:
    """Basic timer"""

    def __init__(self):
        self.start = time.time()
        self.intermediate = time.time()

    def tick(self) -> str:
        """Perform a tick with the timer.

        Returns:
            str: Elapsed time since last tick in seconds.
        """
        elapsed_time = time.time() - self.intermediate
        self.intermediate = time.time()
        return str(timedelta(seconds=elapsed_time))

    def stop(self) -> str:
        """Stop the timer.

        Returns:
            str: Elapsed time since the start tick in seconds.
        """
        elapsed_time = time.time() - self.start
        return str(timedelta(seconds=elapsed_time))


def chunk(l_to_chunk: list, chunksize: int) -> Generator:
    """Yield successive n-sized chunks from list.

    Args:
        l_to_chunk (list): List to chunk down.
        chunksize (int): Size of each chunk.

    Yields:
        Generator: Each chunk of the list.
    """
    for i in range(0, len(l_to_chunk), chunksize):
        yield l_to_chunk[i : i + chunksize]


def get_pkg_resource(
    file_manager: ExitStack, path: str, package: str = "impresso_essentials"
) -> pathlib.PosixPath:
    """Return the resource at `path` in `package`, using a context manager.

    Note:
        The context manager `file_manager` needs to be instantiated prior to
        calling this function and should be closed once the package resource
        is no longer of use.

    Args:
        file_manager (contextlib.ExitStack): Context manager.
        path (str): Path to the desired resource in given package.
        package (str, optional): Package name. Defaults to "impresso_essentials".

    Returns:
        pathlib.PosixPath: Path to desired managed resource.
    """
    ref = importlib_resources.files(package) / path
    return file_manager.enter_context(importlib_resources.as_file(ref))


def init_logger(
    _logger: logging.RootLogger, level: int = logging.INFO, file: Optional[str] = None
) -> logging.RootLogger:
    """Initialises the root logger.

    Args:
        _logger (logging.RootLogger): Logger instance to initialise.
        level (int, optional): desired level of logging. Defaults to logging.INFO.
        file (str | None, optional): _description_. Defaults to None.

    Returns:
        logging.RootLogger: the initialised logger
    """
    # Initialise the logger
    _logger.setLevel(level)

    if file is not None:
        handler = logging.FileHandler(filename=file, mode="w")
    else:
        handler = logging.StreamHandler()

    formatter = logging.Formatter("%(asctime)s %(name)-12s %(levelname)-8s %(message)s")
    handler.setFormatter(formatter)
    _logger.addHandler(handler)
    _logger.info("Logger successfully initialised")

    return _logger


def bytes_to(bytes_nb: int, to_unit: str, bsize: int = 1024) -> float:
    """Convert bytes to the specified unit.

    Supported target units:
    - 'k' (kilobytes), 'm' (megabytes),
    - 'g' (gigabytes), 't' (terabytes),
    - 'p' (petabytes), 'e' (exabytes).

    Args:
        bytes_nb (int): The number of bytes to be converted.
        to_unit (str): The target unit for conversion.
        bsize (int, optional): The base size used for conversion (default is 1024).

    Returns:
        float: The converted value in the specified unit.

    Raises:
        KeyError: If the specified target unit is not supported.
    """
    units = {"k": 1, "m": 2, "g": 3, "t": 4, "p": 5, "e": 6}
    return float(bytes_nb) / (bsize ** units[to_unit])


def get_list_intersection(list1: list, list2: list) -> list:
    """Compute the intersection between two lists.

    Args:
        list1 (list): First list to intersect.
        list2 (list): First list to intersect.

    Returns:
        list: List of intersection of both arguments.
    """
    return list(set(list1).intersection(list2))


def partitioner(bag: Bag, path: str, nb_partitions: int) -> None:
    """
    Partition a Dask bag into n partitions and write each to a separate file.

    Args:
        bag (dask.bag.core.Bag): The Dask bag to be partitioned.
        path (str): Directory path where partitioned files will be saved.
        nb_partitions (int): Number of partitions to create.

    Returns:
        None: The function writes partitioned files to the specified path.
    """
    grouped_items = bag.groupby(lambda x: np.random.randint(500), npartitions=nb_partitions)
    items = grouped_items.map(lambda x: x[1]).flatten()
    path = os.path.join(path, "*.jsonl.bz2")
    with ProgressBar():
        items.to_textfiles(path)


def id_to_issuedir(canonical_id: str, issue_path: str, provider: str | None = None) -> IssueDir:
    """Instantiate an IssueDir object from a canonical ID and the path to the issue.

    Args:
        canonical_id (str): Canonical ID of the issue.
        issue_path (str): Local path to the issue files.
        provider (str | None, optional): Provider associated to that alias. Defaults to None,
            if not provided, will be deduced from the alias (slight overhead).

    Returns:
        IssueDir: IssueDir instance for the object
    """
    alias, year, month, day, edition = canonical_id.split("-")
    year = int(year)
    month = int(month)
    day = int(day)

    if not provider:
        provider = get_provider_for_alias(alias)

    return IssueDir(provider, alias, date(year, month, day), edition, issue_path)
    # return IssueDir(alias, date(year, month, day), edition, issue_path)


@contextmanager
def disable_interrupts():
    """Context manager to temporarily disable keyboard interrupts."""
    original_handler = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, original_handler)


def compose_batches(
    keys_sizes: dict[str, float],
    threshold: float | int,
    criteria: Literal["size", "count"] = "size",
) -> list[tuple[float | int, list[str]]]:
    """Group keys into batches bounded by cumulative size (MB) or by number of keys. ..."""
    if criteria not in {"size", "count"}:
        raise ValueError(f"Invalid criteria '{criteria}'; must be 'size' or 'count'.")
    if threshold <= 0:
        raise ValueError(f"threshold must be positive, got {threshold}.")

    batches, current, current_total = [], [], 0
    for key, size in keys_sizes.items():
        weight = size if criteria == "size" else 1
        # flush before adding if it would overflow (never flush an empty batch)
        if current and current_total + weight > threshold:
            batches.append((current_total, current))
            current, current_total = [], 0
        current.append(key)
        current_total += weight
    if current:
        batches.append((current_total, current))
    return batches


def compose_batches_per_title(title_keys_sizes, threshold, criteria="size", titles=None):
    """Apply `compose_batches` to each media title (or only to `titles`)."""
    return {
        t: compose_batches(title_keys_sizes[t], threshold, criteria)
        for t in (titles or title_keys_sizes)
    }
