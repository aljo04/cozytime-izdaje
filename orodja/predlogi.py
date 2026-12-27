#!/usr/bin/env python3
"""Katalog filmov in serij za predloge v aplikaciji CozyTime.

Vir: Wikidata (CC0) in Wikipedija (opisi CC BY-SA, plakati le kot povezave).
Izhod (v mapi argv[1]):
  katalog.tsv.gz  en film/serija na vrstico (glej FIELDS)
  opisi.tsv.gz    qid \t opis \t sl(1/0)
  svet.json       najbolj brani članki o filmih/serijah zadnjih 7 dni
  info.json       kdaj je bilo zgrajeno, koliko
Katalog se zgradi na novo, če je starejši od 6 dni (ali ga ni); svet.json vsak dan.
"""
import gzip, json, os, re, sys, time, threading, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

OUT = sys.argv[1]
os.makedirs(OUT, exist_ok=True)
VERSION = 5
UA = "CozyTime-katalog/1.1 (https://github.com/aljo04/cozytime-izdaje; catalog builder on GitHub Actions) python-urllib"
NOW = time.gmtime()
YEAR = NOW.tm_year
T0 = time.time()
# GitHub ustavi korak po 140 min: po tem času ne pošiljamo novih poizvedb, zapišemo, kar imamo, naslednji zagon nadaljuje
BUDGET_END = T0 + float(os.environ.get("PRORACUN_MIN", "115")) * 60
OVER = [False]


def over_budget():
    if time.time() > BUDGET_END:
        if not OVER[0]:
            log("ČAS JE POTEKEL – zapišem, kar imam; naslednji zagon nadaljuje")
        OVER[0] = True
    return OVER[0]


FILM_TYPES = ["Q11424", "Q24869", "Q202866", "Q29168811", "Q93204"]
SERIES_TYPES = ["Q5398426", "Q1259759", "Q581714", "Q526877"]
INDIAN_LANGS = {"1568", "5885", "8097", "36236", "33673", "9610", "1571", "58635", "5137"}
PROPS = [("genres", "P136", 6), ("dirs", "P57", 4), ("writers", "P58", 4), ("cast", "P161", 20),
         ("series", "P179", 3), ("countries", "P495", 4), ("langs", "P364", 3)]
# dodatno za natančnejšo podobnost: tema, predloga, kraj in obdobje dogajanja, skladatelj, snemalec
PROPS2 = [("subjects", "P921", 6), ("basedon", "P144", 3), ("places", "P840", 4), ("periods", "P2408", 3),
          ("composers", "P86", 2), ("dops", "P344", 2)]
EXTRA = ["mc", "rt", "wins", "noms", "bestpic", "fest", "dur", "slw"]


def log(*a):
    print("[%4ds]" % (time.time() - T0), *a, flush=True)


def get(url, data=None, accept="application/json", tries=6):
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers={"User-Agent": UA, "Accept": accept})
            with urllib.request.urlopen(req, timeout=150) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            wait = int(e.headers.get("Retry-After", "0") or 0) if e.code in (429, 503) else 0
            log("HTTP", e.code, url[:90], "poskus", i + 1)
            if e.code in (400, 404):
                return None
            time.sleep(max(wait, 5 * (i + 1)))
        except Exception as e:
            log("napaka", type(e).__name__, str(e)[:80], url[:90], "poskus", i + 1)
            time.sleep(5 * (i + 1))
    return None


SPARQL_LOCK = threading.Semaphore(4)  # WDQS dovoli 5 hkratnih poizvedb


SP_N = [0, 0.0]


def sparql(q, tries=4):
    t = time.time()
    with SPARQL_LOCK:
        r = get("https://query.wikidata.org/sparql", data=urllib.parse.urlencode({"query": q, "format": "json"}).encode(),
                accept="application/sparql-results+json", tries=tries)
    SP_N[0] += 1
    SP_N[1] += time.time() - t
    if SP_N[0] % 25 == 0:
        log("SPARQL poizvedb: %d, povprečno %.1f s" % (SP_N[0], SP_N[1] / SP_N[0]))
    if r is None:
        return None
    return r["results"]["bindings"]


def qnum(uri):
    return uri.rsplit("/", 1)[-1].lstrip("Q")


def v(row, k):
    x = row.get(k)
    return x["value"] if x else ""


# ---------- 1. seznam naslovov ----------

def min_links(y, tv):
    # novejši naslovi imajo manj člankov v drugih jezikih
    age = YEAR - y
    if age <= 1:
        return 2
    if age <= 3:
        return 4
    return 7 if tv else 9


def collect_ids(cat):
    """1) preprosta poizvedba: vsi filmi/serije z vsaj 2 Wikipedijama (brez datuma in brez povezav – hitra),
    2) IMDb, leto in angleški naslov po 400 naenkrat (VALUES – hitro), 3) prag člankov glede na starost."""
    cand = {}
    for tv, types in ((False, FILM_TYPES), (True, SERIES_TYPES)):
        for t in types:
            t0 = time.time()
            rows = None
            for lim in (2, 5, 9):
                rows = sparql("SELECT ?f ?n WHERE { ?f wdt:P31 wd:%s; wikibase:sitelinks ?n . FILTER(?n >= %d) }" % (t, lim), tries=2)
                if rows is not None:
                    break
            if rows is None:
                log("NI ODGOVORA za vrsto", t)
                continue
            for r in rows:
                q = qnum(v(r, "f"))
                if q.isdigit():
                    cand[q] = (tv or cand.get(q, (False, 0))[0], int(v(r, "n") or 0))
            log("vrsta", t, len(rows), "v %.0f s" % (time.time() - t0))
    log("kandidatov:", len(cand))

    def run(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f (SAMPLE(?i) AS ?imdb) (MIN(YEAR(?d)) AS ?y) (SAMPLE(?en) AS ?e) WHERE { VALUES ?f { %s }
  ?f wdt:P345 ?i . ?a schema:about ?f; schema:isPartOf <https://en.wikipedia.org/>; schema:name ?en .
  OPTIONAL { ?f wdt:P577|wdt:P580 ?d } } GROUP BY ?f""" % vals, tries=4)

    miss = 0
    with ThreadPoolExecutor(4) as ex:
        for rows in ex.map(run, list(chunks(list(cand), 400))):
            if rows is None:
                miss += 1
                continue
            for r in rows:
                q = qnum(v(r, "f"))
                imdb = v(r, "imdb")
                if q not in cand or not imdb.startswith("tt"):
                    continue
                y = int(float(v(r, "y") or 0))
                tv, n = cand[q]
                if not y or y < 1920 or y > YEAR + 1 or n < min_links(y, tv):
                    continue
                cat[q] = {"q": q, "tv": tv, "imdb": imdb[2:], "year": y, "en": v(r, "e"), "links": n}
    if miss:
        log("NI ODGOVORA za", miss, "skupin po 400")
    log("naslovov:", len(cat), "filmov", sum(1 for x in cat.values() if not x["tv"]), "serij", sum(1 for x in cat.values() if x["tv"]))


# ---------- 2. podrobnosti ----------

def chunks(l, n):
    for i in range(0, len(l), n):
        yield l[i:i + n]


WD_API = "https://www.wikidata.org/w/api.php"
OSCARS = set()
FESTIVALS = {"179808", "209459", "154590", "1011547", "1027904", "103360"}
UNITS = {"7727": 1, "11574": 1 / 60, "25235": 60}


def entities(ids, props, extra=None):
    """Wikidata entitete po 50 naenkrat (hitreje kot SPARQL za podrobnosti)."""
    params = {"action": "wbgetentities", "format": "json", "ids": "|".join("Q" + q for q in ids), "props": props, "maxlag": "5"}
    params.update(extra or {})
    for i in range(5):
        r = get(WD_API + "?" + urllib.parse.urlencode(params)) or {}
        if "entities" in r:
            return r["entities"]
        log("wbgetentities:", str(r.get("error", r))[:120], "poskus", i + 1)
        time.sleep(5 * (i + 1))
    return {}


def claim_ids(claims, prop):
    out = []
    for c in claims.get(prop, []):
        if c.get("rank") == "deprecated":
            continue
        dv = c.get("mainsnak", {}).get("datavalue", {}).get("value")
        if isinstance(dv, dict) and "numeric-id" in dv:
            out.append(str(dv["numeric-id"]))
    return out


def qual_ids(c, prop):
    return [str(x["datavalue"]["value"]["numeric-id"]) for x in c.get("qualifiers", {}).get(prop, []) if "datavalue" in x]


def apply_entity(x, e):
    claims = e.get("claims", {})
    for name, prop, cap in PROPS + PROPS2:
        x[name] = list(dict.fromkeys(claim_ids(claims, prop)))[:cap]
    sl = e.get("labels", {}).get("sl", {}).get("value", "")
    slw = e.get("sitelinks", {}).get("slwiki", {}).get("title", "")
    x["slw"] = slw
    x["sl"] = re.sub(r"\s*\((\d{4} )?(film|nanizanka|serija|TV-serija|televizijska serija)\)$", "", slw or sl)
    # ocene kritikov: Metacritic (Q150248), Rotten Tomatoes (Q105584; prednost ima Tomatometer Q108403393)
    rt_m = None
    for c in claims.get("P444", []):
        dv = c.get("mainsnak", {}).get("datavalue", {}).get("value")
        if not isinstance(dv, str):
            continue
        src = qual_ids(c, "P447")
        mt = re.match(r"^\s*(\d+(?:\.\d+)?)\s*(%|/\s*100)?", dv)
        if not mt or not src:
            continue
        val = int(round(float(mt.group(1))))
        if val > 100:
            continue
        if "150248" in src:
            x["mc"] = str(val)
        elif "105584" in src:
            m = qual_ids(c, "P459")
            tomato = "108403393" in m
            if tomato or (not m and rt_m is None):
                x["rt"] = str(val)
                rt_m = tomato or rt_m
    wins = set(claim_ids(claims, "P166"))
    ow = wins & OSCARS
    x["wins"] = str(len(ow)) if ow else ""
    x["bestpic"] = "1" if "102427" in wins else ""
    on = set(claim_ids(claims, "P1411")) & OSCARS
    x["noms"] = str(len(on)) if on else ""
    x["fest"] = "1" if wins & FESTIVALS else ""
    best = 0
    for c in claims.get("P2047", []):
        dv = c.get("mainsnak", {}).get("datavalue", {}).get("value")
        if not isinstance(dv, dict):
            continue
        try:
            mins = float(dv["amount"]) * UNITS.get(dv.get("unit", "").rsplit("Q", 1)[-1], 0)
        except (ValueError, KeyError):
            continue
        if 20 <= mins <= 600:
            best = max(best, mins)
    x["dur"] = str(int(round(best))) if best else ""


def add_props(cat, qs):
    if not OSCARS:
        rows = sparql("SELECT ?w WHERE { ?w wdt:P31 wd:Q19020 }") or []
        OSCARS.update(qnum(v(r, "w")) for r in rows)
        log("kategorij oskarjev:", len(OSCARS))
    done = [0]

    def run(part):
        if over_budget():
            return {}
        return entities(part, "claims|labels|sitelinks", {"languages": "sl", "sitefilter": "slwiki"})

    with ThreadPoolExecutor(2) as ex:
        for ents in ex.map(run, list(chunks(qs, 50))):
            for qq, e in ents.items():
                q = qq.lstrip("Q")
                if q in cat and "claims" in e:
                    apply_entity(cat[q], e)
                    done[0] += 1
            if done[0] and done[0] % 5000 < 50:
                log("podrobnosti:", done[0])
    log("podrobnosti za", done[0], "od", len(qs))


def basic_props(cat, qs):
    """Žanr, država in jezik po SPARQL (VALUES po 300 – hitro, brez omejitev wbgetentities):
    da so indijski filmi izločeni in žanri znani tudi za naslove, ki podrobnosti še nimajo."""
    def run(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f (GROUP_CONCAT(DISTINCT ?g; separator=",") AS ?gs) (GROUP_CONCAT(DISTINCT ?c; separator=",") AS ?cs)
  (GROUP_CONCAT(DISTINCT ?l; separator=",") AS ?ls) WHERE { VALUES ?f { %s }
  OPTIONAL { ?f wdt:P136 ?g } OPTIONAL { ?f wdt:P495 ?c } OPTIONAL { ?f wdt:P364 ?l } } GROUP BY ?f""" % vals, tries=4)

    n = 0
    with ThreadPoolExecutor(4) as ex:
        for rows in ex.map(run, list(chunks(qs, 300))):
            for r in rows or []:
                q = qnum(v(r, "f"))
                x = cat.get(q)
                if not x:
                    continue
                for name, key, cap in (("genres", "gs", 6), ("countries", "cs", 4), ("langs", "ls", 3)):
                    ids = [qnum(u) for u in v(r, key).split(",") if u]
                    if ids and not x.get(name):
                        x[name] = list(dict.fromkeys(ids))[:cap]
                n += 1
    log("osnovni podatki (žanr, država, jezik) za", n, "od", len(qs))


def indian(x):
    # brez države in jezika v Wikidati so skoraj vedno novi indijski filmi (Ali: indijskih nikoli) – izločimo tudi te
    if x.get("genres") is not None and not x.get("countries") and not x.get("langs"):
        return True
    return "668" in x.get("countries", []) or any(l in INDIAN_LANGS for l in x.get("langs", []))


# ---------- 3. plakati in opisi ----------

def clean_thumb(u):
    u = u.split("?")[0]
    p = "https://upload.wikimedia.org/wikipedia/"
    return u[len(p):] if u.startswith(p) else ""


def wiki_query(host, titles, params):
    if over_budget():
        return {}
    p = {"action": "query", "format": "json", "formatversion": "2", "redirects": "1", "titles": "|".join(titles)}
    p.update(params)
    r = get("https://%s/w/api.php?%s" % (host, urllib.parse.urlencode(p)))
    if not r or "query" not in r:
        return {}
    q = r["query"]
    back = {}
    for k in ("normalized", "redirects"):
        for x in q.get(k, []):
            back[x["to"]] = back.get(x["from"], x["from"])
    return {back.get(pg.get("title", ""), pg.get("title", "")): pg for pg in q.get("pages", [])}


def describe(cat, qs, images=True, texts=True):
    """Plakati (50 naenkrat), nato angleški in slovenski opisi (20 naenkrat) – le za naslove, ki jih še nimajo."""
    def by(field, want):
        m = {}
        for q in qs:
            x = cat[q]
            if want(x) and x.get(field):
                m.setdefault(x[field], q)
        return m

    need = by("en", lambda x: not x.get("poster")) if images else {}
    n_img = 0
    with ThreadPoolExecutor(3) as ex:
        for res in ex.map(lambda part: wiki_query("en.wikipedia.org", part, {"prop": "pageimages", "piprop": "thumbnail", "pilicense": "any",
                                                                             "pithumbsize": "330", "pilimit": "50"}), list(chunks(list(need), 50))):
            for t, pg in res.items():
                q = need.get(t)
                img = clean_thumb(pg.get("thumbnail", {}).get("source", ""))
                if q and img:
                    cat[q]["poster"] = img
                    n_img += 1
    if images:
        log("plakati: novih %d (iskanih %d), skupaj %d" % (n_img, len(need), sum(1 for q in qs if cat[q].get("poster"))))
    if not texts:
        return

    def extracts(host, m, sl):
        n = 0
        with ThreadPoolExecutor(3) as ex:
            for res in ex.map(lambda part: wiki_query(host, part, {"prop": "extracts", "exintro": "1", "explaintext": "1", "exsentences": "3", "exlimit": "20"}),
                              list(chunks(list(m), 20))):
                for t, pg in res.items():
                    q = m.get(t)
                    ext = pg.get("extract", "")
                    if q and len(ext) > 40:
                        cat[q]["ov"] = ext
                        cat[q]["ovsl"] = sl
                        n += 1
        return n

    n_sl = extracts("sl.wikipedia.org", by("slw", lambda x: not x.get("ovsl")), True)
    log("slovenski opisi: novih", n_sl)
    n_en = extracts("en.wikipedia.org", by("en", lambda x: not x.get("ov")), False)
    log("angleški opisi: novih", n_en)


# ---------- 4. trenutno gledano ----------

NS = re.compile(r"^(Special|Wikipedia|File|Portal|Category|Template|Help|Talk|User|Draft|Module|MediaWiki|Main Page)")


def trending(cat):
    views = {}
    ok = 0
    d = time.time() - 86400
    for _ in range(10):
        if ok >= 7:
            break
        day = time.strftime("%Y/%m/%d", time.gmtime(d))
        d -= 86400
        r = get("https://wikimedia.org/api/rest_v1/metrics/pageviews/top/en.wikipedia/all-access/" + day, tries=2)
        if not r or not r.get("items"):
            continue
        ok += 1
        for a in r["items"][0]["articles"]:
            t = a["article"].replace("_", " ")
            views[t] = views.get(t, 0) + a["views"]
    log("statistika ogledov za", ok, "dni,", len(views), "člankov")
    by_en = {x["en"]: q for q, x in cat.items()}
    # članki, ki jih katalog še nima (npr. čisto novi filmi)
    missing = [t for t, _ in sorted(views.items(), key=lambda kv: -kv[1]) if t not in by_en and not NS.match(t)][:600]
    added = []
    for part in chunks(missing, 100):
        vals = " ".join('"%s"@en' % t.replace("\\", "\\\\").replace('"', '\\"') for t in part)
        types = " ".join("wd:" + t for t in FILM_TYPES + SERIES_TYPES)
        rows = sparql("""SELECT ?f ?t (SAMPLE(?i) AS ?imdb) (MIN(YEAR(?d)) AS ?y) (SAMPLE(?en) AS ?e) WHERE { VALUES ?en { %s } VALUES ?t { %s }
  ?a schema:about ?f; schema:isPartOf <https://en.wikipedia.org/>; schema:name ?en . ?f wdt:P31 ?t; wdt:P345 ?i .
  OPTIONAL { ?f wdt:P577|wdt:P580 ?d } } GROUP BY ?f ?t""" % (vals, types))
        for r in rows or []:
            q = qnum(v(r, "f"))
            imdb = v(r, "imdb")
            if q in cat or not imdb.startswith("tt"):
                continue
            tv = qnum(v(r, "t")) in [s.lstrip("Q") for s in SERIES_TYPES]
            cat[q] = {"q": q, "tv": tv, "imdb": imdb[2:], "year": int(float(v(r, "y") or 0)), "en": v(r, "e"), "links": 0}
            added.append(q)
    if added:
        add_props(cat, added)
        describe(cat, added)
    log("dodanih novih iz statistike:", len(added))
    by_en = {x["en"]: q for q, x in cat.items()}
    films, series = [], []
    for t, n in sorted(views.items(), key=lambda kv: -kv[1]):
        q = by_en.get(t)
        if not q or indian(cat[q]):
            continue
        x = cat[q]
        if not x["tv"] and x["year"] and x["year"] < YEAR - 2:
            continue  # stari filmi pridejo v statistiko le ob smrti igralca ipd.
        (series if x["tv"] else films).append([int(q), n])
    return {"built": time.strftime("%Y-%m-%dT%H:%M:%SZ", NOW), "days": ok, "films": films[:80], "series": series[:80]}


# ---------- zapis ----------

FIELDS = ["q", "tv", "imdb", "year", "links", "en", "sl", "genres", "dirs", "writers", "cast", "series", "countries", "langs", "poster"] \
    + [n for n, _, _ in PROPS2] + EXTRA


def clean(s):
    return re.sub(r"[\t\r\n]+", " ", s or "").strip()


def write_catalog(cat):
    with gzip.open(os.path.join(OUT, "katalog.tsv.gz"), "wt", encoding="utf-8", compresslevel=9) as f:
        f.write("#" + "\t".join(FIELDS) + "\n")
        for q, x in sorted(cat.items(), key=lambda kv: int(kv[0])):
            row = [q, "1" if x["tv"] else "0", x["imdb"], str(x["year"]), str(x["links"]), clean(x["en"]), clean(x.get("sl", ""))]
            for name, _, _ in PROPS:
                row.insert(len(row), ",".join(x.get(name, [])))
            row.append(x.get("poster", ""))
            for name, _, _ in PROPS2:
                row.append(",".join(x.get(name, [])))
            for name in EXTRA:
                row.append(x.get(name, ""))
            f.write("\t".join(row) + "\n")
    with gzip.open(os.path.join(OUT, "opisi.tsv.gz"), "wt", encoding="utf-8", compresslevel=9) as f:
        for q, x in sorted(cat.items(), key=lambda kv: int(kv[0])):
            if x.get("ov"):
                f.write("%s\t%s\t%d\n" % (q, clean(x["ov"]), 1 if x.get("ovsl") else 0))


def read_catalog():
    p = os.path.join(OUT, "katalog.tsv.gz")
    cat = {}
    with gzip.open(p, "rt", encoding="utf-8") as f:
        for line in f:
            if line.startswith("#"):
                continue
            c = line.rstrip("\n").split("\t")
            x = {"q": c[0], "tv": c[1] == "1", "imdb": c[2], "year": int(c[3]), "links": int(c[4]), "en": c[5], "sl": c[6]}
            for i, (name, _, _) in enumerate(PROPS):
                x[name] = [y for y in c[7 + i].split(",") if y]
            x["poster"] = c[7 + len(PROPS)]
            k = 8 + len(PROPS)
            for i, (name, _, _) in enumerate(PROPS2):
                x[name] = [y for y in c[k + i].split(",") if y] if len(c) > k + i else []
            k += len(PROPS2)
            for i, name in enumerate(EXTRA):
                if len(c) > k + i and c[k + i]:
                    x[name] = c[k + i]
            cat[c[0]] = x
    op = os.path.join(OUT, "opisi.tsv.gz")
    if os.path.exists(op):
        with gzip.open(op, "rt", encoding="utf-8") as f:
            for line in f:
                c = line.rstrip("\n").split("\t")
                if c[0] in cat:
                    cat[c[0]]["ov"] = c[1]
                    cat[c[0]]["ovsl"] = c[2] == "1"
    return cat


def people(cat):
    """Imena režiserjev (za »Več od režiserja«)."""
    ids = sorted({d for x in cat.values() for d in x.get("dirs", [])}, key=int)

    def run(part):
        return entities(part, "labels", {"languages": "sl|en"})

    out = {}
    with ThreadPoolExecutor(4) as ex:
        for ents in ex.map(run, list(chunks(ids, 50))):
            for qq, e in ents.items():
                lb = e.get("labels", {})
                name = lb.get("sl", lb.get("en", {})).get("value", "")
                if name:
                    out[qq.lstrip("Q")] = name
    with gzip.open(os.path.join(OUT, "ljudje.tsv.gz"), "wt", encoding="utf-8", compresslevel=9) as f:
        for q in sorted(out, key=int):
            f.write("%s\t%s\n" % (q, clean(out[q])))
    log("imena režiserjev:", len(out))


KEEP = [n for n, _, _ in PROPS + PROPS2] + EXTRA + ["sl", "poster", "ov", "ovsl"]  # EXTRA vsebuje tudi slw


def katalog_sum(p):
    import hashlib
    if not os.path.exists(p):
        return ""
    with gzip.open(p, "rb") as f:
        return hashlib.sha1(f.read()).hexdigest()


def main():
    info_p = os.path.join(OUT, "info.json")
    info = json.load(open(info_p)) if os.path.exists(info_p) else {}
    have = os.path.exists(os.path.join(OUT, "katalog.tsv.gz"))
    prev = read_catalog() if have else {}
    fresh = have and info.get("version") == VERSION and info.get("complete", True) and time.time() - info.get("catalogAt", 0) < 6 * 86400
    if os.environ.get("CELOTEN") == "1":
        fresh = False
        prev = {}
    if fresh:
        log("katalog je svež, osvežim le statistiko")
        cat = prev
    else:
        cat = {}
        collect_ids(cat)
        # podatke prejšnjega kataloga obdržimo; na novo le novi naslovi in vsak dan sedmina starih (ocene, oskarji)
        wd = int(time.strftime("%j", NOW)) % 7
        todo = []
        for q, x in cat.items():
            p = prev.get(q)
            if p:
                for k in KEEP:
                    if k in p:
                        x[k] = p[k]
            if not p or not any(p.get(k) for k in ("genres", "dirs", "cast", "countries")) or int(q) % 7 == wd:
                todo.append(q)
        log("iz prejšnjega kataloga: %d, podrobnosti na novo: %d" % (len(cat) - len(todo), len(todo)))
        # plakati najprej (jih uporabnik najbolj opazi, ~800 poizvedb): ne smejo ostati za podrobnostmi, ki lahko porabijo ves čas
        basic_props(cat, [q for q, x in cat.items() if not x.get("countries") or not x.get("genres")])
        describe(cat, list(cat), images=True, texts=False)
        add_props(cat, todo)
        before = len(cat)
        for q in [q for q, x in cat.items() if indian(x)]:
            del cat[q]
        log("izločenih indijskih:", before - len(cat))
        write_catalog(cat)  # vmesni zapis
        describe(cat, list(cat), images=True, texts=True)
        info["catalogAt"] = time.time()
        if not over_budget():
            people(cat)
    svet = trending(cat)
    gone = [q for q, x in cat.items() if indian(x)]
    for q in gone:
        del cat[q]
    kp = os.path.join(OUT, "katalog.tsv.gz")
    old_sum = katalog_sum(kp)
    write_catalog(cat)
    if katalog_sum(kp) != old_sum:
        info["catalogAt"] = time.time()  # telefon prenese katalog le, ko se catalogAt spremeni
    json.dump(svet, open(os.path.join(OUT, "svet.json"), "w"), ensure_ascii=False)
    info.update({"version": VERSION, "complete": not OVER[0], "built": svet["built"], "count": len(cat),
                 "katalog": os.path.getsize(os.path.join(OUT, "katalog.tsv.gz")), "opisi": os.path.getsize(os.path.join(OUT, "opisi.tsv.gz"))})
    json.dump(info, open(info_p, "w"))
    # pregled za preverjanje
    log("info:", json.dumps(info))
    for kind in ("films", "series"):
        top = []
        for q, n in svet[kind][:25]:
            x = cat.get(str(q), {})
            top.append("%s (%s) %d %s" % (x.get("en"), x.get("year"), n, "plakat" if x.get("poster") else "BREZ plakata"))
        log("svet", kind + ":\n  " + "\n  ".join(top))
    nf = [x for x in cat.values() if not x["tv"]]
    log("filmi s plakatom: %d / %d, z opisom: %d, s slovenskim opisom: %d" % (sum(1 for x in nf if x.get("poster")), len(nf),
        sum(1 for x in nf if x.get("ov")), sum(1 for x in nf if x.get("ovsl"))))
    log("z Metacritic: %d, z Rotten Tomatoes: %d, z oskarjem: %d, z dolžino: %d, s temo: %d" % (sum(1 for x in nf if x.get("mc")), sum(1 for x in nf if x.get("rt")),
        sum(1 for x in nf if x.get("wins")), sum(1 for x in nf if x.get("dur")), sum(1 for x in nf if x.get("subjects"))))
    for t in ("Dune: Part Two", "Oppenheimer (film)", "Parasite (2019 film)", "The Godfather"):
        x = next((x for x in cat.values() if x["en"] == t), None)
        log("vzorec", t, json.dumps(x, ensure_ascii=False)[:700] if x else "NI V KATALOGU")
    for y in (1999, 2010, YEAR - 1):
        log("filmov leta", y, ":", sum(1 for x in nf if x["year"] == y))


main()
