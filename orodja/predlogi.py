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
VERSION = 2
UA = "CozyTime-katalog/1.0 (Android film app; catalog builder on GitHub Actions) python-urllib"
NOW = time.gmtime()
YEAR = NOW.tm_year
T0 = time.time()

FILM_TYPES = ["Q11424", "Q24869", "Q202866", "Q29168811", "Q93204"]
SERIES_TYPES = ["Q5398426", "Q1259759", "Q581714", "Q526877"]
INDIAN_LANGS = {"1568", "5885", "8097", "36236", "33673", "9610", "1571", "58635", "5137"}
PROPS = [("genres", "P136", 6), ("dirs", "P57", 4), ("writers", "P58", 4), ("cast", "P161", 20),
         ("series", "P179", 3), ("countries", "P495", 4), ("langs", "P364", 3)]
# dodatno za natančnejšo podobnost: tema, predloga, kraj in obdobje dogajanja, skladatelj, snemalec
PROPS2 = [("subjects", "P921", 6), ("basedon", "P144", 3), ("places", "P840", 4), ("periods", "P2408", 3),
          ("composers", "P86", 2), ("dops", "P344", 2)]
EXTRA = ["mc", "rt", "wins", "noms", "bestpic", "fest", "dur"]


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


SPARQL_LOCK = threading.Semaphore(2)  # WDQS: največ dve hkratni poizvedbi


SP_N = [0, 0.0]


def sparql(q):
    t = time.time()
    with SPARQL_LOCK:
        r = get("https://query.wikidata.org/sparql", data=urllib.parse.urlencode({"query": q, "format": "json"}).encode(),
                accept="application/sparql-results+json")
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

def ids_query(types, date_prop, y1, y2, min_links):
    vals = " ".join("wd:" + t for t in types)
    return """SELECT ?f (SAMPLE(?i) AS ?imdb) (MIN(YEAR(?d)) AS ?y) (SAMPLE(?en) AS ?e) (SAMPLE(?n) AS ?links) WHERE {
  VALUES ?t { %s } ?f wdt:P31 ?t; wdt:P345 ?i; wdt:%s ?d; wikibase:sitelinks ?n .
  FILTER(?n >= %d) FILTER(?d >= "%d-01-01T00:00:00Z"^^xsd:dateTime && ?d < "%d-01-01T00:00:00Z"^^xsd:dateTime)
  ?a schema:about ?f; schema:isPartOf <https://en.wikipedia.org/>; schema:name ?en .
} GROUP BY ?f""" % (vals, date_prop, min_links, y1, y2 + 1)


def min_links(y, tv):
    # novejši naslovi imajo manj člankov v drugih jezikih
    age = YEAR - y
    if age <= 1:
        return 2
    if age <= 3:
        return 4
    return 7 if tv else 9


def collect_ids(cat):
    jobs = []
    for y in range(1920, YEAR + 1):
        jobs.append((False, y, y))
    for y in range(1950, YEAR + 1, 2):
        jobs.append((True, y, min(YEAR, y + 1)))

    def run(j):
        tv, y1, y2 = j
        q = ids_query(SERIES_TYPES if tv else FILM_TYPES, "P580" if tv else "P577", y1, y2, min_links(y2, tv))
        return j, sparql(q)

    with ThreadPoolExecutor(2) as ex:
        for (tv, y1, y2), rows in ex.map(run, jobs):
            if rows is None:
                log("NI ODGOVORA za", "serije" if tv else "filme", y1, y2)
                continue
            for r in rows:
                q = qnum(v(r, "f"))
                imdb = v(r, "imdb")
                if not imdb.startswith("tt"):
                    continue
                y = int(float(v(r, "y") or 0))
                if q in cat:
                    cat[q]["year"] = min(cat[q]["year"], y) if y else cat[q]["year"]
                    continue
                cat[q] = {"q": q, "tv": tv, "imdb": imdb[2:], "year": y, "en": v(r, "e"), "links": int(v(r, "links") or 0)}
    log("naslovov:", len(cat), "filmov", sum(1 for x in cat.values() if not x["tv"]), "serij", sum(1 for x in cat.values() if x["tv"]))


# ---------- 2. podrobnosti ----------

def chunks(l, n):
    for i in range(0, len(l), n):
        yield l[i:i + n]


def add_props(cat, qs):
    def run(args):
        name, prop, cap, part = args
        vals = " ".join("wd:Q" + q for q in part)
        rows = sparql("SELECT ?f (GROUP_CONCAT(DISTINCT STRAFTER(STR(?v), \"entity/Q\"); separator=\",\") AS ?vs) WHERE { VALUES ?f { %s } ?f wdt:%s ?v . } GROUP BY ?f" % (vals, prop))
        return name, cap, rows

    jobs = [(n, p, c, part) for (n, p, c) in PROPS + PROPS2 for part in chunks(qs, 300)]
    with ThreadPoolExecutor(2) as ex:
        for name, cap, rows in ex.map(run, jobs):
            if rows is None:
                log("NI ODGOVORA za", name)
                continue
            for r in rows:
                q = qnum(v(r, "f"))
                if q in cat:
                    cat[q][name] = [x for x in v(r, "vs").split(",") if x.isdigit()][:cap]

    def run_sl(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f (SAMPLE(?l) AS ?sl) (SAMPLE(?w) AS ?slw) WHERE { VALUES ?f { %s }
  OPTIONAL { ?f rdfs:label ?l FILTER(LANG(?l) = "sl") }
  OPTIONAL { ?s schema:about ?f; schema:isPartOf <https://sl.wikipedia.org/>; schema:name ?w } } GROUP BY ?f""" % vals)

    with ThreadPoolExecutor(2) as ex:
        for rows in ex.map(run_sl, list(chunks(qs, 300))):
            for r in rows or []:
                q = qnum(v(r, "f"))
                if q in cat:
                    cat[q]["slw"] = v(r, "slw")
                    sl = v(r, "slw") or v(r, "sl")
                    cat[q]["sl"] = re.sub(r"\s*\((\d{4} )?(film|nanizanka|serija|TV-serija|televizijska serija)\)$", "", sl)
    add_scores(cat, qs)
    log("podrobnosti za", len(qs))


def add_scores(cat, qs):
    """Ocene kritikov (Metacritic, Rotten Tomatoes), oskarji in festivali, dolžina."""
    def reviews(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f ?src ?sc ?m WHERE { VALUES ?f { %s } VALUES ?src { wd:Q150248 wd:Q105584 }
  ?f p:P444 ?st . ?st ps:P444 ?sc; pq:P447 ?src . OPTIONAL { ?st pq:P459 ?m } }""" % vals)

    def awards(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f (COUNT(DISTINCT ?w) AS ?wins) (MAX(?bp) AS ?best) WHERE { VALUES ?f { %s }
  ?f p:P166 ?st . ?st ps:P166 ?w . ?w wdt:P31 wd:Q19020 . BIND(IF(?w = wd:Q102427, 1, 0) AS ?bp) } GROUP BY ?f""" % vals)

    def noms(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f (COUNT(DISTINCT ?w) AS ?n) WHERE { VALUES ?f { %s }
  ?f wdt:P1411 ?w . ?w wdt:P31 wd:Q19020 } GROUP BY ?f""" % vals)

    def fest(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT DISTINCT ?f WHERE { VALUES ?f { %s } VALUES ?w { wd:Q179808 wd:Q209459 wd:Q154590 wd:Q1011547 wd:Q1027904 wd:Q103360 }
  ?f wdt:P166 ?w }""" % vals)

    def dur(part):
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?f (MAX(?a) AS ?amt) (SAMPLE(?u) AS ?unit) WHERE { VALUES ?f { %s }
  ?f p:P2047/psv:P2047 ?v . ?v wikibase:quantityAmount ?a; wikibase:quantityUnit ?u } GROUP BY ?f""" % vals)

    parts = list(chunks(qs, 300))
    with ThreadPoolExecutor(2) as ex:
        for rows in ex.map(reviews, parts):
            for row in rows or []:
                q = qnum(v(row, "f"))
                if q not in cat:
                    continue
                src, sc, m = qnum(v(row, "src")), v(row, "sc"), qnum(v(row, "m"))
                mt = re.match(r"^\s*(\d+(?:\.\d+)?)\s*(%|/\s*100)?", sc)
                if not mt:
                    continue
                val = int(round(float(mt.group(1))))
                if val > 100:
                    continue
                if src == "150248":
                    cat[q]["mc"] = str(val)
                elif src == "105584":
                    # Tomatometer (kritiki) ima prednost pred oceno publike
                    if m == "108403393" or "rt" not in cat[q] or cat[q].get("rtm") != "1":
                        if m == "108403393" or m == "":
                            cat[q]["rt"] = str(val)
                            cat[q]["rtm"] = "1" if m == "108403393" else cat[q].get("rtm", "0")
        for rows in ex.map(awards, parts):
            for row in rows or []:
                q = qnum(v(row, "f"))
                if q in cat:
                    cat[q]["wins"] = v(row, "wins")
                    cat[q]["bestpic"] = "1" if v(row, "best") in ("1", "1.0") else ""
        for rows in ex.map(noms, parts):
            for row in rows or []:
                q = qnum(v(row, "f"))
                if q in cat:
                    cat[q]["noms"] = v(row, "n")
        for rows in ex.map(fest, parts):
            for row in rows or []:
                q = qnum(v(row, "f"))
                if q in cat:
                    cat[q]["fest"] = "1"
        for rows in ex.map(dur, parts):
            for row in rows or []:
                q = qnum(v(row, "f"))
                if q not in cat:
                    continue
                try:
                    a = float(v(row, "amt"))
                except ValueError:
                    continue
                u = qnum(v(row, "unit"))
                mins = a / 60 if u == "11574" else a * 60 if u == "25235" else a
                if 20 <= mins <= 600:
                    cat[q]["dur"] = str(int(round(mins)))


def indian(x):
    return "668" in x.get("countries", []) or any(l in INDIAN_LANGS for l in x.get("langs", []))


# ---------- 3. plakati in opisi ----------

def clean_thumb(u):
    u = u.split("?")[0]
    p = "https://upload.wikimedia.org/wikipedia/"
    return u[len(p):] if u.startswith(p) else ""


def wiki_batch(host, titles, images):
    params = {"action": "query", "format": "json", "formatversion": "2", "redirects": "1", "titles": "|".join(titles),
              "prop": "extracts" + ("|pageimages" if images else ""), "exintro": "1", "explaintext": "1", "exsentences": "3", "exlimit": "20"}
    if images:
        params.update({"piprop": "thumbnail", "pilicense": "any", "pithumbsize": "330", "pilimit": "50"})
    r = get("https://%s/w/api.php?%s" % (host, urllib.parse.urlencode(params)))
    if not r or "query" not in r:
        return {}
    q = r["query"]
    back = {}
    for k in ("normalized", "redirects"):
        for x in q.get(k, []):
            back[x["to"]] = back.get(x["from"], x["from"])
    out = {}
    for p in q.get("pages", []):
        t = p.get("title", "")
        orig = back.get(t, t)
        out[orig] = (p.get("extract", ""), clean_thumb(p.get("thumbnail", {}).get("source", "")) if images else "")
    return out


def describe(cat, qs):
    by_en = {}
    for q in qs:
        by_en.setdefault(cat[q]["en"], q)
    titles = list(by_en)

    def run_en(part):
        return wiki_batch("en.wikipedia.org", part, True)

    n_img = 0
    with ThreadPoolExecutor(3) as ex:
        for res in ex.map(run_en, list(chunks(titles, 20))):
            for t, (ext, img) in res.items():
                q = by_en.get(t)
                if not q:
                    continue
                x = cat[q]
                if img:
                    x["poster"] = img
                    n_img += 1
                x["ov"] = ext
                x["ovsl"] = False
    log("angleški opisi in plakati:", n_img, "plakatov od", len(titles))
    by_sl = {}
    for q in qs:
        if cat[q].get("slw"):
            by_sl.setdefault(cat[q]["slw"], q)

    def run_sl(part):
        return wiki_batch("sl.wikipedia.org", part, False)

    n_sl = 0
    with ThreadPoolExecutor(3) as ex:
        for res in ex.map(run_sl, list(chunks(list(by_sl), 20))):
            for t, (ext, _) in res.items():
                q = by_sl.get(t)
                if q and len(ext) > 40:
                    cat[q]["ov"] = ext
                    cat[q]["ovsl"] = True
                    n_sl += 1
    log("slovenski opisi:", n_sl)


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
        vals = " ".join("wd:Q" + q for q in part)
        return sparql("""SELECT ?p (SAMPLE(?sl) AS ?s) (SAMPLE(?en) AS ?e) WHERE { VALUES ?p { %s }
  OPTIONAL { ?p rdfs:label ?sl FILTER(LANG(?sl) = "sl") } OPTIONAL { ?p rdfs:label ?en FILTER(LANG(?en) = "en") } } GROUP BY ?p""" % vals)

    out = {}
    with ThreadPoolExecutor(2) as ex:
        for rows in ex.map(run, list(chunks(ids, 400))):
            for row in rows or []:
                name = v(row, "s") or v(row, "e")
                if name:
                    out[qnum(v(row, "p"))] = name
    with gzip.open(os.path.join(OUT, "ljudje.tsv.gz"), "wt", encoding="utf-8", compresslevel=9) as f:
        for q in sorted(out, key=int):
            f.write("%s\t%s\n" % (q, clean(out[q])))
    log("imena režiserjev:", len(out))


def main():
    info_p = os.path.join(OUT, "info.json")
    info = json.load(open(info_p)) if os.path.exists(info_p) else {}
    fresh = info.get("version") == VERSION and time.time() - info.get("catalogAt", 0) < 6 * 86400 and os.path.exists(os.path.join(OUT, "katalog.tsv.gz"))
    if os.environ.get("CELOTEN") == "1":
        fresh = False
    if fresh:
        log("katalog je svež, osvežim le statistiko")
        cat = read_catalog()
    else:
        cat = {}
        collect_ids(cat)
        qs = list(cat)
        add_props(cat, qs)
        before = len(cat)
        for q in [q for q, x in cat.items() if indian(x)]:
            del cat[q]
        log("izločenih indijskih:", before - len(cat))
        describe(cat, list(cat))
        info["catalogAt"] = time.time()
        people(cat)
    svet = trending(cat)
    for q in [q for q, x in cat.items() if indian(x)]:
        del cat[q]
    write_catalog(cat)
    json.dump(svet, open(os.path.join(OUT, "svet.json"), "w"), ensure_ascii=False)
    info.update({"version": VERSION, "built": svet["built"], "count": len(cat),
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
