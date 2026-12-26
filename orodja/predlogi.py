import sys, os, urllib.request, json
out = sys.argv[1]; os.makedirs(out, exist_ok=True)
UA = "CozyTime-katalog/1.0 (Android film app; catalog builder on GitHub Actions) python-urllib"
for u in ["https://query.wikidata.org/sparql?format=json&query=SELECT%20%3Fx%20WHERE%20%7B%20wd%3AQ42%20wdt%3AP31%20%3Fx%20%7D",
          "https://wikimedia.org/api/rest_v1/metrics/pageviews/top/en.wikipedia/all-access/2026/12/20",
          "https://en.wikipedia.org/w/api.php?action=query&format=json&prop=pageimages&piprop=thumbnail&pilicense=any&pithumbsize=330&titles=Dune:_Part_Two"]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=60)
        print("OK", r.status, u[:80], r.read()[:300])
    except Exception as e:
        print("NAPAKA", u[:80], e)
