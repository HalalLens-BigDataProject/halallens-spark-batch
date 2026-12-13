"""Import the batch results into Elasticsearch, without running the Spark batch.

Usage:
    python import-batch-results.py --dry-run
    python import-batch-results.py --es-url http://localhost:9201 --replace
"""
import argparse
import glob
import json
import os
import sys

import requests

INDEX = "batch-insights"

# Fields that identify one row of each analysis: re-importing the same row overwrites it.
KEY_FIELDS = {
    "brands": ["brand"],
    "countries": ["country"],
    "flagged_ingredients": ["classification", "ingredient"],
    "ingredient_origin": ["kind", "origin"],
    "haram_origin_country": ["country", "origin"],
}


def load(folder):
    with open(os.path.join(folder, "mappings", INDEX + ".json"), encoding="utf-8") as f:
        mapping = json.load(f)
    files = sorted(glob.glob(os.path.join(folder, "data", INDEX, "part-*.json")))
    if not files:
        sys.exit("No data/" + INDEX + "/part-*.json files found.")
    docs = []
    for path in files:
        with open(path, encoding="utf-8") as f:
            docs += [json.loads(line) for line in f if line.strip()]
    return mapping, docs


def doc_id(doc):
    analysis = doc.get("analysis")
    if analysis not in KEY_FIELDS:
        raise ValueError("Unknown analysis: %r" % analysis)
    missing = [k for k in KEY_FIELDS[analysis] if doc.get(k) is None]
    if missing:
        raise ValueError("%s row without %s" % (analysis, missing))
    return "|".join([analysis] + [str(doc[k]) for k in KEY_FIELDS[analysis]])


def validate(mapping, docs):
    allowed = set(mapping["mappings"]["properties"])
    ids = set()
    for n, doc in enumerate(docs, 1):
        unknown = set(doc) - allowed
        if unknown:
            raise ValueError("Row %d has fields not in the mapping: %s" % (n, sorted(unknown)))
        i = doc_id(doc)
        if i in ids:
            raise ValueError("Duplicate row: " + i)
        ids.add(i)
    counts = {}
    for doc in docs:
        counts[doc["analysis"]] = counts.get(doc["analysis"], 0) + 1
    return counts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--es-url", default=os.environ.get("ES_URL", "http://localhost:9201"))
    parser.add_argument("--dir", default=os.path.dirname(os.path.abspath(__file__)))
    parser.add_argument("--replace", action="store_true", help="delete the index first if it exists")
    parser.add_argument("--dry-run", action="store_true", help="check the files, write nothing")
    args = parser.parse_args()

    mapping, docs = load(args.dir)
    counts = validate(mapping, docs)
    print("Validated rows:", len(docs), counts)
    if args.dry_run:
        print("Dry run: nothing written.")
        return

    es = args.es_url.rstrip("/")
    if requests.head(es + "/" + INDEX).status_code == 200:
        if not args.replace:
            sys.exit("Index %s already exists. Run again with --replace to overwrite it." % INDEX)
        requests.delete(es + "/" + INDEX).raise_for_status()
        print("Deleted old index", INDEX)

    requests.put(es + "/" + INDEX, json=mapping).raise_for_status()

    lines = []
    for doc in docs:
        lines.append(json.dumps({"index": {"_index": INDEX, "_id": doc_id(doc)}}))
        lines.append(json.dumps(doc, ensure_ascii=False))
    body = ("\n".join(lines) + "\n").encode("utf-8")
    r = requests.post(es + "/_bulk?refresh=true", data=body,
                      headers={"Content-Type": "application/x-ndjson"})
    r.raise_for_status()
    result = r.json()
    if result.get("errors"):
        first = next(i for i in result["items"] if "error" in i["index"])
        sys.exit("Bulk import failed: " + json.dumps(first["index"]["error"]))

    count = requests.get(es + "/" + INDEX + "/_count").json()["count"]
    print("Imported %d rows into %s at %s" % (count, INDEX, es))
    if count != len(docs):
        sys.exit("Count mismatch: expected %d" % len(docs))


if __name__ == "__main__":
    main()