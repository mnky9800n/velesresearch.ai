"""Scan s3://veleslabs-open-subsurface-data/data/original/ and refresh open-data/stats.json.

Usage:
  ~/.venvs/osd/bin/python update_stats.py                 # scan S3 anonymously, write stats.json + embed fallback
  ~/.venvs/osd/bin/python update_stats.py --upload        # also upload site/ and open-data/ to S3 (profile osd)
  ~/.venvs/osd/bin/python update_stats.py --from-json f   # skip scan, rebuild HTML fallback from existing json
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import re
import threading
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

import requests

BUCKET = "veleslabs-open-subsurface-data"
BUCKET_URL = f"https://{BUCKET}.s3.us-west-2.amazonaws.com/"
NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
ROOT = pathlib.Path(__file__).resolve().parent

# Excluded from public display under the CC (no NC) / public-domain rule or empty stubs.
EXCLUDED_SOURCES = {"bgr", "netl-edx", "nopims"}

SOURCE_META: dict[str, dict[str, str]] = {
    "namss": {
        "description": "USGS 3D marine post-stack seismic (SEG-Y), US offshore",
        "license": "Public domain",
        "url": "https://walrus.wr.usgs.gov/namss/",
    },
    "namss2d": {
        "description": "USGS 2D marine seismic lines (SEG-Y), US offshore",
        "license": "Public domain",
        "url": "https://walrus.wr.usgs.gov/namss/",
    },
    "iodp-zenodo": {
        "description": "IODP scientific ocean drilling expedition records on Zenodo",
        "license": "CC BY 4.0 / CC0",
        "url": "https://zenodo.org/communities/iodp",
    },
    "gfz": {
        "description": "GFZ Data Services geophysical and subsurface datasets",
        "license": "CC BY 4.0",
        "url": "https://dataservices.gfz-potsdam.de/",
    },
    "nlog": {
        "description": "Dutch North Sea and onshore 3D seismic and borehole data",
        "license": "CC BY 4.0 / CC0",
        "url": "https://www.nlog.nl/",
    },
    "sarig-2d-cubed": {
        "description": "South Australia Cooper Basin 2D-cubed seismic volumes",
        "license": "CC BY 4.0",
        "url": "https://catalog.sarig.sa.gov.au/",
    },
    "sarig": {
        "description": "South Australia 3D post-stack seismic volumes (SEG-Y)",
        "license": "CC BY 4.0",
        "url": "https://catalog.sarig.sa.gov.au/",
    },
    "pangaea": {
        "description": "PANGAEA Lithosphere tables, marine seismic cubes, and core files",
        "license": "CC BY 4.0",
        "url": "https://www.pangaea.de/",
    },
    "ingv-instance": {
        "description": "INGV INSTANCE Italian seismic waveform benchmark dataset",
        "license": "CC BY 4.0",
        "url": "https://www.pi.ingv.it/instance/",
    },
    "ldeo-logdb": {
        "description": "LDEO LogDB downhole wireline and LWD logs (DSDP, ODP, IODP)",
        "license": "CC0 1.0",
        "url": "https://zenodo.org/communities/logdb",
    },
    "zenodo": {
        "description": "Open subsurface and geophysical datasets from Zenodo",
        "license": "CC BY 4.0 / CC0",
        "url": "https://zenodo.org/",
    },
    "ga-geophysics": {
        "description": "Geoscience Australia open airborne and regional geophysics",
        "license": "CC BY 4.0",
        "url": "https://www.ga.gov.au/",
    },
    "iodp": {
        "description": "IODP site survey seismic and drilling records",
        "license": "CC BY 4.0",
        "url": "https://www.iodp.org/",
    },
    "dgb-terranubis": {
        "description": "dGB Open Seismic Repository projects (F3, Penobscot, others)",
        "license": "CC BY-SA / CC BY",
        "url": "https://terranubis.com/datalist/free",
    },
    "boem-frs": {
        "description": "BOEM/BSEE Gulf of America digital well logs (LAS, DLIS)",
        "license": "Public domain",
        "url": "https://www.data.boem.gov/",
    },
    "sgu": {
        "description": "Geological Survey of Sweden subsurface and geophysical datasets",
        "license": "CC0 1.0",
        "url": "https://www.sgu.se/",
    },
    "bro": {
        "description": "Netherlands Key Registry of the Subsurface (BRO) models and logs",
        "license": "CC0 1.0",
        "url": "https://www.broloket.nl/",
    },
    "socat": {
        "description": "Surface Ocean CO2 Atlas (SOCAT) gridded and cruise tables",
        "license": "CC BY 4.0",
        "url": "https://socat.info/",
    },
    "usgs-cmgds": {
        "description": "USGS Coastal and Marine Geoscience Data System releases",
        "license": "Public domain",
        "url": "https://cmgds.marine.usgs.gov/",
    },
    "tellus": {
        "description": "Geological Survey Ireland Tellus airborne geophysics and geochemistry",
        "license": "CC BY 4.0",
        "url": "https://www.gsi.ie/en-ie/programmes-and-projects/tellus/",
    },
    "kgs-las": {
        "description": "Kansas Geological Survey digital wireline well logs (LAS)",
        "license": "Public domain",
        "url": "https://www.kgs.ku.edu/",
    },
    "macrostrat": {
        "description": "Macrostrat stratigraphic columns, units, and lithology tables",
        "license": "CC BY 4.0",
        "url": "https://macrostrat.org/",
    },
    "dataverseno": {
        "description": "UiT DataverseNO open marine seismic surveys",
        "license": "CC BY 4.0",
        "url": "https://dataverse.no/",
    },
    "noaa-emag2": {
        "description": "NOAA EMAG2 global Earth magnetic anomaly grid",
        "license": "Public domain",
        "url": "https://www.ncei.noaa.gov/",
    },
    "glhymps": {
        "description": "GLHYMPS global hydrogeology permeability and porosity maps",
        "license": "CC BY 4.0",
        "url": "https://borealisdata.ca/",
    },
    "boem": {
        "description": "BOEM Gulf of America well headers, tops, velocities, and sands tables",
        "license": "Public domain",
        "url": "https://www.data.boem.gov/",
    },
    "usgs-nwis": {
        "description": "USGS National Water Information System groundwater well tables",
        "license": "Public domain",
        "url": "https://waterdata.usgs.gov/",
    },
    "wamex": {
        "description": "Western Australia mineral exploration open-file metadata and tables",
        "license": "CC BY 4.0",
        "url": "https://www.dmp.wa.gov.au/",
    },
    "gsq": {
        "description": "Geological Survey of Queensland open geoscience CSV tables",
        "license": "CC BY 4.0",
        "url": "https://geoscience.data.qld.gov.au/",
    },
    "usgs-qfaults": {
        "description": "USGS Quaternary Fault and Fold Database of the United States",
        "license": "Public domain",
        "url": "https://www.usgs.gov/programs/earthquake-hazards/faults",
    },
    "gem-faults": {
        "description": "GEM Global Active Faults Database (Africa, Americas, Europe, Asia)",
        "license": "CC BY-SA 4.0",
        "url": "https://github.com/GEMScienceTools/gem-global-active-faults",
    },
    "usgs-mrdata": {
        "description": "USGS North American Magnetic Anomaly and US Bouguer/Isostatic Gravity Grids",
        "license": "Public domain",
        "url": "https://mrdata.usgs.gov/",
    },
    "usgs-ncm": {
        "description": "USGS National Crustal Model (depth to basement, 3D geology, thermal grids)",
        "license": "Public domain",
        "url": "https://www.sciencebase.gov/catalog/item/5b046c6ce4b0d8682b96353a",
    },
    "igrac-ggmn": {
        "description": "IGRAC Global Groundwater Monitoring Network (GGMN v1.0) borehole archive",
        "license": "CC BY 4.0",
        "url": "https://zenodo.org/records/21392678",
    },
    "usgs-geophysics": {
        "description": "USGS ScienceBase Earth MRI airborne magnetic, EM, and gravity surveys",
        "license": "Public domain",
        "url": "https://www.sciencebase.gov/",
    },
    "doe-gdr": {
        "description": "US DOE Geothermal Data Repository open well, seismic, and thermal submissions",
        "license": "CC BY 4.0",
        "url": "https://gdr.openei.org/",
    },
}


_local = threading.local()


def _session() -> requests.Session:
    s = getattr(_local, "session", None)
    if s is None:
        s = requests.Session()
        _local.session = s
    return s


def fetch_xml(params: dict[str, str]) -> ET.Element:
    resp = _session().get(BUCKET_URL, params=params, timeout=30)
    resp.raise_for_status()
    return ET.fromstring(resp.content)


def scan_prefix(prefix: str) -> dict:
    src_id = prefix.split("source=")[1].rstrip("/")
    count = 0
    total_bytes = 0
    latest = ""
    token = None
    while True:
        params = {"list-type": "2", "prefix": prefix}
        if token:
            params["continuation-token"] = token
        xml = fetch_xml(params)
        for obj in xml.findall("s3:Contents", NS):
            count += 1
            total_bytes += int(obj.find("s3:Size", NS).text)
            lm = obj.find("s3:LastModified", NS).text
            if lm > latest:
                latest = lm
        trunc = xml.find("s3:IsTruncated", NS)
        if trunc is not None and trunc.text == "true":
            token = xml.find("s3:NextContinuationToken", NS).text
        else:
            break
    meta = SOURCE_META.get(src_id, {
        "description": f"{src_id} archive",
        "license": "CC / Public domain",
        "url": "",
    })
    return {
        "id": src_id,
        "objects": count,
        "bytes": total_bytes,
        "latest": latest,
        "description": meta["description"],
        "license": meta["license"],
        "url": meta["url"],
    }


def scan_bucket() -> dict:
    root = fetch_xml({"list-type": "2", "delimiter": "/", "prefix": "data/original/"})
    prefixes = [
        el.text
        for el in root.findall("s3:CommonPrefixes/s3:Prefix", NS)
        if el.text.split("source=")[1].rstrip("/") not in EXCLUDED_SOURCES
    ]
    with ThreadPoolExecutor(max_workers=12) as ex:
        rows = list(ex.map(scan_prefix, prefixes))
    rows = [r for r in rows if r["objects"] > 0 and r["bytes"] > 0]
    rows.sort(key=lambda r: r["bytes"], reverse=True)
    return {
        "bucket": BUCKET,
        "region": "us-west-2",
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_objects": sum(r["objects"] for r in rows),
        "total_bytes": sum(r["bytes"] for r in rows),
        "sources": rows,
    }


def filter_stats(stats: dict) -> dict:
    rows = [
        r for r in stats["sources"]
        if r["id"] not in EXCLUDED_SOURCES and r["objects"] > 0 and r["bytes"] > 0
    ]
    rows.sort(key=lambda r: r["bytes"], reverse=True)
    return {
        "bucket": stats.get("bucket", BUCKET),
        "region": stats.get("region", "us-west-2"),
        "generated_at": stats["generated_at"],
        "total_objects": sum(r["objects"] for r in rows),
        "total_bytes": sum(r["bytes"] for r in rows),
        "sources": rows,
    }


def write_outputs(stats: dict) -> None:
    stats_path = ROOT / "open-data" / "stats.json"
    stats_text = json.dumps(stats, indent=2) + "\n"
    stats_path.write_text(stats_text, encoding="utf-8")

    html_path = ROOT / "open-data" / "index.html"
    html = html_path.read_text(encoding="utf-8")
    compact = json.dumps(stats, separators=(",", ":"))
    updated, count = re.subn(
        r'(<script id="fallback-stats" type="application/json">\s*).*?(\s*</script>)',
        lambda m: m.group(1) + compact + m.group(2),
        html,
        flags=re.DOTALL,
    )
    if count != 1:
        raise RuntimeError("Could not find fallback-stats script block in open-data/index.html")
    html_path.write_text(updated, encoding="utf-8")
    print(f"wrote {stats_path} and updated {html_path} ({stats['total_objects']:,} files, {stats['total_bytes']/1e12:.2f} TB)")


def upload_to_s3(profile: str) -> None:
    import boto3

    session = boto3.Session(profile_name=profile or None, region_name="us-west-2")
    s3 = session.client("s3")
    uploads = [
        (ROOT / "site" / "index.html", "site/index.html", "text/html; charset=utf-8", "public, max-age=300"),
        (ROOT / "open-data" / "index.html", "open-data/index.html", "text/html; charset=utf-8", "public, max-age=300"),
        (ROOT / "open-data" / "stats.json", "open-data/stats.json", "application/json; charset=utf-8", "public, max-age=120"),
    ]
    for path, key, ctype, cache in uploads:
        if not path.exists():
            continue
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=path.read_bytes(),
            ContentType=ctype,
            CacheControl=cache,
        )
        print(f"uploaded s3://{BUCKET}/{key}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-json", type=pathlib.Path, help="Rebuild fallback HTML from an existing stats.json")
    ap.add_argument("--upload", action="store_true", help="Upload site/ and open-data/ to S3")
    ap.add_argument("--profile", default="osd", help="AWS CLI profile for --upload")
    args = ap.parse_args()

    if args.from_json:
        stats = filter_stats(json.loads(args.from_json.read_text(encoding="utf-8")))
    else:
        stats = scan_bucket()
    write_outputs(stats)
    if args.upload:
        upload_to_s3(args.profile)


if __name__ == "__main__":
    main()
