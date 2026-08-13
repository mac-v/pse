import logging
import os
import time
from pathlib import Path

import pandas as pd
import requests

log = logging.getLogger(__name__)

API = "https://api.raporty.pse.pl/api"
DATA_START = "2024-06-14"

RCE_PLN = "rce-pln"
PDGOPKD = "pdgopkd"

FIELDS = {
    RCE_PLN: ["dtime", "business_date", "rce_pln"],
    PDGOPKD: ["dtime", "business_date", "gen_fv", "gen_wi", "kse_pow_dem"],
}

DATA_DIR = Path("data")
PARQUET = {
    RCE_PLN: DATA_DIR / "rce_pln.parquet",
    PDGOPKD: DATA_DIR / "pdgopkd.parquet",
}

BRONZE = {RCE_PLN: "rce_pln", PDGOPKD: "pdgopkd"}

TIMEOUT = 60
RETRIES = 4


def _get(url):
    for i in range(RETRIES):
        try:
            r = requests.get(url, timeout=TIMEOUT)
            if r.status_code < 500:
                r.raise_for_status()
                return r.json()
        except requests.RequestException:
            if i == RETRIES - 1:
                raise
        time.sleep(2**i)
    raise RuntimeError(f"unavailable: {url}")


def fetch(endpoint, start, end=None):
    end = end or pd.Timestamp.today().date().isoformat()
    cols = FIELDS[endpoint]
    select = ",".join(cols)
    rows: list[dict] = []
    for month in pd.period_range(start, end, freq="M"):
        s = max(pd.Timestamp(start), month.start_time).date().isoformat()
        e = min(pd.Timestamp(end), month.end_time).date().isoformat()
        url = (
            f"{API}/{endpoint}"
            f"?$filter=business_date ge '{s}' and business_date le '{e}'"
            f"&$select={select}&$orderby=business_date"
        )
        while url:
            data = _get(url)
            rows += data.get("value", [])
            url = data.get("nextLink")
            time.sleep(0.2)
    return pd.DataFrame(rows).reindex(columns=cols)


def last_business_date(endpoint):
    path = PARQUET[endpoint]
    if not path.exists():
        return None
    return pd.read_parquet(path, columns=["business_date"])["business_date"].max()


def save(endpoint, df):
    path = PARQUET[endpoint]
    if path.exists():
        df = pd.concat([pd.read_parquet(path), df])
    df = df.drop_duplicates(subset="dtime", keep="last").sort_values("dtime")
    DATA_DIR.mkdir(exist_ok=True)
    df.to_parquet(path, index=False)
    return df


def update(endpoint):
    start = last_business_date(endpoint) or DATA_START
    return save(endpoint, fetch(endpoint, start))


def update_all():
    for ep in (RCE_PLN, PDGOPKD):
        df = update(ep)
        log.info(f"{ep}: {len(df)} rows, to {df['business_date'].max()}")


def load_to_databricks(batch=500):
    from databricks import sql

    with (
        sql.connect(
            server_hostname=os.environ["DBT_HOST"],
            http_path=os.environ["DBT_HTTP_PATH"],
            access_token=os.environ["DBT_TOKEN"],
        ) as conn,
        conn.cursor() as cur,
    ):
        for ep, tbl in BRONZE.items():
            df = pd.read_parquet(PARQUET[ep])
            numeric = {c: pd.api.types.is_numeric_dtype(df[c]) for c in df.columns}
            ddl = ", ".join(
                f"{c} DOUBLE" if numeric[c] else f"{c} STRING" for c in df.columns
            )
            for c in df.columns:
                if not numeric[c]:
                    df[c] = df[c].astype("string")
            df = df.astype(object).where(pd.notna(df), None)
            rows = list(df.itertuples(index=False, name=None))
            table = f"workspace.raw.{tbl}"
            cur.execute(f"CREATE OR REPLACE TABLE {table} ({ddl})")
            ph = "(" + ", ".join(["?"] * len(df.columns)) + ")"
            for i in range(0, len(rows), batch):
                chunk = rows[i : i + batch]
                cur.execute(
                    f"INSERT INTO {table} VALUES " + ", ".join([ph] * len(chunk)),
                    [v for r in chunk for v in r],
                )
            log.info(f"{table}: {len(rows)} rows")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    update_all()
