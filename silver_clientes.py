import base64
import io
import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

# ---------------------------------------------------------------- configuracao
S3_ENDPOINT_URL = os.environ.get("S3_ENDPOINT_URL", "http://localhost:9000")
BUCKET_NAME = os.environ.get("BUCKET_NAME", "datalake")

BRONZE_PREFIX = "bronze/cdc/clientes_lake/"
SILVER_PREFIX = "silver/clientes_lake/"

PG = dict(
    host=os.environ.get("PG_HOST", "localhost"),
    port=int(os.environ.get("PG_PORT", "5434")),
    user=os.environ.get("PG_USER", "admin"),
    password=os.environ.get("PG_PASSWORD", "admin"),
    dbname=os.environ.get("PG_DB", "bigdata"),
)

DECIMAL_SCALE = 2

COLUNAS_SILVER = ["id", "nome_completo", "dt_cadastro", "dt_ultima_compra", "total_gasto", "qtd_compra"]

SILVER_SCHEMA = pa.schema([
    ("id", pa.int64()),
    ("nome_completo", pa.string()),
    ("dt_cadastro", pa.date32()),
    ("dt_ultima_compra", pa.timestamp("us")),
    ("total_gasto", pa.decimal128(15, DECIMAL_SCALE)),
    ("qtd_compra", pa.int64()),
])

# conta o que apareceu na bronze (ajuda a diagnosticar arquivos antigos, de antes da conversao no Flink)
formatos_vistos = {"decimal_texto": 0, "decimal_base64": 0, "epoch_legado": 0}


def get_s3():
    access_key = os.environ.get("S3_ACCESS_KEY")
    secret_key = os.environ.get("S3_SECRET_KEY")
    if not access_key or not secret_key:
        raise SystemExit(
            "Defina S3_ACCESS_KEY e S3_SECRET_KEY (chaves geradas no Alarik Web Console, "
            "http://localhost:3000) como variaveis de ambiente antes de rodar."
        )
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def listar_chaves(s3, prefixo):
    """Lista TODOS os objetos do prefixo, seguindo a paginacao (max. 1000 por pagina)."""
    chaves, token = [], None
    while True:
        kwargs = {"Bucket": BUCKET_NAME, "Prefix": prefixo}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                chaves.append(obj["Key"])
        if resp.get("IsTruncated"):
            token = resp["NextContinuationToken"]
        else:
            break
    return chaves


def ler_bronze(s3):
    chaves = listar_chaves(s3, BRONZE_PREFIX)
    print(f"[SILVER] {len(chaves)} arquivos Parquet em s3://{BUCKET_NAME}/{BRONZE_PREFIX}")
    if not chaves:
        raise SystemExit("Nenhum arquivo na bronze. O job do Flink ja gravou algo?")

    frames = []
    for chave in chaves:
        corpo = s3.get_object(Bucket=BUCKET_NAME, Key=chave)["Body"].read()
        frames.append(pq.read_table(io.BytesIO(corpo)).to_pandas())
    df = pd.concat(frames, ignore_index=True)
    print(f"[SILVER] {len(df)} eventos lidos")
    return df


def reconstruir_estado(df):
    """Ultimo evento por id (ordem por lsn); descarta ids cujo ultimo evento e 'd'."""
    df = df.dropna(subset=["id"])
    # ts_ms desempata eventos com o mesmo lsn; kind='stable' preserva a ordem de leitura
    df = df.sort_values(["lsn", "ts_ms"], na_position="first", kind="stable")
    ultimo = df.drop_duplicates(subset="id", keep="last")
    return ultimo[ultimo["op"] != "d"].sort_values("id")


# ---------------------------------------------------------------- conversao de tipos
def _to_int(v):
    return None if pd.isna(v) else int(v)


def _to_decimal(v):
    if pd.isna(v):
        return None
    s = str(v).strip()
    try:
        d = Decimal(s)
        formatos_vistos["decimal_texto"] += 1
    except InvalidOperation:
        # arquivo antigo: decimal em base64 (decimal.handling.mode=precise)
        raw = base64.b64decode(s)
        d = Decimal(int.from_bytes(raw, "big", signed=True)).scaleb(-DECIMAL_SCALE)
        formatos_vistos["decimal_base64"] += 1
    return d.quantize(Decimal(1).scaleb(-DECIMAL_SCALE))


def _to_date(v):
    """date/Timestamp/texto ISO -> date. Inteiro (arquivo antigo) = dias desde 1970."""
    if v is None or pd.isna(v):
        return None
    if isinstance(v, datetime):  # inclui pd.Timestamp; vem antes de date (datetime herda de date)
        return v.date()
    if isinstance(v, date):
        return v
    s = str(v).strip()
    if s.lstrip("-").isdigit():
        formatos_vistos["epoch_legado"] += 1
        return date(1970, 1, 1) + timedelta(days=int(s))
    return date.fromisoformat(s[:10])


def _to_timestamp(v):
    """datetime/Timestamp/texto ISO -> datetime. Inteiro (arquivo antigo) = us ou ms desde 1970."""
    if v is None or pd.isna(v):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, datetime):
        return v
    s = str(v).strip()
    if s.lstrip("-").isdigit():
        formatos_vistos["epoch_legado"] += 1
        n = int(s)
        delta = timedelta(microseconds=n) if abs(n) >= 10**14 else timedelta(milliseconds=n)
        return datetime(1970, 1, 1) + delta
    return datetime.fromisoformat(s)


def montar_tabela_silver(atual):
    return pa.table(
        {
            "id": pa.array([_to_int(v) for v in atual["id"]], pa.int64()),
            "nome_completo": pa.array([None if pd.isna(v) else str(v) for v in atual["nome_completo"]], pa.string()),
            "dt_cadastro": pa.array([_to_date(v) for v in atual["dt_cadastro"]], pa.date32()),
            "dt_ultima_compra": pa.array([_to_timestamp(v) for v in atual["dt_ultima_compra"]], pa.timestamp("us")),
            "total_gasto": pa.array([_to_decimal(v) for v in atual["total_gasto"]], SILVER_SCHEMA.field("total_gasto").type),
            "qtd_compra": pa.array([_to_int(v) for v in atual["qtd_compra"]], pa.int64()),
        },
        schema=SILVER_SCHEMA,
    )


# ---------------------------------------------------------------- saida
def data_execucao():
    try:
        import zoneinfo
        tz = zoneinfo.ZoneInfo("America/Sao_Paulo")
    except Exception:  # Windows sem tzdata
        tz = timezone(timedelta(hours=-3))
    return datetime.now(tz).strftime("%Y-%m-%d")


def gravar_silver(s3, tabela):
    buf = io.BytesIO()
    pq.write_table(tabela, buf, compression="snappy")
    chave = f"{SILVER_PREFIX}dt={data_execucao()}/clientes.parquet"
    s3.put_object(Bucket=BUCKET_NAME, Key=chave, Body=buf.getvalue())
    print(f"[SILVER] gravado: s3://{BUCKET_NAME}/{chave}")
    return chave


def validar(tabela):
    total_silver = sum((v for v in tabela.column("total_gasto").to_pylist() if v is not None), Decimal(0))
    n_silver = tabela.num_rows
    print(f"\n[SILVER]   COUNT(*) = {n_silver} | SUM(total_gasto) = {total_silver}")

    try:
        import psycopg2
    except ImportError:
        print("[VALIDACAO] psycopg2 nao instalado (pip install psycopg2-binary). "
              "Rode no pgAdmin: SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;")
        return
    try:
        with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake")
            n_pg, soma_pg = cur.fetchone()
    except Exception as e:
        print(f"[VALIDACAO] nao consegui consultar o Postgres: {e}")
        return

    soma_pg = Decimal(soma_pg or 0)
    print(f"[POSTGRES] COUNT(*) = {n_pg} | SUM(total_gasto) = {soma_pg}")
    ok_n, ok_soma = n_silver == n_pg, total_silver == soma_pg
    print(f"[VALIDACAO] contagem: {'OK' if ok_n else 'DIVERGENTE'} | soma: {'OK' if ok_soma else 'DIVERGENTE'}")
    if not (ok_n and ok_soma):
        print("Dicas: aguarde >30s apos a ultima alteracao no Postgres (janela do Flink) e rode de novo; "
              "se so a soma divergir, confira o formato de total_gasto (ver 'formatos' acima).")


def main():
    s3 = get_s3()
    bronze = ler_bronze(s3)
    atual = reconstruir_estado(bronze)
    print(f"[SILVER] {len(atual)} clientes no estado atual "
          f"({bronze['id'].nunique()} ids distintos na bronze)")

    tabela = montar_tabela_silver(atual)
    print(f"[SILVER] formatos detectados: {formatos_vistos}")
    print(tabela.to_pandas().head(5).to_string(index=False))

    gravar_silver(s3, tabela)
    validar(tabela)


if __name__ == "__main__":
    main()