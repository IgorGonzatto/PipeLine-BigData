import base64
import io
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from pyflink.common import Time, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows

# Enderecos da rede interna do Docker
KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "postgres_cdc.public.clientes_lake"

S3_ENDPOINT_URL = "http://alarik:8080"
BUCKET_NAME = "datalake"

WINDOW_SECONDS = 30
OPS_VALIDAS = ("c", "u", "r", "d")

PARQUET_SCHEMA = pa.schema([
    ("op", pa.string()),
    ("lsn", pa.int64()),
    ("ts_ms", pa.int64()),
    ("id", pa.int64()),
    ("nome_completo", pa.string()),
    ("dt_cadastro", pa.date32()),
    ("dt_ultima_compra", pa.timestamp("us")),
    ("total_gasto", pa.decimal128(15, 2)),
    ("qtd_compra", pa.int64()),
])


def _credencial(nome):
    valor = os.environ.get(nome)
    if not valor:
        raise SystemExit(
            f"Variavel de ambiente {nome} nao definida. Gere a chave no Alarik Web Console "
            f"(http://localhost:3000) e passe-a com: docker exec -e {nome}=<valor> ..."
        )
    return valor


def _sp_tz():
    try:
        import zoneinfo
        return zoneinfo.ZoneInfo("America/Sao_Paulo")
    except Exception:
        return timezone(timedelta(hours=-3))  # Brasil sem horario de verao desde 2019


# ------------------------------------------------------------ conversoes Debezium
def _dias_para_data(v):
    """DATE do Debezium (dias desde 1970-01-01) -> 'AAAA-MM-DD'."""
    if v is None:
        return None
    if isinstance(v, int):
        return (date(1970, 1, 1) + timedelta(days=v)).isoformat()
    return str(v)


def _micros_para_timestamp(v):
    """TIMESTAMP do Debezium (microssegundos desde a epoca) -> 'AAAA-MM-DD HH:MM:SS[.ffffff]'."""
    if v is None:
        return None
    if isinstance(v, int):
        return (datetime(1970, 1, 1) + timedelta(microseconds=v)).isoformat(sep=" ")
    return str(v)


def _decimal_str(v):
    """NUMERIC -> texto com 2 casas. Aceita texto (mode=string) e base64 (mode=precise)."""
    if v is None:
        return None
    s = str(v).strip()
    try:
        d = Decimal(s)
    except InvalidOperation:
        d = Decimal(int.from_bytes(base64.b64decode(s), "big", signed=True)).scaleb(-2)
    return str(d.quantize(Decimal("0.01")))


def parse_event(raw_json):
    """Debezium -> (dt, json_da_linha). Eventos invalidos sao descartados."""
    try:
        data = json.loads(raw_json)
        if isinstance(data, dict) and "payload" in data and "op" not in data:
            data = data["payload"]  # caso schemas.enable=true

        op = data.get("op")
        if op not in OPS_VALIDAS:
            return
        ts_ms = data.get("ts_ms") or int(time.time() * 1000)
        lsn = (data.get("source") or {}).get("lsn")

        if op == "d":
            # DELETE: after e nulo, o id vem de before
            before = data.get("before") or {}
            linha = {"op": op, "lsn": lsn, "ts_ms": ts_ms, "id": before.get("id"),
                     "nome_completo": None, "dt_cadastro": None, "dt_ultima_compra": None,
                     "total_gasto": None, "qtd_compra": None}
        else:
            after = data.get("after") or {}
            linha = {"op": op, "lsn": lsn, "ts_ms": ts_ms, "id": after.get("id"),
                     "nome_completo": after.get("nome_completo"),
                     "dt_cadastro": _dias_para_data(after.get("dt_cadastro")),
                     "dt_ultima_compra": _micros_para_timestamp(after.get("dt_ultima_compra")),
                     "total_gasto": _decimal_str(after.get("total_gasto")),
                     "qtd_compra": after.get("qtd_compra")}

        if linha["id"] is None:
            print(f"[PARSE] evento sem id descartado: {str(raw_json)[:200]}")
            return

        dt = datetime.fromtimestamp(ts_ms / 1000, tz=_sp_tz()).strftime("%Y-%m-%d")
        yield (dt, json.dumps(linha))
    except Exception as e:
        print(f"[PARSE] evento descartado: {e} | {str(raw_json)[:200]}")


# ------------------------------------------------------------ sink (bronze)
def _linha_parquet(r):
    """Linha JSON (textos) -> valores tipados de acordo com PARQUET_SCHEMA."""
    return {
        "op": r["op"],
        "lsn": r["lsn"],
        "ts_ms": r["ts_ms"],
        "id": r["id"],
        "nome_completo": r["nome_completo"],
        "dt_cadastro": date.fromisoformat(r["dt_cadastro"]) if r["dt_cadastro"] else None,
        "dt_ultima_compra": datetime.fromisoformat(r["dt_ultima_compra"]) if r["dt_ultima_compra"] else None,
        "total_gasto": Decimal(r["total_gasto"]) if r["total_gasto"] is not None else None,
        "qtd_compra": r["qtd_compra"],
    }


def eventos_para_tabela(elementos):
    registros = [_linha_parquet(json.loads(e[1])) for e in elementos]
    return pa.Table.from_pylist(registros, schema=PARQUET_SCHEMA)


class GravaParquetS3(ProcessWindowFunction):
    def __init__(self, access_key, secret_key):
        # lidas do ambiente na submissao e serializadas junto com a funcao
        self.access_key = access_key
        self.secret_key = secret_key

    def open(self, runtime_context):
        self.s3 = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT_URL,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        try:
            self.s3.head_bucket(Bucket=BUCKET_NAME)
        except Exception as e:
            print(f"[SINK BRONZE] bucket '{BUCKET_NAME}' inacessivel: {e} "
                  f"(crie-o no Alarik Web Console e confira as chaves)")

    def process(self, key, context, elements):
        tabela = eventos_para_tabela(elements)
        if tabela.num_rows == 0:
            return
        buf = io.BytesIO()
        pq.write_table(tabela, buf, compression="snappy")

        chave = f"bronze/cdc/clientes_lake/dt={key}/eventos-{int(time.time() * 1000)}.parquet"
        self.s3.put_object(Bucket=BUCKET_NAME, Key=chave, Body=buf.getvalue())
        print(f"[SINK BRONZE] {tabela.num_rows} eventos -> {chave}")
        yield chave

    def clear(self, context):
        pass


def run_pipeline():
    access_key = _credencial("S3_ACCESS_KEY")
    secret_key = _credencial("S3_SECRET_KEY")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id("pyflink_bronze_consumer")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "KafkaDebeziumSource")

    (
        stream
        .flat_map(parse_event, output_type=Types.TUPLE([Types.STRING(), Types.STRING()]))
        .key_by(lambda t: t[0], key_type=Types.STRING())
        .window(TumblingProcessingTimeWindows.of(Time.seconds(WINDOW_SECONDS)))
        .process(GravaParquetS3(access_key, secret_key), output_type=Types.STRING())
        .print()  # sink terminal exigido pelo Flink
    )

    env.execute("Pyflink Bronze CDC Pipeline")


if __name__ == "__main__":
    run_pipeline()