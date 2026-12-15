import argparse
import os
import random
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path

from faker import Faker

PG = dict(
    host=os.environ.get("PG_HOST", "localhost"),
    port=int(os.environ.get("PG_PORT", "5434")),
    user=os.environ.get("PG_USER", "admin"),
    password=os.environ.get("PG_PASSWORD", "admin"),
    dbname=os.environ.get("PG_DB", "bigdata"),
)

COLUNAS = "nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra"


def gerar_cliente(fake):
    nome = fake.name()
    dt_cadastro = fake.date_between(start_date="-3y", end_date="-1y")
    qtd_compra = random.randint(0, 50)

    if qtd_compra == 0:
        total_gasto = Decimal("0.00")
        dt_ultima_compra = None
    else:
        inicio = datetime.combine(dt_cadastro, time.min)  # nunca antes do cadastro
        dt_ultima_compra = fake.date_time_between(start_date=inicio, end_date="now")
        total_gasto = Decimal(str(round(qtd_compra * random.uniform(20, 400), 2))).quantize(Decimal("0.01"))

    return (nome, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra)


def _sql(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    if isinstance(v, datetime):  # antes de date: datetime herda de date
        return f"'{v.isoformat(sep=' ')}'"
    if isinstance(v, date):
        return f"'{v.isoformat()}'"
    return str(v)


def salvar_sql(linhas, caminho):
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", encoding="utf-8") as f:
        f.write(f"-- Carga inicial de public.clientes_lake ({len(linhas)} linhas geradas com Faker)\n")
        for linha in linhas:
            f.write(f"INSERT INTO public.clientes_lake ({COLUNAS}) VALUES "
                    f"({', '.join(_sql(v) for v in linha)});\n")
    print(f"[GERAR] SQL da carga salvo em {caminho}")


def inserir(linhas, forcar):
    import psycopg2
    from psycopg2.extras import execute_values

    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM public.clientes_lake")
        existentes = cur.fetchone()[0]
        if existentes and not forcar:
            raise SystemExit(f"A tabela ja tem {existentes} linhas. Use --forcar para inserir mesmo assim.")
        execute_values(cur, f"INSERT INTO public.clientes_lake ({COLUNAS}) VALUES %s", linhas)
    print(f"[GERAR] {len(linhas)} linhas inseridas em public.clientes_lake")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--qtd", type=int, default=1000, help="linhas a gerar (minimo exigido: 1000)")
    ap.add_argument("--seed", type=int, default=42, help="semente, para reproduzir os mesmos dados")
    ap.add_argument("--saida-sql", default="outputs/carga_inicial.sql", help="onde salvar o SQL da carga")
    ap.add_argument("--sem-banco", action="store_true", help="so gera o arquivo SQL")
    ap.add_argument("--forcar", action="store_true", help="insere mesmo se a tabela ja tiver linhas")
    args = ap.parse_args()

    Faker.seed(args.seed)
    random.seed(args.seed)
    fake = Faker("pt_BR")

    linhas = [gerar_cliente(fake) for _ in range(args.qtd)]
    salvar_sql(linhas, args.saida_sql)
    if not args.sem_banco:
        inserir(linhas, args.forcar)


if __name__ == "__main__":
    main()