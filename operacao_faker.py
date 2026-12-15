import argparse
import os
import random
import time as _time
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
 
N_INSERT, N_UPDATE, N_DELETE = 50, 100, 30
N_UPDATES_ID_MULTI = 5      # um id atualizado varias vezes
N_UPDATES_ID_EXCLUIDO = 2   # um id atualizado e depois excluido
 
 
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
 
 
def gerar_cliente(fake):
    nome = fake.name()
    dt_cadastro = fake.date_between(start_date="-3y", end_date="-1y")
    qtd_compra = random.randint(0, 50)
    if qtd_compra == 0:
        total_gasto, dt_ultima_compra = Decimal("0.00"), None
    else:
        inicio = datetime.combine(dt_cadastro, time.min)
        dt_ultima_compra = fake.date_time_between(start_date=inicio, end_date="now")
        total_gasto = Decimal(str(round(qtd_compra * random.uniform(20, 400), 2))).quantize(Decimal("0.01"))
    return (nome, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra)
 
 
def stmt_insert(fake):
    linha = gerar_cliente(fake)
    return (f"INSERT INTO public.clientes_lake ({COLUNAS}) VALUES "
            f"({', '.join(_sql(v) for v in linha)});")
 
 
def stmt_compra(id_):
    """Registrar uma compra."""
    valor = Decimal(str(round(random.uniform(20, 400), 2))).quantize(Decimal("0.01"))
    return ("UPDATE public.clientes_lake SET qtd_compra = COALESCE(qtd_compra, 0) + 1, "
            f"total_gasto = COALESCE(total_gasto, 0) + {valor}, dt_ultima_compra = NOW() "
            f"WHERE id = {id_};")
 
 
def stmt_delete(id_):
    return f"DELETE FROM public.clientes_lake WHERE id = {id_};"
 
 
def planejar(ids_existentes, fake):
    """Devolve (lista de comandos SQL, id_multi, id_excluido)."""
    n_outros_updates = N_UPDATE - N_UPDATES_ID_MULTI - N_UPDATES_ID_EXCLUIDO
    n_outros_deletes = N_DELETE - 1  # o id "atualizado e excluido" ja conta como 1 delete
    precisa = 2 + n_outros_updates + n_outros_deletes
    if len(ids_existentes) < precisa:
        raise SystemExit(f"Preciso de pelo menos {precisa} linhas na tabela (tem {len(ids_existentes)}). "
                         "Rode a carga inicial antes.")
 
    pool = random.sample(sorted(ids_existentes), precisa)
    id_multi, id_excluido = pool[0], pool[1]
    ids_updates = pool[2:2 + n_outros_updates]
    ids_deletes = pool[2 + n_outros_updates:]
 
    inserts = [stmt_insert(fake) for _ in range(N_INSERT)]
    updates = (
        [stmt_compra(id_multi) for _ in range(N_UPDATES_ID_MULTI)]
        + [stmt_compra(id_excluido) for _ in range(N_UPDATES_ID_EXCLUIDO)]
        + [stmt_compra(i) for i in ids_updates]
    )
    random.shuffle(updates)
    deletes = [stmt_delete(i) for i in ids_deletes] + [stmt_delete(id_excluido)]  # excluido por ultimo
 
    return inserts + updates + deletes, id_multi, id_excluido
 
 
def salvar_sql(comandos, caminho, id_multi, id_excluido):
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", encoding="utf-8") as f:
        f.write("-- Operacoes de teste do pipeline (Etapa 5), geradas com Faker\n")
        f.write(f"-- {N_INSERT} INSERT, {N_UPDATE} UPDATE, {N_DELETE} DELETE\n")
        f.write(f"-- id atualizado varias vezes: {id_multi} ({N_UPDATES_ID_MULTI}x)\n")
        f.write(f"-- id atualizado e depois excluido: {id_excluido}\n\n")
        for c in comandos:
            f.write(c + "\n")
    print(f"[OPS] SQL salvo em {caminho}")
 
 
def executar(comandos, pausa):
    import psycopg2
 
    conn = psycopg2.connect(**PG)
    conn.autocommit = True  # cada comando e uma transacao: o Debezium captura um evento por comando
    with conn, conn.cursor() as cur:
        for c in comandos:
            cur.execute(c)
            _time.sleep(pausa)
        cur.execute("SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake")
        n, soma = cur.fetchone()
    print(f"[OPS] {len(comandos)} comandos executados")
    print(f"[POSTGRES] COUNT(*) = {n} | SUM(total_gasto) = {soma}")
 
 
def ler_ids():
    import psycopg2
 
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM public.clientes_lake")
        return [r[0] for r in cur.fetchall()]
 
 
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=7, help="semente (mesmos dados a cada execucao)")
    ap.add_argument("--saida-sql", default="sql/03_operacoes.sql")
    ap.add_argument("--so-gerar", action="store_true", help="so grava o SQL, sem executar")
    ap.add_argument("--pausa", type=float, default=0.05, help="segundos entre comandos")
    args = ap.parse_args()
 
    Faker.seed(args.seed)
    random.seed(args.seed)
    fake = Faker("pt_BR")
 
    ids = ler_ids()
    print(f"[OPS] {len(ids)} linhas na tabela antes das operacoes")
    comandos, id_multi, id_excluido = planejar(ids, fake)
    salvar_sql(comandos, args.saida_sql, id_multi, id_excluido)
    print(f"[OPS] id atualizado varias vezes: {id_multi} | id atualizado e excluido: {id_excluido}")
 
    if not args.so_gerar:
        executar(comandos, args.pausa)
 
 
if __name__ == "__main__":
    main()
 