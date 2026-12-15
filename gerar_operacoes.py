import argparse
import os
import random
from datetime import datetime, time
from pathlib import Path

from faker import Faker

PG = dict(
    host=os.environ.get("PG_HOST", "localhost"),
    port=int(os.environ.get("PG_PORT", "5434")),
    user=os.environ.get("PG_USER", "admin"),
    password=os.environ.get("PG_PASSWORD", "admin"),
    dbname=os.environ.get("PG_DB", "bigdata"),
)

N_INSERT, N_UPDATE, N_DELETE = 60, 120, 30
VEZES_ID_VARIAS_ATUALIZACOES = 6
VEZES_ID_ATUALIZADO_E_EXCLUIDO = 3

COLUNAS = "nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra"


def sql_insert(fake):
    nome = fake.name().replace("'", "''")
    dt_cadastro = fake.date_between(start_date="-1y", end_date="today")
    qtd_compra = random.randint(0, 20)
    if qtd_compra == 0:
        total_gasto, dt_ultima = "0.00", "NULL"
    else:
        ultima = fake.date_time_between(start_date=datetime.combine(dt_cadastro, time.min), end_date="now")
        total_gasto = f"{qtd_compra * random.uniform(20, 400):.2f}"
        dt_ultima = f"'{ultima.isoformat(sep=' ')}'"
    return (f"INSERT INTO public.clientes_lake ({COLUNAS}) VALUES "
            f"('{nome}', '{dt_cadastro.isoformat()}', {dt_ultima}, {total_gasto}, {qtd_compra});")


def sql_update(id_, fake):
    """Registra uma compra. GREATEST garante dt_ultima_compra >= dt_cadastro e nunca regride."""
    valor = f"{random.uniform(20, 400):.2f}"
    quando = fake.date_time_between(start_date="-30d", end_date="now").isoformat(sep=" ")
    return (f"UPDATE public.clientes_lake SET qtd_compra = qtd_compra + 1, "
            f"total_gasto = total_gasto + {valor}, "
            f"dt_ultima_compra = GREATEST(COALESCE(dt_ultima_compra, dt_cadastro::timestamp), '{quando}'::timestamp) "
            f"WHERE id = {id_};")


def sql_delete(id_):
    return f"DELETE FROM public.clientes_lake WHERE id = {id_};"


def planejar(ids, fake):
    if len(ids) < N_DELETE + N_UPDATE:
        raise SystemExit(f"A tabela precisa ter ao menos {N_DELETE + N_UPDATE} linhas "
                         f"(tem {len(ids)}). Rode antes o gerar_dados.py.")
    ids = list(ids)
    random.shuffle(ids)
    excluir = ids[:N_DELETE]
    restantes = ids[N_DELETE:]

    id_atualizado_e_excluido = excluir[0]
    id_varias_atualizacoes = restantes[0]

    alvos = [id_varias_atualizacoes] * VEZES_ID_VARIAS_ATUALIZACOES
    alvos += [id_atualizado_e_excluido] * VEZES_ID_ATUALIZADO_E_EXCLUIDO
    alvos += restantes[1:1 + N_UPDATE - len(alvos)]
    random.shuffle(alvos)

    misto = [sql_insert(fake) for _ in range(N_INSERT)] + [sql_update(i, fake) for i in alvos]
    random.shuffle(misto)
    random.shuffle(excluir)
    deletes = [sql_delete(i) for i in excluir]

    info = {"id_varias_atualizacoes": id_varias_atualizacoes,
            "id_atualizado_e_excluido": id_atualizado_e_excluido}
    return misto + deletes, info


def salvar(comandos, info, caminho):
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", encoding="utf-8") as f:
        f.write("-- Etapa 5: operacoes para testar o pipeline CDC (geradas com Faker por gerar_operacoes.py)\n")
        f.write(f"-- {N_INSERT} INSERT, {N_UPDATE} UPDATE, {N_DELETE} DELETE\n")
        f.write(f"-- id atualizado varias vezes ({VEZES_ID_VARIAS_ATUALIZACOES}x): {info['id_varias_atualizacoes']}\n")
        f.write(f"-- id atualizado ({VEZES_ID_ATUALIZADO_E_EXCLUIDO}x) e depois excluido: {info['id_atualizado_e_excluido']}\n")
        f.write("-- Cada comando e uma transacao propria (autocommit), gerando um evento por comando no Debezium.\n\n")
        for c in comandos:
            f.write(c + "\n")
    print(f"[OPS] {len(comandos)} comandos salvos em {caminho}")


def ler_ids():
    import psycopg2
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM public.clientes_lake ORDER BY id")
        return [r[0] for r in cur.fetchall()]


def executar(comandos):
    import psycopg2
    conn = psycopg2.connect(**PG)
    conn.autocommit = True
    with conn.cursor() as cur:
        for i, c in enumerate(comandos, 1):
            cur.execute(c)
            if i % 50 == 0 or i == len(comandos):
                print(f"[OPS] {i}/{len(comandos)} executados")
    conn.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--executar", action="store_true", help="executa os comandos no Postgres")
    ap.add_argument("--sem-banco", action="store_true", help="nao conecta; assume ids 1..1000")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--saida", default="sql/03_operacoes.sql")
    args = ap.parse_args()
    if args.executar and args.sem_banco:
        raise SystemExit("--executar e --sem-banco nao combinam.")

    Faker.seed(args.seed)
    random.seed(args.seed)
    fake = Faker("pt_BR")

    ids = list(range(1, 1001)) if args.sem_banco else ler_ids()
    comandos, info = planejar(ids, fake)
    salvar(comandos, info, args.saida)
    if args.executar:
        executar(comandos)
        print("[OPS] pronto. Aguarde ~30 s (janela do Flink) e rode: python silver_clientes.py")


if __name__ == "__main__":
    main()
