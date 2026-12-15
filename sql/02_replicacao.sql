-- 02_replicacao.sql - Etapa 2: Replication User e Publication para o Debezium (plugin pgoutput)
--
-- Pre-requisito: wal_level = logical (o Postgres do bigdata_docker ja sobe assim).
-- Conferir:  SHOW wal_level;
--
-- Se a aula de CDC usou outros nomes (usuario, senha, publication), ajuste aqui
-- e em debezium/connector.json para que os dois arquivos continuem coerentes.

-- Replication User (senha de laboratorio; o ambiente e local)
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'debezium') THEN
        CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO debezium;

GRANT SELECT ON public.clientes_lake TO debezium;

-- Publication somente da tabela monitorada
DROP PUBLICATION IF EXISTS dbz_publication;

CREATE PUBLICATION dbz_publication FOR TABLE public.clientes_lake;

-- Com a REPLICA IDENTITY padrao (chave primaria), o "before" de um DELETE traz o id,
-- que e tudo o que a bronze precisa nesse evento.

-- Conferencias:
--   SELECT * FROM pg_publication_tables WHERE pubname = 'dbz_publication';
--   SELECT slot_name, plugin, active FROM pg_replication_slots;  -- aparece depois de criar o conector