# Pipeline CDC para Data Lake (Bronze e Silver)

Disciplina **Big Data** — ATITUS Educação — Prof. Me. Fahad Kalil

## Integrantes

- Igor Gonzatto 1139324

## O que o projeto faz

Captura as alterações da tabela `public.clientes_lake` do PostgreSQL com **Debezium**, publica os eventos no **Kafka**, grava-os com um job **PyFlink** em arquivos **Parquet (snappy)** na camada **bronze** de um data lake no **Alarik** (S3) e, por fim, um script Python reconstrói o estado atual da tabela na camada **silver**.

```
PostgreSQL ──► Debezium (Kafka Connect) ──► Kafka ──► PyFlink (g1_pipeline.py) ──► Alarik: bronze/
 clientes_lake        pgoutput            postgres_cdc.public.clientes_lake    Parquet snappy, janela 30 s
                                                                                       │
                                                       silver_clientes.py (no seu PC) ◄─┘
                                                                  │
                                                                  ▼
                                                           Alarik: silver/
```

## Estrutura do repositório

```
├── README.md
├── requirements.txt
├── g1_pipeline.py          job PyFlink: Kafka → bronze
├── gerar_dados.py          carga inicial (Faker): 1000 linhas
├── silver_clientes.py      bronze → silver + validação contra o PostgreSQL
├── sql/
│   ├── 01_tabela.sql
│   ├── 02_replicacao.sql
│   └── 03_operacoes.sql
├── debezium/
│   └── connector.json
└── outputs/                evidências opcionais
```

O arquivo auxiliar `gerar_operacoes.py` gera e, opcionalmente, executa as operações da Etapa 5.

## Como executar

### 0. Pré-requisitos

1. Subir **primeiro** o repositório principal ([bigdata_docker](https://github.com/fahadkalil/bigdata_docker)) e **depois** o do Alarik ([bigdata_datalake_docker](https://github.com/fahadkalil/bigdata_datalake_docker)).
2. No Alarik Web Console (http://localhost:3000, usuário `alarik` / senha `alarik`): criar o bucket `datalake` e gerar a **Access Key / Secret Key**.
3. Instalar as dependências locais: `pip install -r requirements.txt`
4. Definir as chaves como **variáveis de ambiente** (elas não ficam no código nem no repositório):

   PowerShell:

   ```powershell
   $env:S3_ACCESS_KEY = "admin"
   $env:S3_SECRET_KEY = "admin123"
   ```

   Linux/macOS:

   ```bash
   export S3_ACCESS_KEY="admin"
   export S3_SECRET_KEY="admin"
   ```

### 1. Tabela e replicação (Etapas 1 e 2)

Pelo pgAdmin (http://localhost:8084) ou pelo `psql` do container:

```bash
# Linux/macOS
docker exec -i postgres psql -U admin -d bigdata < sql/01_tabela.sql
docker exec -i postgres psql -U admin -d bigdata < sql/02_replicacao.sql
```

```powershell
# PowerShell
Get-Content sql/01_tabela.sql -Raw | docker exec -i postgres psql -U admin -d bigdata
Get-Content sql/02_replicacao.sql -Raw | docker exec -i postgres psql -U admin -d bigdata
```

### 2. Carga inicial (Etapa 1)

```bash
python gerar_dados.py
```

Insere 1000 linhas e salva o SQL da carga em `outputs/carga_inicial.sql`. Faça a carga **antes** de criar o conector: com `snapshot.mode = initial`, essas linhas chegam ao Kafka como eventos `r`.

### 3. Conector Debezium (Etapa 2)

No KafBat UI (http://localhost:8085) → Kafka Connect → criar conector, usando as propriedades de `debezium/connector.json` (a chave `config`; o nome é `clientes-lake-connector`). O tópico resultante é `postgres_cdc.public.clientes_lake`.

### 4. Job PyFlink — camada bronze (Etapa 3)

O container do Flink não tem a pasta do projeto montada, então o arquivo é copiado para dentro dele:

```bash
docker exec -it flink-jobmanager pip install boto3
docker exec -it flink-taskmanager pip install boto3
docker cp g1_pipeline.py flink-jobmanager:/opt/flink/g1_pipeline.py
```

Submeter o job passando as chaves por variável de ambiente (`-d` deixa o terminal livre):

```bash
# Linux/macOS
docker exec -it -e S3_ACCESS_KEY="admin" -e S3_SECRET_KEY="admin123" \
  flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py
```

```powershell
# PowerShell
docker exec -it -e "S3_ACCESS_KEY=admin" -e "S3_SECRET_KEY=admin123" `
  flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py
```

Conferir no Flink Dashboard (http://localhost:8081) que o job está `RUNNING`. Em ~30 s aparecem os arquivos em `bronze/cdc/clientes_lake/dt=AAAA-MM-DD/` no Alarik Web Console.

### 5. Operações de teste (Etapa 5)

Com a carga inicial de 1000 clientes concluída e o job em `RUNNING`, gere o SQL sem alterar o banco:

```bash
python gerar_operacoes.py --sem-banco
```

Isso gera `sql/03_operacoes.sql` com 60 INSERT, 120 UPDATE e 30 DELETE, assumindo IDs de 1 a 1000. Para gerar usando os IDs que existem atualmente no PostgreSQL, rode `python gerar_operacoes.py` sem argumentos; esse modo consulta a tabela, mas não executa as operações.

Para gerar o arquivo com os IDs atuais e executar as operações, use:

```bash
python gerar_operacoes.py --executar
```

Esse comando altera o PostgreSQL. Não execute também o arquivo SQL depois, pois as mesmas operações seriam aplicadas novamente. Para rodar o arquivo manualmente no `psql`/pgAdmin, gere-o antes para o mesmo estado do banco em que será aplicado.

### 6. Silver e validação (Etapa 4)

Aguarde mais de 30 s depois da última alteração (janela do Flink) e rode:

```bash
python silver_clientes.py
```

O script grava `silver/clientes_lake/dt=<data de execução>/clientes.parquet` e compara `COUNT(*)` e `SUM(total_gasto)` da silver com os do PostgreSQL. Rode uma vez após a carga (antes da Etapa 5) e outra depois das operações, e confira nas duas que a validação dá `OK`. A consulta equivalente no PostgreSQL:

```sql
SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;
```

## Explicação sobre os dados

**Tabela de origem.** `public.clientes_lake` (id, nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra), populada com 1000 linhas da biblioteca Faker (`pt_BR`, semente fixa para reprodutibilidade).

**Coerência.** `dt_ultima_compra` nunca é anterior a `dt_cadastro` (o Faker sorteia a data da última compra a partir do cadastro). Clientes com `qtd_compra = 0` têm `total_gasto = 0` e `dt_ultima_compra` nula. Nas operações da Etapa 5, cada UPDATE registra uma compra (`qtd_compra + 1`, `total_gasto + valor`) e usa `GREATEST(...)` para a data da última compra nunca regredir nem ficar antes do cadastro.

**Envelope do Debezium.** O Kafka Connect do ambiente usa JSON sem schema: `{"before", "after", "source": {"lsn", ...}, "op": "c|u|d|r", "ts_ms"}`. Eventos `r` vêm do snapshot inicial; em eventos `d`, `after` é nulo e o `id` é lido de `before`. O conector usa `decimal.handling.mode = string` (senão o NUMERIC chega em base64) e `tombstones.on.delete = false` (sem mensagem nula após o DELETE).

**Conversões (feitas no job do Flink).** O Debezium envia DATE como dias desde 1970-01-01 e TIMESTAMP como microssegundos desde a época; o `parse_event` do `g1_pipeline.py` converte os dois para data e timestamp reais antes de gravar o Parquet.

**Camada bronze.** Cada evento vira uma linha: `op`, `lsn` (de `source.lsn`), `ts_ms`, `id`, `nome_completo`, `dt_cadastro` (date), `dt_ultima_compra` (timestamp), `total_gasto` (decimal 15,2), `qtd_compra`. Em eventos `d`, só `op`, `lsn`, `ts_ms` e `id` são preenchidos. Os eventos são agrupados por `key_by(dt)` em janelas de 30 s e cada janela grava um arquivo Parquet snappy em `bronze/cdc/clientes_lake/dt=AAAA-MM-DD/eventos-<epoch_ms>.parquet`. O `dt` é a data do evento (`ts_ms`) no fuso `America/Sao_Paulo`; um lote com datas diferentes gera um arquivo por partição.

**Camada silver.** O `silver_clientes.py` lê todos os arquivos da bronze (com paginação do `list_objects_v2`), ordena por `lsn`, mantém só o último evento de cada `id` e descarta os ids cujo último evento é `d`. O resultado, só com as 6 colunas da tabela, vai para `silver/clientes_lake/dt=<data de execução>/clientes.parquet`.

**Validação.** A contagem de linhas e a soma de `total_gasto` da silver devem ser iguais às de `SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;`. O próprio script faz a comparação e imprime `OK` ou `DIVERGENTE`.

## Credenciais

As chaves do Alarik são lidas das variáveis de ambiente `admin` e `admin123`; não há chaves no código nem no repositório. Os acessos ao PostgreSQL (`admin`/`admin`, usuário `debezium`) são os de laboratório do ambiente Docker local.
