# Brasileirão Lakehouse

Pipeline de dados local, de custo zero, que transforma os dados históricos do
Campeonato Brasileiro Série A (2003–2024) em tabelas analíticas e um dashboard,
seguindo a arquitetura medalhão (Bronze → Silver → Gold).

Projeto de portfólio construído para praticar PySpark, Delta Lake, dbt,
orquestração com Airflow e visualização com Metabase — tudo rodando localmente
via Docker Compose, sem nenhum serviço pago.

## Arquitetura

```
Fonte (CSV no GitHub)
        │  download HTTP + checksum + manifesto
        ▼
┌──────────────┐   PySpark    ┌──────────────┐   JDBC    ┌──────────────┐
│    Bronze    │ ───────────▶ │    Silver    │ ────────▶ │   Postgres   │
│ Garage (S3)  │              │ Delta Lake   │           │ silver/gold  │
│ CSVs crus +  │              │ tipado e     │           │     dbt      │
│  manifesto   │              │  validado    │           └──────┬───────┘
└──────────────┘              └──────────────┘                  │
        ▲                                                       ▼
        └──────────── Airflow + Cosmos (orquestração)     Metabase
                                                          (dashboard)
```

| Camada | Tecnologia | Papel |
| --- | --- | --- |
| Bronze | Garage (S3 compatível) | CSVs crus, snapshots por data de ingestão, manifesto com hashes |
| Silver | PySpark 3.5.9 + Delta Lake 3.3.3 | Limpeza, tipagem, normalização e validação; tabelas Delta particionadas por temporada |
| Gold | Postgres 16 + dbt 1.12 | Modelos analíticos (classificação, desempenho, artilharia, disciplina) com testes de dados |
| Orquestração | Airflow 3.4.1 + Astronomer Cosmos 1.16 | DAG única Bronze → Silver → Postgres → Gold; cada modelo/teste dbt vira uma task |
| Visualização | Metabase 0.64 (LTS) | Dashboard com filtro de temporada sobre os marts Gold |

## Dados

Fonte: [adaoduque/Brasileirao_Dataset](https://github.com/adaoduque/Brasileirao_Dataset)
— quatro CSVs (partidas, estatísticas, gols e cartões), Série A de 2003 a 2024,
fixados num commit específico para reprodutibilidade. O repositório de origem
não declara licença; o uso aqui é de estudo/portfólio, com crédito à fonte.

Volumes da ingestão atual:

| Tabela | Linhas |
| --- | ---: |
| partidas | 8.785 |
| estatísticas | 17.570 |
| gols | 9.861 |
| cartões | 20.953 |

## Decisões de projeto

- **Snapshot Bronze só quando o conteúdo muda.** A ingestão compara os hashes
  dos arquivos com o manifesto anterior: se nada mudou, nenhum snapshot novo é
  gravado (sem duplicar dado idêntico a cada execução) e o snapshot existente
  nunca é sobrescrito, preservando auditoria e reprocessamento.
- **Quem consome resolve o snapshot vigente.** O `build_silver.py` lê
  `bronze/_manifests/latest.json` para descobrir qual snapshot processar, em
  vez de derivar a partição da data lógica da DAG. Data de processamento e
  data do dado bruto são coisas diferentes — misturá-las quebra a pipeline no
  primeiro dia em que a fonte não muda.
- **"Não medido" ≠ "medido zero".** Temporadas antigas trazem estatísticas
  zeradas como placeholder. A Silver marca `estatisticas_disponiveis` em vez de
  tratar zero como medição real, e os marts expõem `jogos_com_estatisticas`
  para o dashboard não exibir média nula como se fosse zero.
- **Nulos disfarçados normalizados.** A fonte mistura vazio, `NULL` e `None`
  como texto para ausência de valor; a Silver converte todos para nulo de
  verdade antes de tipar. Percentuais viram pontos percentuais numéricos,
  `90+3` vira minuto base + acréscimo, e inconsistências como `Zagueira`
  são normalizadas.
- **Validação na Silver, testes no Gold.** Chaves nulas/duplicadas e registros
  órfãos são checados na construção da Silver; o dbt testa unicidade,
  não-nulidade, valores aceitos e relacionamentos entre os modelos.
- **Versões fixadas em tudo.** Imagens Docker e dependências Python/dbt são
  pinadas nas mesmas versões no ambiente local e no CI — testar outra versão
  não prova nada sobre o que roda na máquina.
- **Tudo local e sem custo.** Garage em vez de S3, Postgres em vez de
  warehouse em nuvem, Airflow standalone em vez de serviço gerenciado. As
  portas são publicadas só em `127.0.0.1`.

## Como executar

Pré-requisitos: Docker com Compose. Copie `.env.example` para `.env` e
preencha as credenciais locais (Garage e Postgres).

```bash
# 1. Infraestrutura base (Garage + Postgres)
docker compose up -d
```

Na primeira execução, crie o bucket e a chave de acesso no Garage:

```bash
docker compose exec garage /garage bucket create brasileirao-lakehouse
docker compose exec garage /garage key create brasileirao-key
docker compose exec garage /garage bucket allow \
  --read --write --owner brasileirao-lakehouse --key brasileirao-key
```

O comando `key create` imprime o ID e o segredo da chave: copie os dois
para `AWS_ACCESS_KEY_ID` e `AWS_SECRET_ACCESS_KEY` no `.env`.

```bash
# 2. Orquestração (Airflow em http://127.0.0.1:8080)
docker compose --profile airflow up -d airflow
```

Na primeira subida, fixe a senha do usuário `admin` (o Airflow gera uma
aleatória a cada recriação do container se ela não estiver gravada):

```bash
docker compose --profile airflow exec airflow sh -c \
  'printf "{\"admin\": \"SUA_SENHA\"}" > /home/airflow/simple_auth_manager_passwords.json'
docker compose --profile airflow restart airflow
```

Na UI do Airflow, dispare manualmente a DAG `brasileirao_lakehouse`. Ela roda,
em ordem: ingestão Bronze → Silver (Spark em container próprio) → carga da
Silver no Postgres → modelos e testes dbt via Cosmos.

Antes do Metabase, crie o banco de aplicação dele:

```bash
docker compose exec postgres sh -c \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "create database metabase_app;"'
```

```bash
# 3. Dashboard (Metabase em http://127.0.0.1:3000)
docker compose --profile metabase up -d metabase
```

O dashboard **Brasileirão Lakehouse** tem quatro cards controlados por um
filtro único de temporada: classificação, artilharia (top 10), posse de bola
média por clube e disciplina (top 10).

Conferência rápida de integridade após uma execução:

```sql
select (select count(*) from silver.partidas)     as partidas,
       (select count(*) from silver.estatisticas) as estatisticas,
       (select count(*) from silver.gols)         as gols,
       (select count(*) from silver.cartoes)      as cartoes;
-- esperado: 8785 / 17570 / 9861 / 20953
```

## CI

O workflow `.github/workflows/ci.yml` valida, sem subir a stack inteira:
sintaxe de todos os scripts Python (`compileall`), parse do projeto dbt
(modelos, fontes, testes e referências) e validade do Compose com
interpolação de variáveis a partir do `.env.example`. Os testes de dados em si
rodam dentro da DAG, como tasks do Cosmos.

## Limitações conhecidas

- **Posse de bola e precisão de passes só até 2023.** Na temporada 2024 a
  fonte registra `None` nesses campos — o dado não foi coletado. O card de
  posse fica vazio para 2024 de propósito: é a limitação da fonte aparecendo
  de forma honesta, não um erro da pipeline.
- **Classificação sem confronto direto.** A posição é calculada por pontos,
  vitórias, saldo de gols, gols pró e nome do clube. O critério oficial de
  confronto direto entre empatados não é aplicado, então a tabela é uma
  reconstrução analítica, não a classificação oficial em caso de empate
  completo nos critérios anteriores.
- **Airflow em modo standalone é só para estudo local.** Um único container,
  com o socket do Docker montado para disparar o container do Spark. Isso é
  aceitável numa máquina pessoal com portas em `127.0.0.1`, e inaceitável em
  produção sem isolamento adequado.
- **Recarga da Silver no Postgres usa truncate + insert.** Isso preserva as
  views de staging do dbt que dependem das tabelas; uma mudança de schema na
  Silver exige tratamento explícito em vez de acontecer silenciosamente.
- **Escopo de portfólio.** Sem SLA, sem monitoramento, sem dados em tempo
  real: a fonte é histórica e a execução é manual. O objetivo é demonstrar a
  cadeia completa Bronze → Silver → Gold → dashboard com qualidade de dados,
  não operar um produto.
