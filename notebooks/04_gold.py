# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold · da Silver para a primeira resposta
# MAGIC
# MAGIC **Lakehouse Sísmico · aula 3 de 4**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `sismos.silver.eventos` · as duas fontes |
# MAGIC | **Sai** | `sismos.gold.terremotos_por_mes`, `terremotos_por_magnitude` e `terremotos_por_regiao` · sempre **por fonte** |
# MAGIC | **Filtro** | só `tipo = 'earthquake'`: aqui a pergunta é sobre terremoto |
# MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é recalculada inteira a cada execução |
# MAGIC
# MAGIC A pergunta da resseguradora: **onde o chão treme, com que força, com que frequência, e quanto a primeira
# MAGIC estimativa erra.** Em aula sai a frequência. **Com que força** e **onde** são o desafio 3, num notebook só de SQL.
# MAGIC A quarta precisa do Change Data Feed acumulando revisões, e fica para a aula 4.
# MAGIC
# MAGIC Por que recalcular inteira, se na Bronze e na Silver a gente fez de tudo para não reprocessar? Porque a Gold é
# MAGIC **pequena** (dezenas de linhas) e **derivada**: tudo o que ela tem dá para refazer a partir da Silver. Na
# MAGIC Bronze, o `overwrite` jogaria fora o histórico. Aqui, não há o que perder. E o Delta guarda as versões anteriores
# MAGIC mesmo assim.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS sismos;
# MAGIC CREATE SCHEMA  IF NOT EXISTS sismos.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Com que frequência: terremotos por mês e por fonte
# MAGIC A `fonte` entra no `GROUP BY` e vira coluna da Gold. Somar USGS com EMSC daria um número sem sentido: o mesmo
# MAGIC terremoto grande está nos dois catálogos e seria contado duas vezes. A Gold mostra as duas visões lado a lado,
# MAGIC e quem lê escolhe.
# MAGIC
# MAGIC `count_if` conta as linhas em que a condição é verdadeira: dá várias contagens numa passada só.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_mes
# MAGIC COMMENT 'Terremotos de magnitude >= 2,5 por mês (UTC) e por fonte. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC SELECT CAST(date_trunc('MONTH', evento_em) AS DATE) AS mes,
# MAGIC        fonte,
# MAGIC        count(*)                                    AS terremotos,
# MAGIC        round(avg(magnitude), 2)                    AS magnitude_media,
# MAGIC        max(magnitude)                              AS magnitude_max,
# MAGIC        count_if(magnitude >= 5)                    AS m5_ou_mais
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY mes, fonte;
# MAGIC
# MAGIC SELECT * FROM sismos.gold.terremotos_por_mes ORDER BY mes, fonte;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · As duas fontes lado a lado
# MAGIC A Gold tem uma linha por mês e fonte, o formato certo para guardar. Para **ler**, um analista quer as fontes em
# MAGIC colunas. `FILTER (WHERE ...)` faz isso sem `PIVOT`: cada agregação olha só as linhas da sua fonte.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT mes,
# MAGIC        sum(terremotos) FILTER (WHERE fonte = 'usgs') AS usgs,
# MAGIC        sum(terremotos) FILTER (WHERE fonte = 'emsc') AS emsc,
# MAGIC        sum(m5_ou_mais) FILTER (WHERE fonte = 'usgs') AS usgs_m5,
# MAGIC        sum(m5_ou_mais) FILTER (WHERE fonte = 'emsc') AS emsc_m5
# MAGIC FROM sismos.gold.terremotos_por_mes
# MAGIC GROUP BY mes
# MAGIC ORDER BY mes

# COMMAND ----------

# MAGIC %md
# MAGIC Duas leituras:
# MAGIC - **No total**, o EMSC vê quase o triplo. Ele agrega as redes regionais da Europa e do Mediterrâneo, que
# MAGIC   registram muito terremoto pequeno que o USGS não cataloga fora dos EUA.
# MAGIC - **Na magnitude 5 ou mais**, os dois ficam perto. Terremoto grande, a rede global inteira vê.
# MAGIC
# MAGIC Quem conta terremoto pequeno mede onde tem sismógrafo, e não onde o chão treme. É o **viés de detecção**, e o
# MAGIC desafio 3 vai medir isso grau a grau.
# MAGIC
# MAGIC Julho tem o maior número de magnitude 5 ou mais nas duas fontes: são as réplicas de Kamchatka. Uma média anual
# MAGIC esconderia isso.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Com que força: terremotos por grau de magnitude (desafio 3)
# MAGIC Uma linha por **grau inteiro** de magnitude (`floor`: 4,9 conta no grau 4) e por fonte.
# MAGIC
# MAGIC O percentual é **dentro da fonte**: a janela `sum(count(*)) OVER (PARTITION BY fonte)` soma o total de cada
# MAGIC fonte, então cada fonte fecha 100%. Um percentual sobre o total geral misturaria os catálogos, e o EMSC, com
# MAGIC quase o triplo de linhas, esconderia o perfil do USGS.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
# MAGIC COMMENT 'Terremotos por grau inteiro de magnitude (floor) e por fonte, com o percentual dentro da fonte. Não some as fontes. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC SELECT fonte,
# MAGIC        CAST(floor(magnitude) AS INT)                                        AS grau,
# MAGIC        count(*)                                                             AS terremotos,
# MAGIC        round(100 * count(*) / sum(count(*)) OVER (PARTITION BY fonte), 2)   AS pct_da_fonte
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY fonte, CAST(floor(magnitude) AS INT)
# MAGIC ORDER BY fonte, grau;

# COMMAND ----------

# MAGIC %md
# MAGIC **Lendo a lei de Gutenberg-Richter.** Na sismologia, cada grau a menos tem cerca de **dez vezes** mais
# MAGIC terremotos. A coluna `fator_vs_grau_acima` divide um grau pelo seguinte (`lead` na mesma fonte). Onde o fator
# MAGIC fica perto de 10, o catálogo está completo naquela faixa. Onde ele cai, a rede está **deixando de ver** os
# MAGIC terremotos menores: é o viés de detecção, medido grau a grau.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT grau,
# MAGIC        sum(terremotos)   FILTER (WHERE fonte = 'usgs')  AS usgs,
# MAGIC        sum(pct_da_fonte) FILTER (WHERE fonte = 'usgs')  AS usgs_pct,
# MAGIC        sum(fator)        FILTER (WHERE fonte = 'usgs')  AS usgs_fator_vs_grau_acima,
# MAGIC        sum(terremotos)   FILTER (WHERE fonte = 'emsc')  AS emsc,
# MAGIC        sum(pct_da_fonte) FILTER (WHERE fonte = 'emsc')  AS emsc_pct,
# MAGIC        sum(fator)        FILTER (WHERE fonte = 'emsc')  AS emsc_fator_vs_grau_acima
# MAGIC FROM (SELECT *,
# MAGIC              round(terremotos / lead(terremotos) OVER (PARTITION BY fonte ORDER BY grau), 1) AS fator
# MAGIC       FROM sismos.gold.terremotos_por_magnitude)
# MAGIC GROUP BY grau
# MAGIC ORDER BY grau

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Onde: terremotos por região (desafio 3)
# MAGIC O campo `lugar` vem num formato diferente em cada fonte, e por isso a região é extraída com uma regra por fonte:
# MAGIC
# MAGIC | Fonte | Exemplo de `lugar` | Regra | Região |
# MAGIC |---|---|---|---|
# MAGIC | USGS | `140 km E of Petropavlovsk-Kamchatsky, Russia` | texto depois da última vírgula | `Russia` |
# MAGIC | USGS | `2025 Sand Point, Alaska Earthquake` | idem, sem o ano inicial e o sufixo ` Earthquake` | `Alaska` |
# MAGIC | USGS | `5 km NW of The Geysers, CA` | sigla de estado vira nome (`CA`, `MX`, `NV`, `OR`) | `California` |
# MAGIC | USGS | `south of the Fiji Islands` | sem vírgula: o texto inteiro | `south of the Fiji Islands` |
# MAGIC | EMSC | `TARAPACA, CHILE` | texto depois da última vírgula, com `initcap` | `Chile` |
# MAGIC | EMSC | `OFF EAST COAST OF KAMCHATKA` | sem vírgula: o texto inteiro, com `initcap` | `Off East Coast Of Kamchatka` |
# MAGIC
# MAGIC As siglas foram tiradas dos dados, e não de uma lista pronta: nos terremotos do USGS de 2025, só `CA`, `MX`,
# MAGIC `NV` e `OR` aparecem depois da última vírgula com até três letras.
# MAGIC
# MAGIC **A normalização é imperfeita de propósito.** As regiões Flinn-Engdahl do EMSC são geográficas (zonas
# MAGIC sísmicas), e não países, então as duas fontes **não casam linha a linha**. A comparação honesta é o ranking
# MAGIC de cada fonte, lado a lado, e não um `JOIN` por região.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
# MAGIC COMMENT 'Terremotos por região e por fonte. A região é extraída do lugar com uma regra por fonte (USGS: país ou estado; EMSC: região Flinn-Engdahl), e as fontes não casam linha a linha. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC WITH base AS (
# MAGIC   SELECT fonte, magnitude, profundidade_km,
# MAGIC          -- texto depois da última vírgula; sem vírgula, o texto inteiro
# MAGIC          trim(element_at(split(lugar, ','), -1)) AS trecho
# MAGIC   FROM sismos.silver.eventos
# MAGIC   WHERE tipo = 'earthquake'
# MAGIC ),
# MAGIC limpo AS (
# MAGIC   SELECT *,
# MAGIC          -- só o USGS tem "2025 ... Earthquake" nos eventos com nome
# MAGIC          regexp_replace(regexp_replace(trecho, ' Earthquake$', ''), '^[0-9]{4} ', '') AS trecho_limpo
# MAGIC   FROM base
# MAGIC ),
# MAGIC com_regiao AS (
# MAGIC   SELECT fonte, magnitude, profundidade_km,
# MAGIC          CASE
# MAGIC            WHEN fonte = 'emsc'         THEN initcap(trecho)
# MAGIC            WHEN trecho_limpo = 'CA'    THEN 'California'
# MAGIC            WHEN trecho_limpo = 'MX'    THEN 'Mexico'
# MAGIC            WHEN trecho_limpo = 'NV'    THEN 'Nevada'
# MAGIC            WHEN trecho_limpo = 'OR'    THEN 'Oregon'
# MAGIC            ELSE trecho_limpo
# MAGIC          END AS regiao
# MAGIC   FROM limpo
# MAGIC )
# MAGIC SELECT fonte,
# MAGIC        regiao,
# MAGIC        count(*)                        AS terremotos,
# MAGIC        count_if(magnitude >= 5)        AS m5_ou_mais,
# MAGIC        max(magnitude)                  AS magnitude_max,
# MAGIC        round(avg(profundidade_km), 1)  AS profundidade_media_km
# MAGIC FROM com_regiao
# MAGIC GROUP BY fonte, regiao
# MAGIC ORDER BY fonte, m5_ou_mais DESC, terremotos DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC As 5 regiões com mais terremotos de magnitude 5 ou mais, em cada fonte. `row_number` numera dentro da fonte;
# MAGIC o desempate é pelo total de terremotos.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT fonte, posicao, regiao, m5_ou_mais, terremotos, magnitude_max, profundidade_media_km
# MAGIC FROM (SELECT *,
# MAGIC              row_number() OVER (PARTITION BY fonte ORDER BY m5_ou_mais DESC, terremotos DESC) AS posicao
# MAGIC       FROM sismos.gold.terremotos_por_regiao)
# MAGIC WHERE posicao <= 5
# MAGIC ORDER BY fonte, posicao

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Conferências
# MAGIC As três Gold têm que somar, por fonte, o mesmo que a Silver filtrada. Se uma consulta perder linha no caminho
# MAGIC (um `JOIN` errado, um filtro a mais, uma magnitude nula fora do `floor`), a soma denuncia.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH silver AS (SELECT fonte, count(*) AS n FROM sismos.silver.eventos WHERE tipo = 'earthquake' GROUP BY fonte),
# MAGIC      mes    AS (SELECT fonte, sum(terremotos) AS n FROM sismos.gold.terremotos_por_mes       GROUP BY fonte),
# MAGIC      mag    AS (SELECT fonte, sum(terremotos) AS n FROM sismos.gold.terremotos_por_magnitude GROUP BY fonte),
# MAGIC      reg    AS (SELECT fonte, sum(terremotos) AS n FROM sismos.gold.terremotos_por_regiao    GROUP BY fonte)
# MAGIC SELECT s.fonte,
# MAGIC        s.n   AS na_silver,
# MAGIC        mes.n AS por_mes,
# MAGIC        mag.n AS por_magnitude,
# MAGIC        reg.n AS por_regiao,
# MAGIC        s.n = mes.n AND s.n = mag.n AND s.n = reg.n AS bate
# MAGIC FROM silver s
# MAGIC JOIN mes USING (fonte)
# MAGIC JOIN mag USING (fonte)
# MAGIC JOIN reg USING (fonte)
# MAGIC ORDER BY s.fonte

# COMMAND ----------

# MAGIC %md
# MAGIC Rode o notebook de novo: a tabela é recriada e os números não mudam. `DESCRIBE HISTORY` mostra uma versão
# MAGIC `CREATE OR REPLACE TABLE AS SELECT` por execução.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY sismos.gold.terremotos_por_mes