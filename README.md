# lakehouse-sismico-comp
pipeline medalhão de databricks 

## Deploy com Databricks Asset Bundles

O repo é um bundle (`databricks.yml`). O job `lakehouse_sismico` (em `resources/`) roda em serverless, com os notebooks em `notebooks/`:

```
bronze_usgs ──> silver_usgs ──┐
bronze_emsc ──────────> silver_emsc ──> gold
```

As duas Silver rodam em série porque fazem `MERGE` na mesma tabela.

```bash
databricks bundle validate -p lakehouse                     # confere a configuração
databricks bundle deploy   -p lakehouse                     # sobe o Job para o target dev
databricks bundle run lakehouse_sismico -p lakehouse        # roda com os padrões (ano=2025, extrair=sim)
databricks bundle run lakehouse_sismico -p lakehouse --params extrair=nao          # recarrega sem chamar as APIs
databricks bundle run lakehouse_sismico -p lakehouse --params ano=2024,extrair=sim # outro ano, sem novo deploy
```
