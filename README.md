# PySpark Transformation Framework

Componentes demonstrativos de transformação de dados com funções nativas do Spark. Todos os exemplos são fictícios. Implementação independente.

## Arquitetura

```mermaid
flowchart LR
 A[Eventos fictícios] --> B[Validação e normalização]
 B --> C[Integração do log imutável]
 C --> D[Deduplicação determinística]
 C --> E[SCD tipo 2]
 D --> F[SCD tipo 1]
 E --> G[Histórico de vigência]
```

## Contratos e decisões técnicas

- `latest`: seleciona uma linha por chave de negócio com ordenação lexicográfica decrescente; chaves e cursor não nulos e cursor único por chave.
- `latest_aggregate`: alternativa com `max_by` e structs.
- `union_additive`: evolução aditiva de colunas de primeiro nível. Colunas ausentes recebem null; mudanças de tipo são rejeitadas.
- `merge_events`: integra um log imutável, descartando reenvios idênticos e rejeitando conflitos de identidade. Requer schemas idênticos e tipos compatíveis com distinct.
- `scd1`: último estado por chave.
- `scd2`: intervalos semiabertos `[valid_from, valid_to)`. A maior identidade vence no mesmo instante. Estados consecutivos iguais são consolidados com comparação null-safe. Eventos atrasados são tratados por reconstrução do log completo, inclusive observações sem alteração.

As validações disparam ações Spark e podem ser desabilitadas nas estratégias de deduplicação quando o contrato já foi garantido a montante. O framework usa operações nativas, sem UDFs Python.

## Exemplo fictício

```python
from datetime import datetime
from pyspark.sql import SparkSession
from transformations import scd1, scd2

spark = SparkSession.builder.master('local[2]').getOrCreate()
events = spark.createDataFrame([
    (1, datetime(2025, 1, 1), 1, 'novo'),
    (1, datetime(2025, 1, 2), 2, 'ativo'),
], 'id long, effective_at timestamp, event_id long, status string')
scd1(events, ['id'], 'effective_at', 'event_id').show()
scd2(events, ['id'], 'effective_at', 'event_id', ['status']).show()
spark.stop()
```

## Validação e benchmark

Python 3.11, Java 17 e PySpark 4.0.1.

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
python benchmark.py --sizes 10000 100000 1000000 --partitions 4 16 --repeats 3
```

O benchmark compara duas estratégias de deduplicação em Spark local, com origem em cache, verificação de equivalência, aquecimento, alternância de ordem e medianas. A medição inclui a agregação final que força a avaliação dos campos, excluindo validação inicial e materialização da origem. AQE é desativado para comparar configurações fixas de shuffle. O estudo mede tempos em uma máquina, não desempenho de cluster.

## Escopo

Transformações de DataFrames e reconstrução de histórico a partir de eventos fictícios. A persistência e a orquestração são responsabilidades da aplicação consumidora.

## Resultados da validação

Seis testes funcionais aprovados e 36 medições concluídas no [GitHub Actions](https://github.com/KetlenGeo/pyspark-transformation-framework/actions/runs/46537493793), sobre o commit `0da115983c24d14efad948f412c07e3b1aeae2bc`.

Ambiente: Spark 4.0.1, Python 3.11.18, Linux, local[2], AQE desativado. Origem sintética em cache; três repetições por estratégia e configuração.

| Registros | Partições | row_number (s) | max_by (s) | Redução de tempo com row_number |
| ---: | ---: | ---: | ---: | ---: |
| 10000 | 4 | 0.131 | 0.139 | 5.9% |
| 10000 | 16 | 0.137 | 0.138 | 0.5% |
| 100000 | 4 | 0.107 | 0.124 | 14.1% |
| 100000 | 16 | 0.127 | 0.134 | 5.5% |
| 1000000 | 4 | 0.205 | 0.303 | 32.4% |
| 1000000 | 16 | 0.239 | 0.310 | 23.1% |

A estratégia de janela apresentou menor mediana nos seis cenários. Em um milhão de registros, quatro partições produziram a menor mediana para ambas as estratégias. A diferença depende da distribuição das chaves, volume, cache e recursos. A medição não inclui leitura externa, persistência final ou execução em cluster; não foram medidos volumes de shuffle ou memória diretamente.

[Amostras individuais e metadados](benchmarks/resultados.jsonl).

## Validação com histórico sintético de clientes

O [GitHub Actions](https://github.com/KetlenGeo/pyspark-transformation-framework/actions/runs/46540945257) aprovou oito testes funcionais e concluiu 63 medições (36 básicas e 27 ampliadas) no commit `10d4c5d77a5e40a4bcb24c7dd0a4fd02f9a9eb30`. O cenário inclui 11 colunas, eventos atrasados, reenvios, atributos nulos, evolução de schema e chaves desbalanceadas.

| Eventos integrados | row_number (s) | max_by (s) | SCD2 (s) | Versões históricas |
| ---: | ---: | ---: | ---: | ---: |
| 10990 | 0.251 | 0.313 | 0.907 | 3000 |
| 109990 | 0.250 | 0.309 | 0.974 | 30000 |
| 1099990 | 0.617 | 0.908 | 2.691 | 300000 |

No maior cenário, row_number reduziu o tempo mediano em 32.0% frente a max_by. As estratégias de deduplicação produziram resultados equivalentes; SCD2 é medido separadamente e inclui validação interna. O log integrado estava em cache, Spark local[2], AQE ativo e quatro partições de shuffle configuradas. Os tempos incluem a agregação de contagem e checksum, mas não a integração inicial ou persistência externa.

[Metodologia](benchmarks/cenario-clientes.md) · [Medições originais](benchmarks/realistic-results.jsonl).

## Revisão de qualidade de código

A revisão funcional com Ruff e cobertura de testes foi concluída no [GitHub Actions](https://github.com/KetlenGeo/pyspark-transformation-framework/actions/runs/46547227147). Cobertura de linhas observada na revisão: 87%. A cobertura não comprova ausência de defeitos. A validação automática executa testes e análise estática em alterações de código; verificações de segurança e benchmarks podem ser acionadas manualmente em Actions. Os resultados históricos permanecem associados aos commits e ambientes originais.
