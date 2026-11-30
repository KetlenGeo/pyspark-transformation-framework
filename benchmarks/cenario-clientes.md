# Histórico sintético de clientes

A base possui 11 colunas, com identificadores, datas, categorias, textos, decimais e atributos nulos. Cada cliente tem dez eventos-base e três estados consecutivos. O cliente zero concentra eventos extras de mesma vigência, com identidade distinta, simulando desbalanceamento. O lote incremental inclui eventos atrasados e reenvios idênticos. Todos os valores são fictícios.

O teste funcional verifica reprocessamento idempotente, estado atual, três versões históricas por cliente, datas de vigência, comparação null-safe e evolução aditiva de esquema.

O benchmark usa o log integrado em cache, fora da medição, compara duas estratégias de deduplicação de resultado equivalente e mede SCD2 separadamente. A reconstrução SCD2 inclui as validações internas; não representa a mesma operação que deduplicação. A agregação de contagem e checksum força avaliação dos atributos. O aquecimento, três repetições e ordem alternada reduzem efeitos de primeira execução. Não mede persistência externa, volume de shuffle ou memória diretamente.

```bash
python benchmark_realistic.py --sizes 10000 100000 1000000 --repeats 3
```

Os volumes indicam eventos-base; o total integrado inclui eventos adicionais de desbalanceamento. Os resultados serão documentados após execução confirmada.
