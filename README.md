# Projeto PySpark POO

Pipeline em PySpark para gerar um relatorio corporativo com pedidos de 2025 cujo pagamento foi recusado (`STATUS = false`) e classificados como legitimos pela analise de fraude (`AVALIACAO_FRAUDE.FRAUDE = false`).

## Estrutura

```text
.
├── config/
├── data/
├── src/
└── tests/
```

## Requisitos

- Python 3.10+
- Java 11+ com `JAVA_HOME` configurado
- Dependencias em `requirements.txt`

## Instalacao

```bash
pip install -r requirements.txt
```

## Execucao

```bash
python src/main.py
```

## Testes

```bash
pytest
pytest --cov=src --cov-report=term-missing
```

## Saida

O resultado sera salvo em `data/output/relatorio_pagamentos_recusados` em formato Parquet.
