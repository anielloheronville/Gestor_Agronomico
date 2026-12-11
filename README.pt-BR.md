# Gestor Agronômico: Dashboard de Análise para Gestão Agrícola

[English](README.md) | **Português**

Protótipo em Dash, com dez páginas, que combina um banco de operações agrícolas (talhões, safras, atividades de campo, análises de solo, contratos de venda) com dados de mercado, clima e ENOS.

> **Status:** protótipo de 2025; as ideias daqui continuam em um sistema mais novo e privado de decisão de plantio.

## Visão geral

Construído em setembro de 2025 para explorar como seria um dashboard de decisão no nível da fazenda. O app conecta:

- registros operacionais (atividades, máquinas, operadores, custos)
- resultados agronômicos (produtividade, química do solo)
- dados comerciais (contratos de venda vs. preços de mercado)
- contexto externo (clima horário, fase do ENOS, previsão do tempo em tempo real)

Todos os registros de gestão são **sintéticos** e os preços de mercado são **simulados** (veja [Dados](#dados)). Leia o app como uma demonstração de interface e de engenharia de dados, não como evidência agronômica. A interface está em português.

## Páginas

| Rota | Página | O que mostra |
|---|---|---|
| `/` | Painel principal | Seis cards de KPI com minigráficos: produtividade, lucro, risco e mercado, solo, operações, clima |
| `/agricola` | Desempenho agrícola | Produtividade média por cultura e fazenda; tendência anual de produtividade |
| `/risco` | Risco e mercado | Série de preços de mercado com os contratos de venda sobrepostos (acima/abaixo do mercado, tamanho pelo volume); previsão de preços com Prophet; linha de custo médio por kg; receita realizada vs. receita potencial máxima |
| `/talhoes` | Comparação de talhões | Melhor e pior talhão por lucro médio/ha, com um modal de detalhes da safra mais recente |
| `/solo` | Solo vs. lucro | pH, P, K ou matéria orgânica vs. lucro/ha, com linhas de tendência MQO por cultura |
| `/operacional` | Eficiência operacional | Custo por máquina, produtividade por operador de colheita, alertas e tabela de anomalias de custo |
| `/clima` | Clima | Chuva e temperatura mensais de um ano escolhido; totais anuais desde 2004 |
| `/enos` | Cenários ENOS | Produtividade por cultura e fase do ENOS no plantio |
| `/ia` | Chatbot do tempo | Assistente por palavras-chave sobre a previsão de 5 dias do OpenWeather ("amanhã", "próximos dias", cidade opcional). Não é um LLM |
| `/ia-predicao` | Simulador de produtividade com IA | Controles deslizantes alimentam um modelo RandomForest; a previsão aparece contra o histograma de produtividade da cultura, com a importância das variáveis |

Os filtros compartilhados cobrem ano-safra, season (A = plantios de janeiro a junho, safrinha; B = julho a dezembro, verão), fazenda e cultura.

## Stack

Python · Dash 3 · Dash Bootstrap Components (tema DARKLY) · Plotly · pandas · NumPy · SQLAlchemy + SQLite · scikit-learn · Prophet · statsmodels · requests (OpenWeather, Open-Meteo) · alpha_vantage

## Estrutura do projeto

```
Gestor_Agronomico/
├── dashboard.py                    # o app Dash (todas as páginas e callbacks)
├── models.py, database.py          # modelos SQLAlchemy e engine SQLite (gestao_agricola.db)
├── operations.py, reports.py       # funções auxiliares do ORM e um relatório de produtividade no console
├── main.py                         # demonstração das funções do ORM no console
├── populate_data.py                # gera o banco sintético
├── update_yields.py                # reescala as produtividades do banco para médias-alvo
├── atualizar_precos.py             # preços simulados x câmbio USD/BRL real -> precos_mercado
├── export_data.py, export_precos.py   # tabelas do banco -> db_*.csv
├── get_oni_data.py                 # Niño-3.4 da NOAA CPC -> oni_data.csv
├── update_climate_data.py          # download do arquivo horário do Open-Meteo
├── machine_learning_produtividade.py  # monta ml_dataset_produtividade.csv
├── ajustar_medias.py               # reescala as produtividades do dataset para médias-alvo
├── train_and_save_model.py         # treina o RandomForest -> yield_prediction_model.joblib
├── gerar_previsao_precos.py        # previsão Prophet -> previsao_precos_mercado.csv + gráfico
├── assets/dark_theme.css           # estilo escuro para componentes Dash
└── *.csv, gestao_agricola.db, yield_prediction_model.joblib   # dados e modelo versionados
```

## Como executar

É necessário Python 3.11 ou posterior (o `numpy==2.3.2` congelado exige 3.11+; o bytecode versionado veio do Python 3.13).

```bash
git clone https://github.com/anielloheronville/Gestor_Agronomico.git
cd Gestor_Agronomico
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt    # congelamento completo do ambiente (261 pacotes, arquivo UTF-16)
python dashboard.py                # http://127.0.0.1:8050
```

O congelamento inclui muitos pacotes que o app não usa. Para montar um ambiente mais leve, instale só as bibliotecas que o `dashboard.py` importa (a lista vem dos imports e não foi testada como instalação isolada). Mantenha o scikit-learn na versão que gerou o modelo versionado:

```bash
pip install dash dash-bootstrap-components plotly pandas numpy SQLAlchemy python-dateutil requests statsmodels joblib scikit-learn==1.7.0
```

O banco SQLite, os CSVs e o modelo versionados são carregados na inicialização, então não é preciso preparar dados.

**Configuração:**

- `OPENWEATHER_API_KEY` é usada pelo chatbot do tempo.
- `ALPHA_VANTAGE_API_KEY` é usada pelo `atualizar_precos.py`.

Neste protótipo, as duas são constantes de módulo em `dashboard.py` e `atualizar_precos.py`. Lê-las de variáveis de ambiente está na lista de próximos passos.

**Recriando os dados.** Rode os scripts nesta ordem de dependência. Atenção: o `populate_data.py` apaga o banco.

1. `populate_data.py`, depois `update_yields.py`
2. `atualizar_precos.py`
3. `export_data.py` e `export_precos.py`
4. `get_oni_data.py`
5. `machine_learning_produtividade.py`, depois `ajustar_medias.py`
6. `train_and_save_model.py`
7. `gerar_previsao_precos.py`

## Dados

| Conjunto | Origem | Natureza |
|---|---|---|
| Fazendas, talhões, safras, atividades, custos, análises de solo, contratos (`gestao_agricola.db`, `db_*.csv`) | `populate_data.py` | **Sintético.** Sorteios aleatórios. As produtividades são uniformes por cultura e depois reescaladas para médias-alvo (soja 3.970; milho 5.550; algodão 1.800 kg/ha) |
| Preços de mercado de soja e milho (`precos_mercado`) | `atualizar_precos.py` | **Simulado.** Um passeio aleatório multiplicado pelo câmbio diário real USD/BRL da Alpha Vantage (o plano gratuito não tem séries de commodities) |
| Previsão de preços (`previsao_precos_mercado.csv`) | `gerar_previsao_precos.py` | Prophet ajustado aos preços simulados |
| Chuva e temperatura horárias (`Dados_Climaticos_INMET.csv`) | Arquivo histórico do Open-Meteo, Sinop (MT), jan/2004 a set/2025, horário local | Real, mas em grade (baseado em reanálise). **Apesar do nome do arquivo, não são dados de estação do INMET.** Os valores horários coincidem com o arquivo do Open-Meteo |
| Dados horários em formato de estação (`Dados_Climaticos_Preenchidos.csv`) | Arquivo no formato INMET, dez/2002 a abr/2025, com falhas preenchidas, com radiação, umidade e vento | Dados reais em formato de estação, com lacunas (sem 2021). Nenhum script deste repositório lê este arquivo |
| Fase do ENOS (`oni_data.csv`) | Anomalia mensal do Niño-3.4 sem tendência, da NOAA CPC, 2000 a 2025 | Real. Classificada como El Niño em ≥ +0,5 e La Niña em ≤ −0,5 |
| Previsão do tempo | APIs de previsão de 5 dias e de geocodificação do OpenWeather | Real, consultada sob demanda, não armazenada |

O banco versionado contém:

- 3 fazendas (GO, MT, BA) com 80 talhões de 18–22 ha
- 1.280 safras (2017–2025)
- 6.400 atividades, 320 análises de solo e 1.280 contratos
- 4.530 preços diários

Os dados do Open-Meteo têm licença CC BY 4.0. Os dados da NOAA são obra do governo dos EUA. Os dados da Alpha Vantage e do OpenWeather seguem os termos de uso de cada provedor.

![Previsão Prophet sobre a série simulada de preços da soja](previsao_soja_plot.png)

*Previsão Prophet (`gerar_previsao_precos.py`) ajustada à série **simulada** de preços da soja.*

## Metodologia

- **Lucro por ha.** Receita realizada (quantidade do contrato × preço ÷ área) menos a soma dos custos das atividades. Safras sem contrato usam preços de referência fixos (soja R$ 1,10/kg, milho R$ 0,85/kg, algodão R$ 8,50/kg).
- **Junções.** Cada safra é ligada à análise de solo mais recente antes do plantio (merge as-of) e à fase do ENOS do seu mês de plantio.
- **Anomalias de custo.** Para cada tipo de atividade, o app sinaliza custos acima da média + 2 DP de todo o histórico daquela atividade (exige ao menos 5 registros).
- **KPIs de mercado.** A "receita potencial máxima" é a produção × o maior preço de mercado observado para a cultura. O custo de oportunidade é esse valor menos a receita realizada.
- **Previsão de preços.** Prophet por cultura, com sazonalidade anual, horizonte de 182 dias e intervalo de 80%.
- **Modelo de produtividade.** Um pipeline do scikit-learn: cultura e fase do ENOS com one-hot encoding, mais nove variáveis numéricas, alimentando um `RandomForestRegressor(n_estimators=100)`.
  - As variáveis numéricas são área, pH, P, K, matéria orgânica, chuva no ciclo, temperatura média, temperatura máxima e dias de calor (horas acima de 32 °C ÷ 24), todas medidas do plantio até a colheita real.
  - O modelo é treinado com todas as 1.280 linhas, sem conjunto de validação.
  - Na página do simulador, as variáveis de temperatura ficam fixas nas médias do dataset.

### Avaliação do modelo (reproduzida a partir de `ml_dataset_produtividade.csv`)

| Configuração | R² | MAE (kg/ha) |
|---|---|---|
| RandomForest, dentro da amostra (como entregue) | 0,98 | n/d |
| RandomForest, validação cruzada de 5 dobras | ≈ 0,85 | ≈ 440 |
| Linha de base que prevê a média de cada cultura, validação cruzada de 5 dobras | ≈ 0,87 | ≈ 415 |
| RandomForest dentro de cada cultura, validação cruzada de 5 dobras | ≈ −0,11 a −0,16 | n/d |

As produtividades foram geradas ao acaso para cada cultura, então solo, clima e ENOS não carregam sinal algum para o modelo aprender. O modelo recupera as médias das culturas: os indicadores de cultura respondem por ≈ 87% da importância por impureza. Fora da amostra, ele não supera a linha de base pela média da cultura. Trate a página do simulador como uma demonstração de interface.

## Limitações conhecidas

Cada item indica o que seria preciso para corrigi-lo.

- **Dados de gestão sintéticos.** Padrões entre solo, ENOS, operadores ou talhões são ruído aleatório. Correção: registros reais de campo, ou um gerador com efeitos explícitos e documentados.
- **Informação futura nas variáveis de clima.** As variáveis usam o clima até a colheita real, que não é conhecido no plantio. Correção: montar variáveis apenas com informação disponível no momento da decisão (dados pré-safra, previsões ou cenários climatológicos) e validar com divisões temporais.
- **Uma única série climática para todas as fazendas.** Os dados de Sinop (MT) são aplicados a fazendas em GO, MT e BA, e a interface os rotula como INMET. Correção: uma série por localização de fazenda e rótulos de origem corretos.
- **Índice ENOS.** O app classifica meses isolados da anomalia do Niño-3.4 sem tendência, e não o ONI oficial (média móvel de 3 meses com regra de persistência). Correção: usar a tabela ONI da CPC.
- **Dados de mercado.** Os preços são simulados, e os preços dos contratos são gerados de forma independente em torno de preços de referência fixos, abaixo da faixa do mercado simulado, então o KPI de custo de oportunidade não tem significado. Não há série de preços de algodão. Correção: séries de preços reais e contratos precificados a partir delas.
- **Bugs conhecidos:**
  - O modal de detalhes do talhão gera um `TypeError` ao calcular a chuva no ciclo, porque filtra pelo índice inteiro em vez de `DATETIME`.
  - Escolher "Todas" nos filtros de Season, Fazenda ou Cultura esvazia os gráficos, porque os callbacks testam `"todos"`.
  - O `main.py` chama `operations.sugerir_rotacao`, que não existe.
  - O callback do modal interpreta o ID do componente com `eval()`. Correção: usar `dash.ctx.triggered_id`.
- **Configuração e empacotamento:**
  - As chaves de API são constantes de módulo. Correção: lê-las de variáveis de ambiente.
  - O `requirements.txt` é um congelamento UTF-16 de um ambiente inteiro. Correção: um arquivo UTF-8 mínimo.
  - `Procfile` e `.gitignore` estão vazios. Correção: por exemplo, `web: gunicorn dashboard:server`, e ignorar `__pycache__` e arquivos gerados.
  - Há artefatos gerados versionados: o banco SQLite, o modelo de 11,7 MB, `__pycache__` e um CSV de clima de 30 MB que nada lê. Correção: regenerá-los ou movê-los para Git LFS ou para assets de release.

## Próximos passos

- Mover os segredos para variáveis de ambiente, enxugar o `requirements.txt` e corrigir `Procfile` e `.gitignore`.
- Corrigir os bugs acima e criar testes para o pipeline de dados e os callbacks.
- Substituir os dados sintéticos, usar variáveis disponíveis no momento da decisão e reportar métricas de validação cruzada contra linhas de base.
