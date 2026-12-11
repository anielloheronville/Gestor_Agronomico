# Gestor Agronômico: Farm Management Analytics Dashboard

**English** | [Português](README.pt-BR.md)

A ten-page Dash prototype that combines a farm-operations database (fields, seasons, field activities, soil tests, sales contracts) with market, climate and ENSO data.

> **Status:** 2025 prototype; the ideas here continue in a newer, private planting-decision system.

## Overview

Built in September 2025 to explore what a farm-level decision dashboard could look like. The app connects:

- operational records (activities, machines, operators, costs)
- agronomic results (yield, soil chemistry)
- commercial data (sales contracts vs. market prices)
- external context (hourly weather, ENSO phase, a live weather forecast)

All farm-management records are **synthetic**, and market prices are **simulated** (see [Data](#data)). Read the app as a UI and data-engineering demo, not as agronomic evidence. The user interface is in Portuguese.

## Pages

| Route | Page | What it shows |
|---|---|---|
| `/` | Main panel | Six KPI cards with mini charts: yield, profit, risk & market, soil, operations, climate |
| `/agricola` | Agricultural performance | Mean yield by crop and farm; yearly yield trend |
| `/risco` | Risk & market | Market price series with sales contracts overlaid (above/below market, sized by volume); Prophet price forecast; average cost-per-kg line; realized vs. maximum potential revenue |
| `/talhoes` | Field comparison | Best and worst fields by mean profit/ha, with a detail modal for the latest season |
| `/solo` | Soil vs. profit | pH, P, K or organic matter vs. profit/ha, with OLS trend lines per crop |
| `/operacional` | Operational efficiency | Cost by machine, yield by harvest operator, cost-anomaly alerts and table |
| `/clima` | Climate | Monthly rain and temperature for a chosen year; annual totals since 2004 |
| `/enos` | ENSO scenarios | Yield by crop and ENSO phase at planting |
| `/ia` | Weather chatbot | Keyword-based assistant over the OpenWeather 5-day forecast ("amanhã", "próximos dias", optional city). Not an LLM |
| `/ia-predicao` | AI yield simulator | Sliders feed a RandomForest model; the prediction is shown against the crop's yield histogram, with feature importances |

Shared filters cover crop year, season (A = plantings from January to June, "safrinha"; B = July to December, summer), farm and crop.

## Tech stack

Python · Dash 3 · Dash Bootstrap Components (DARKLY theme) · Plotly · pandas · NumPy · SQLAlchemy + SQLite · scikit-learn · Prophet · statsmodels · requests (OpenWeather, Open-Meteo) · alpha_vantage

## Project structure

```
Gestor_Agronomico/
├── dashboard.py                    # the Dash app (all pages and callbacks)
├── models.py, database.py          # SQLAlchemy models and SQLite engine (gestao_agricola.db)
├── operations.py, reports.py       # ORM helpers and a console productivity report
├── main.py                         # console demo of the ORM helpers
├── populate_data.py                # generates the synthetic database
├── update_yields.py                # rescales database yields to target means
├── atualizar_precos.py             # simulated prices x real USD/BRL -> precos_mercado
├── export_data.py, export_precos.py   # database tables -> db_*.csv
├── get_oni_data.py                 # NOAA CPC Niño-3.4 -> oni_data.csv
├── update_climate_data.py          # Open-Meteo hourly archive download
├── machine_learning_produtividade.py  # builds ml_dataset_produtividade.csv
├── ajustar_medias.py               # rescales dataset yields to target means
├── train_and_save_model.py         # trains the RandomForest -> yield_prediction_model.joblib
├── gerar_previsao_precos.py        # Prophet forecast -> previsao_precos_mercado.csv + plot
├── assets/dark_theme.css           # dark styling for Dash components
└── *.csv, gestao_agricola.db, yield_prediction_model.joblib   # committed data and model
```

## Getting started

Python 3.11 or later is required (the frozen `numpy==2.3.2` needs 3.11+; the committed bytecode came from Python 3.13).

```bash
git clone https://github.com/anielloheronville/Gestor_Agronomico.git
cd Gestor_Agronomico
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt    # full environment freeze (261 packages, UTF-16 file)
python dashboard.py                # http://127.0.0.1:8050
```

The freeze includes many packages that the app doesn't use. To set up a lighter environment, install just the libraries `dashboard.py` imports (this list comes from the imports and hasn't been tested as a standalone install). Keep scikit-learn at the version that produced the committed model:

```bash
pip install dash dash-bootstrap-components plotly pandas numpy SQLAlchemy python-dateutil requests statsmodels joblib scikit-learn==1.7.0
```

The committed SQLite database, CSVs and model load at startup, so no data preparation is needed.

**Configuration:**

- `OPENWEATHER_API_KEY` is used by the weather chatbot.
- `ALPHA_VANTAGE_API_KEY` is used by `atualizar_precos.py`.

In this prototype both are module-level constants in `dashboard.py` and `atualizar_precos.py`. Reading them from environment variables is on the next-steps list.

**Rebuilding the data.** Run the scripts in this dependency order. Note that `populate_data.py` wipes the database.

1. `populate_data.py`, then `update_yields.py`
2. `atualizar_precos.py`
3. `export_data.py` and `export_precos.py`
4. `get_oni_data.py`
5. `machine_learning_produtividade.py`, then `ajustar_medias.py`
6. `train_and_save_model.py`
7. `gerar_previsao_precos.py`

## Data

| Dataset | Source | Nature |
|---|---|---|
| Farms, fields, seasons, activities, costs, soil tests, contracts (`gestao_agricola.db`, `db_*.csv`) | `populate_data.py` | **Synthetic.** Random draws. Yields are uniform per crop, then rescaled to target means (soybean 3,970; corn 5,550; cotton 1,800 kg/ha) |
| Market prices, soybean and corn (`precos_mercado`) | `atualizar_precos.py` | **Simulated.** A random walk multiplied by real daily USD/BRL rates from Alpha Vantage (its free tier has no commodity series) |
| Price forecast (`previsao_precos_mercado.csv`) | `gerar_previsao_precos.py` | Prophet fitted to the simulated prices |
| Hourly rain and temperature (`Dados_Climaticos_INMET.csv`) | Open-Meteo historical archive, Sinop, MT, Jan 2004 to Sep 2025, local time | Real but gridded (reanalysis-based). **Despite its file name, it isn't INMET station data.** Its hourly values match the Open-Meteo archive |
| Hourly station-format data (`Dados_Climaticos_Preenchidos.csv`) | INMET-format file, Dec 2002 to Apr 2025, gap-filled, with radiation, humidity and wind | Real station-format data with gaps (no 2021). No script in this repo reads it |
| ENSO phase (`oni_data.csv`) | NOAA CPC detrended monthly Niño-3.4 anomaly, 2000 to 2025 | Real. Classified as El Niño at ≥ +0.5 and La Niña at ≤ −0.5 |
| Weather forecast | OpenWeather 5-day forecast and geocoding APIs | Real, fetched on demand, not stored |

The committed database holds:

- 3 farms (GO, MT, BA) with 80 fields of 18–22 ha
- 1,280 seasons (2017–2025)
- 6,400 activities, 320 soil analyses and 1,280 contracts
- 4,530 daily prices

Open-Meteo data is licensed CC BY 4.0. NOAA data is U.S. government work. Alpha Vantage and OpenWeather data fall under their providers' terms of use.

![Prophet forecast on the simulated soybean price series](previsao_soja_plot.png)

*Prophet forecast (`gerar_previsao_precos.py`) fitted to the **simulated** soybean price series.*

## Methodology

- **Profit per ha.** Realized revenue (contract quantity × price ÷ area) minus the sum of activity costs. Seasons without a contract use fixed reference prices instead (soybean R$1.10/kg, corn R$0.85/kg, cotton R$8.50/kg).
- **Joins.** Each season is matched with the latest soil analysis before planting (as-of merge) and with the ENSO phase of its planting month.
- **Cost anomalies.** For each activity type, the app flags costs above the mean + 2 SD of that activity's full history (at least 5 records required).
- **Market KPIs.** "Maximum potential revenue" is production × the highest market price observed for the crop. Opportunity cost is that figure minus realized revenue.
- **Price forecast.** Prophet per crop, with yearly seasonality, a 182-day horizon and an 80% interval.
- **Yield model.** A scikit-learn pipeline: one-hot encoded crop and ENSO phase, plus nine numeric features, feeding a `RandomForestRegressor(n_estimators=100)`.
  - The numeric features are area, pH, P, K, organic matter, cycle rainfall, mean temperature, maximum temperature and hot days (hours above 32 °C ÷ 24), all measured from planting to actual harvest.
  - The model is trained on all 1,280 rows, with no holdout.
  - On the simulator page, the temperature features are fixed at their dataset means.

### Model evaluation (reproduced from `ml_dataset_produtividade.csv`)

| Setup | R² | MAE (kg/ha) |
|---|---|---|
| RandomForest, in-sample (as shipped) | 0.98 | n/a |
| RandomForest, 5-fold cross-validation | ≈ 0.85 | ≈ 440 |
| Baseline that predicts each crop's mean, 5-fold CV | ≈ 0.87 | ≈ 415 |
| RandomForest within each crop, 5-fold CV | ≈ −0.11 to −0.16 | n/a |

Yields were generated at random for each crop, so soil, climate and ENSO carry no signal for the model to learn. The model recovers crop averages: the crop indicators account for ≈ 87% of its impurity importance. Out of sample it doesn't beat the crop-mean baseline. Treat the simulator page as an interface demo.

## Known limitations

Each item notes what it would take to fix it.

- **Synthetic management data.** Patterns across soil, ENSO, operators or fields are random noise. Fix: real field records, or a generator with explicit, documented effects.
- **Look-ahead in climate features.** The features use weather up to the actual harvest, which isn't known at planting time. Fix: build features only from information available at decision time (pre-season data, forecasts or climatology scenarios) and validate with time-based splits.
- **One climate series for every farm.** Data for Sinop, MT is applied to farms in GO, MT and BA, and the UI labels it as INMET. Fix: a series per farm location and accurate source labels.
- **ENSO index.** The app classifies single months of the detrended Niño-3.4 anomaly, not the official ONI (a 3-month running mean with a persistence rule). Fix: use the CPC ONI table.
- **Market data.** Prices are simulated, and contract prices are generated independently around fixed reference prices that sit below the simulated market range, so the opportunity-cost KPI isn't meaningful. There is no cotton price series. Fix: real price series and contracts priced against them.
- **Known bugs:**
  - The field-detail modal raises a `TypeError` when it computes in-season rainfall, because it filters by the integer index instead of `DATETIME`.
  - Choosing "Todas" (all) in the Season, Farm or Crop filters empties the charts, because the callbacks test for `"todos"`.
  - `main.py` calls `operations.sugerir_rotacao`, which doesn't exist.
  - The modal callback parses the component ID with `eval()`. Fix: use `dash.ctx.triggered_id`.
- **Configuration and packaging:**
  - API keys are module-level constants. Fix: read them from environment variables.
  - `requirements.txt` is a UTF-16 freeze of a whole environment. Fix: a minimal UTF-8 file.
  - `Procfile` and `.gitignore` are empty. Fix: for example, `web: gunicorn dashboard:server`, and ignore `__pycache__` and generated files.
  - Generated artifacts are committed: the SQLite database, the 11.7 MB model, `__pycache__`, and a 30 MB climate CSV that nothing reads. Fix: regenerate them or move them to Git LFS or release assets.

## Next steps

- Move secrets to environment variables, slim down `requirements.txt`, and fix `Procfile` and `.gitignore`.
- Fix the bugs above and add tests for the data pipeline and callbacks.
- Replace the synthetic data, use decision-time features, and report cross-validated metrics against baselines.
