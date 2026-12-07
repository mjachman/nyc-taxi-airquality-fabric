# External Integrations - NYC Taxi & Air Quality (Microsoft Fabric)

Three external integrations built on top of `warehouse_gold` (`FabricCourseProject`), sharing one Entra ID + ODBC client in `fabric_client.py`.

## 1. Power Automate (`01_power_automate/`)
- `upload_to_dropbox.py` queries `warehouse_gold.dbo.FactTaxiDaily` and uploads a JSON summary report to Dropbox.
- `flow_definition.json` contains the Power Automate Cloud Flow (`Fabric Taxi JSON Report`) without embedded credentials:
  1. `When a file is created`: trigger on new Dropbox file (`/aplikacje/fabric_integration`)
  2. `Parse JSON`: parse report payload (`json(base64ToString(...))`)
  3. `Create HTML table`: slice report rows to top 5 (`take(..., 5)`)
  4. `Compose`: inject inline table borders and padding CSS
  5. `Send Email`: send formatted HTML report via Gmail SMTP with total row count footer
  6. `Execute Webhook`: send Discord channel notification

## 2. Great Expectations + Discord Bot (`02_great_expectations/`)
- `gx_validator.py` queries `FactTaxiDaily`, `FactTaxiHourly`, and `FactAirQualityDaily` in one ODBC session and runs Great Expectations checks on row counts, nulls, uniqueness, and numeric bounds (supports custom `--start`, `--end`, and `--fail` CLI flags).
- `discord_bot.py` listens for `!check` (live Fabric Gold) and `!check_fail` (in-memory corrupted copy via `inject_dirty_data`).

## 3. Weather Data -> InfluxDB Cloud -> Grafana Cloud (`03_grafana_weather/`)
- `weather_to_influx.py` joins `FactTaxiHourly` with historical NYC weather from Open-Meteo Archive (`2023-2025`) to compute empirical hourly baselines (`taxi_baseline_trips`, `est_demand_impact_pct`, aggregated across all hours without time-of-day or weekday stratification), polls live NYC weather (`--once`, `--backfill`, or loop), and writes metric points to InfluxDB Cloud.
- `grafana_dashboard.json` is the exported Grafana Cloud dashboard connected to the `nyc_weather` bucket ([Live Public Dashboard](https://indigosyrup2808.grafana.net/public-dashboards/8dbd69480d454b4a9c662fde12a56ca8)).

## Setup & Tests
**Prerequisites:** Python 3.11+, `ODBC Driver 18 for SQL Server`, and an InfluxDB Cloud v3 bucket (SQL engine).

1. Copy `.env.example` to `.env` and fill in your credentials.
2. Install dependencies:
```powershell
pip install -r integrations/requirements.txt
```
3. Run unit tests:
```powershell
python -m unittest discover -s integrations/tests -v
```
4. Run each integration:
```powershell
python integrations/01_power_automate/upload_to_dropbox.py --start 2025-01-01 --end 2025-01-07
python integrations/02_great_expectations/gx_validator.py --start 2025-01-01 --end 2025-01-09
python integrations/02_great_expectations/discord_bot.py
python integrations/03_grafana_weather/weather_to_influx.py --once
```
