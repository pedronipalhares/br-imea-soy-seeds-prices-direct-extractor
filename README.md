# Brazil · IMEA soy seeds prices

Compare soybean seed quotations by variety and geography. Keep the quoted package and technology specification consistent.

**Crops and inputs** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 3 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `api1.imea.com.br`, `portal.imea.com.br`

1. [br_imea_soy_seeds_prices_direct](extractors/br_imea_soy_seeds_prices_direct.py) → `BR_IMEA_SOY_SEEDS_PRICE_SERIES.csv`, `BR_IMEA_SOY_SEEDS_PRICE_SERIES_CLEAN_SEEDS.csv`, `BR_IMEA_SOY_SEEDS_PRICE_SERIES_CLEAN_TSI.csv`.

**Implementation guide** — [`_build_payload()`](extractors/br_imea_soy_seeds_prices_direct.py#L227) · [`fetch_soy_seed_prices()`](extractors/br_imea_soy_seeds_prices_direct.py#L257) · [`_transform()`](extractors/br_imea_soy_seeds_prices_direct.py#L363) · [`save()`](extractors/br_imea_soy_seeds_prices_direct.py#L428) · [`clean_and_save()`](extractors/br_imea_soy_seeds_prices_direct.py#L434) · [`extract()`](extractors/br_imea_soy_seeds_prices_direct.py#L557) · [`run()`](extractors/br_imea_soy_seeds_prices_direct.py#L605)

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/br-imea-soy-seeds-prices-direct-extractor.git
cd br-imea-soy-seeds-prices-direct-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

Use your own authorized account or API key. You can export environment variables directly or create a local file with blank fields.

```sh
cp -n .env.example .env
chmod 600 .env
```

Open `.env` in a text editor. Existing environment variables take precedence. Never share the file, request headers or unredacted tracebacks.

- `IMEA_PASSWORD` — IMEA portal password.
- `IMEA_USERNAME` — IMEA portal user name.

Use `IMEA_START_DATE=YYYY-MM-DD` to request a shorter window. The verification run starts in September 2026. Subsequent runs can use the last local observation.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `BR_IMEA_SOY_SEEDS_PRICE_SERIES.csv` | `date`, `commodity`, `seed_name`, `state`, `price_value`, `unit`, `indicator_id`, `harvest_season`, `data_source`, `extraction_date` |
| `BR_IMEA_SOY_SEEDS_PRICE_SERIES_CLEAN_SEEDS.csv` | Source-dependent fields. Inspect the output header. |
| `BR_IMEA_SOY_SEEDS_PRICE_SERIES_CLEAN_TSI.csv` | Source-dependent fields. Inspect the output header. |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("BR_IMEA_SOY_SEEDS_PRICE_SERIES.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
