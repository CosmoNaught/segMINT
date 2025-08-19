# segMINT

An R package to **ingest, flatten, and persist** MINT (Malaria INTervention) simulation outputs from RDS files into a **DuckDB** database. segMINT focuses on *data creation*: scanning a folder of simulation `.rds` files, computing derived metrics, extracting intervention timelines, and writing a single `simulation_results` table you can analyse elsewhere.

> If you’re looking for the package to **explore, query, visualise, and tabulate** the database produced by segMINT, see the companion project **MINTed**. segMINT builds the `.duckdb`; MINTed reads it.

---

## Features

- **Batch ingest from RDS** — traverse a folder and parse `simulation_results_*.rds`
- **Deterministic or randomised order** — shuffle with a fixed seed for reproducibility
- **Derived metrics** — computes `prevalence` and `cases_per_1000`
- **Intervention timelines** — flattens `mass_bednet`, `irs`, and `lsm` timesteps into columns
- **Parameter flattening** — converts nested `MINT_parameters` lists into wide columns
- **Streamed writes** — append to an in-memory DB or write directly to disk
- **Problem tracking** — records empty/invalid simulations in a `problematic_sims` data frame
- **Composable** — bring your own DBI/duckdb connection or pass a path (uses `:memory:` by default)

---

## Installation

```r
# Install locally (adjust path to your checkout)
devtools::install_local("/home/cosmo/net/malaria/Cosmo/packages/segMINT", force = TRUE)

# Or from GitHub (if published there)
# devtools::install_github("CosmoNaught/segMINT")
```

### Dependencies

- R (>= 3.5.0)
- **DBI**
- **duckdb**
- **utils** (base R)
- **spearMINT** (for connection helpers) — installed automatically if declared as a dependency

---

## Quick Start

```r
library(segMINT)
library(DBI)
library(duckdb)

# 1) Point to your simulation folder
simulation_folder <- "/path/to/simulation_controller/YYYYMMDD-HHMMSS-abcdef12"

# 2) Fetch RDS file list (optionally randomised)
fetched <- segMINT::fetch_data(
  file_path = simulation_folder,
  index = "all",     # or a numeric vector like c(1, 2, 10)
  random = TRUE,     # FALSE for deterministic ordering
  seed = 123
)

# 3) Build an in-memory DuckDB with table 'simulation_results'
db <- segMINT::create_database(
  fetched_data = fetched,
  table_name   = "simulation_results",
  verbose      = TRUE
)

# 4) Persist the database to disk
out_dir <- "/path/to/output"
segMINT::write_database(
  database_object = db,
  file_path       = out_dir,
  file_name       = "simulation_database.duckdb"
)

# 5) Clean up
DBI::dbDisconnect(db$con)
```

---

## Core Functions

### `fetch_data()`

Discover simulation RDS files and prepare a tracker for problematic simulations.

```r
fetch_data(
  file_path,          # directory containing simulation_results_*.rds
  index = "all",      # "all" or numeric (single/vector) e.g. c(1, 5, 7)
  random = FALSE,     # shuffle order of files
  seed = 123          # RNG seed used when random = TRUE
)
```

**Returns:**  
A list with:
- `files` — character vector of `.rds` file paths (matching `simulation_results_*.rds`)
- `problematic_sims` — empty `data.frame` initialised to record empty simulations encountered later

**Notes:**
- If `index` is numeric, segMINT looks for files named `simulation_results_<index>.rds`.
- When `random = TRUE`, a message indicates the seed used for shuffling.

---

### `create_database()`

Process files and create a DuckDB table (`table_name`) either **in-memory** or at a **provided connection**.

```r
create_database(
  fetched_data,                 # output from fetch_data()
  table_name = "simulation_results",
  verbose = TRUE,               # progress bar in the console
  con = NULL,                   # optional DBI connection to reuse
  raw_db_path = ":memory:"      # if con is NULL, create here (default in-memory)
)
```

**What it does**
- Loads each RDS and **skips empty simulations**, recording them in `problematic_sims`
- Flattens `input$MINT_parameters` into wide columns
- Extracts intervention campaign timesteps into:
  - `treatment_dt_bednet`
  - `treatment_dt_irs`
  - `treatment_dt_lsm`
- Writes rows with outcomes and calculated metrics:
  - `prevalence = n_detect_lm_0_1825 / n_age_0_1825`
  - `cases_per_1000 = 1000 * n_inc_clinical_0_36500 / n_age_0_36500`

**Returns:** a list
- `con` — DBI connection (caller should close it)
- `table_name` — the table created
- `problematic_sims` — data frame of skipped/empty sims with indices and file
- `should_close` — whether segMINT created the connection

---

### `write_database()`

Copy the in-memory table into a persistent `.duckdb` file **without materialising in R**.

```r
write_database(
  database_object,    # result from create_database()
  file_path,          # output directory
  file_name           # e.g. "simulation_database.duckdb"
)
```

**Returns:** (invisibly) the full path to the written DuckDB file.  
Uses `ATTACH ... CREATE OR REPLACE TABLE outdb.<table> AS SELECT * FROM main.<table>;` under the hood.

---

## Database Structure (output)

Table: **`simulation_results`**

| Column Type     | Columns                                                                                 | Description                                                                 |
|-----------------|-----------------------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| **Identifiers** | `parameter_index`, `simulation_index`, `global_index`                                   | Simulation keys                                                             |
| **Time**        | `timesteps`                                                                             | Day index (integer)                                                         |
| **Outcomes**    | `n_detect_lm_0_1825`, `n_age_0_1825`, `n_inc_clinical_0_36500`, `n_age_0_36500`        | Raw outputs from the simulator                                              |
| **Calculated**  | `prevalence`, `cases_per_1000`                                                          | Derived metrics                                                             |
| **Parameters**  | flattened `MINT_parameters` (e.g., `eir`, `Q0`, `phi_bednets`, `seasonal`, `routine`, …) | Static inputs, one column per parameter                                     |
| **Interventions** | `treatment_dt_bednet`, `treatment_dt_irs`, `treatment_dt_lsm`                         | Comma-separated timestep strings for campaign events                        |

> The exact parameter set depends on your upstream schema; segMINT will include whatever exists under `input$MINT_parameters`.

---

## End-to-End Example

```r
# =============================================================================
# segMINT: Create, Save and Plot from Database
# =============================================================================
devtools::install_local("/home/cosmo/net/malaria/Cosmo/packages/segMINT", force = TRUE)

library(DBI)
library(duckdb)

# --------------------------
# Configuration
# --------------------------
simulation_folder <- "/home/cosmo/net/malaria/Cosmo/MINT/archive/simulation_controller/20250815-162606-a606b4e9"
output_folder <- "/home/cosmo/net/malaria/Cosmo/testaMINT/segMINT"

# =============================================================================
# Create and Save Raw Database
# =============================================================================

# Step 1: Fetch all RDS files
cat("Step 1: Fetching RDS files...\\n")
fetched <- segMINT::fetch_data(
  file_path = simulation_folder,
  index = "all",
  random = TRUE
)
cat("Found", length(fetched$files), "RDS files\\n\\n")

# Step 2: Create database in memory
cat("Step 2: Creating database in memory...\\n")
db <- segMINT::create_database(
  fetched_data = fetched,
  table_name = "simulation_results",
  verbose = TRUE
)

# Check for problematic simulations
if (nrow(db$problematic_sims) > 0) {
  cat("\\nProblematic simulations found:", nrow(db$problematic_sims), "\\n")
  write.csv(
    db$problematic_sims,
    file.path(output_folder, "problematic_simulations.csv"),
    row.names = FALSE
  )
}

# Step 3: Write raw database to disk
cat("\\nStep 3: Writing raw database to disk...\\n")
raw_db_path <- segMINT::write_database(
  database_object = db,
  file_path = output_folder,
  file_name = "simulation_database.duckdb"
)

# Disconnect from raw database
DBI::dbDisconnect(db$con)
cat("Raw database saved and connection closed.\\n\\n")
```

> **Next step:** Use **MINTed** to query, plot prevalence with intervention markers, and tabulate baseline-vs-future cases from the DuckDB you just created.

---

## Advanced Notes & Tips

- **Performance:** DuckDB is fast; still, consider limiting files (via `index`) during early testing.
- **Reproducibility:** When `random = TRUE`, keep the `seed` fixed to reproduce the same ingest order.
- **Connections:** If you provide `con`, segMINT reuses it and won’t close it. If segMINT creates a connection, check `should_close` and call `DBI::dbDisconnect()`.
- **Disk vs memory:** Use `raw_db_path = ":memory:"` (default) for speed, then call `write_database()` to persist.
- **Schema evolution:** New parameters in future simulations automatically appear as new columns.

---

## Troubleshooting

**“The specified file_path does not exist”**  
Double-check the folder path passed to `fetch_data()`.

**“No files to process”**  
Your folder might be empty or filenames don’t match `simulation_results_*.rds`. Verify naming or use `index` to target specific files.

**“Table write/attach errors”**  
Ensure the output directory exists and you have permission to write the `.duckdb` file.

**“Unexpected NA in derived metrics”**  
`prevalence` and `cases_per_1000` are `NA` when denominators are `0` or missing by design.

---

## Author

**CosmoNaught**  
GitHub: https://github.com/CosmoNaught

## License

MIT License