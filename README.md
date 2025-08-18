# segMINT

An R package for segmenting, processing, and analyzing MINT simulation results stored in RDS files, converting them into queryable DuckDB databases with built-in visualization capabilities.

## Overview

segMINT provides a comprehensive workflow for handling large-scale MINT (Malaria INTervention) simulation outputs. It processes nested parameter structures, treatment timesteps, and multiple simulation outputs while tracking problematic simulations, and offers powerful querying and visualization tools for analysis.

## Features

- **Efficient File Processing**: Handle large collections of RDS files with progress tracking
- **Flexible Data Selection**: Process all files or specific subsets with optional randomization
- **Robust Error Handling**: Track and report problematic simulations without stopping the pipeline
- **In-Memory Processing**: Create databases in memory before committing to disk
- **DuckDB Integration**: Leverage DuckDB's powerful query capabilities for analysis
- **Built-in Visualization**: Generate prevalence plots with campaign intervention markers
- **Advanced Querying**: Filter simulation results using intuitive R syntax

## Installation

```r
# Install from GitHub
devtools::install_github("CosmoNaught/segMINT")

# Or install from local directory
devtools::install_local("/path/to/segMINT", force = TRUE)
```

### Dependencies

- R (>= 3.5.0)
- DBI (>= 1.1.0)
- duckdb (>= 0.8.0)
- graphics (base R)
- grDevices (base R)
- stats (base R)
- utils (base R)

## Quick Start

```r
library(segMINT)
library(DBI)
library(duckdb)

# Configuration
simulation_folder <- "/path/to/simulation/results"
output_folder <- "/path/to/output"

# Step 1: Fetch RDS files
fetched <- fetch_data(
  file_path = simulation_folder,
  index = "all",      # or specify indices like 1:100
  random = TRUE,      # randomize processing order
  seed = 123         # for reproducibility
)

# Step 2: Create database in memory
db <- create_database(
  fetched_data = fetched,
  table_name = "simulation_results",
  verbose = TRUE
)

# Check for problematic simulations
if (nrow(db$problematic_sims) > 0) {
  cat("Problematic simulations found:", nrow(db$problematic_sims), "\n")
  write.csv(db$problematic_sims, "problematic_sims.csv", row.names = FALSE)
}

# Step 3: Write database to disk
raw_db_path <- write_database(
  database_object = db,
  file_path = output_folder,
  file_name = "simulation_database.duckdb"
)

# Don't forget to disconnect
DBI::dbDisconnect(db$con)
```

## Core Functions

### Data Processing Functions

#### `fetch_data()`

Retrieves RDS files from a directory and initializes tracking for problematic simulations.

```r
fetch_data(file_path, index = "all", random = FALSE, seed = 123)
```

**Parameters:**
- `file_path`: Directory containing simulation RDS files
- `index`: "all" for all files, or numeric vector for specific files (e.g., `1:100`)
- `random`: Logical. Randomize file processing order
- `seed`: Random seed for reproducibility when `random = TRUE`

**Returns:** List with `files` (paths) and `problematic_sims` (empty data frame)

#### `create_database()`

Processes RDS files and creates an in-memory DuckDB database with calculated prevalence and cases per 1000.

```r
create_database(fetched_data, table_name = "simulation_results", verbose = TRUE)
```

**Parameters:**
- `fetched_data`: Output from `fetch_data()`
- `table_name`: Name for the database table
- `verbose`: Show progress bar

**Returns:** List with `con` (connection), `table_name`, and `problematic_sims`

#### `write_database()`

Writes the in-memory database to disk efficiently without materializing in R.

```r
write_database(database_object, file_path, file_name)
```

**Parameters:**
- `database_object`: Output from `create_database()`
- `file_path`: Directory to save the database
- `file_name`: Database filename (should end with .duckdb)

**Returns:** Full path to created database file

### Query and Analysis Functions

#### `query_database()`

Query the database using intuitive R-style filters.

```r
query_database(con = NULL, raw_db_path = NULL, filters = list(), 
               limit = NULL, table_name = "simulation_results")
```

**Parameters:**
- `con`: Optional DuckDB connection object
- `raw_db_path`: Path to .duckdb file (if con not provided)
- `filters`: Named list of filters (see examples below)
- `limit`: Optional row limit for previewing
- `table_name`: Table to query

**Filter Examples:**
```r
# Single value equality
filters = list(seasonal = 1, routine = 1)

# Range filters (2-element vectors)
filters = list(eir = c(30, 50), Q0 = c(0.5, 0.7))

# Multiple values (IN clause)
filters = list(global_index = c("file1.rds", "file2.rds"))

# Combined filters (AND-ed together)
filters = list(
  seasonal = 1,
  eir = c(30, 50),
  phi_bednets = c(0.4, 0.8)
)
```

#### `fetch_inputs()`

Retrieve static input parameters for a specific simulation.

```r
fetch_inputs(con = NULL, raw_db_path = NULL, parameter_index = NULL, 
             global_index = NULL, table_name = "simulation_results")
```

**Parameters:**
- `con`: Optional DuckDB connection
- `raw_db_path`: Path to .duckdb file (if con not provided)
- `parameter_index`: Integer index (provide one of parameter_index OR global_index)
- `global_index`: Character string (provide one of parameter_index OR global_index)
- `table_name`: Table name

**Returns:** One-row data frame with static inputs (eir, Q0, phi_bednets, seasonal, routine, etc.)

#### `tabulate_cases()`

Compute annual averages of `cases_per_1000` for a **baseline year** and one or more **future years**, optionally averaging across simulations (the “stochastic average”). Returns baseline vs. future values along with absolute and percent changes.

```r
tabulate_cases(
  con = NULL,
  raw_db_path = NULL,
  parameter_index = NULL,  # provide one of these two
  global_index = NULL,     # provide one of these two
  baseline_year,
  future_years,
  stochastic_average = TRUE,
  output_dir = NULL,
  table_name = "simulation_results",
  days_per_year = 365
)
```

**Parameters:**
- `con`, `raw_db_path`: As elsewhere—provide either an open connection or a path.
- `parameter_index` / `global_index`: Choose one to identify the parameter set.
- `baseline_year`: Integer ≥ 0. Uses the window **[baseline_year×days_per_year, (baseline_year+1)×days_per_year)**.
- `future_years`: Integer vector of years **strictly greater** than `baseline_year`. Each uses its own year window.
- `stochastic_average`: If `TRUE` (default), the result is averaged **across simulations that have both baseline and the given future year**. If `FALSE`, returns one row **per simulation**.
- `output_dir`: Optional folder to also write a CSV summary.
- `table_name`, `days_per_year`: As elsewhere.

**Returned columns:**
- If `stochastic_average = TRUE` (one row per future year):
  - `parameter_index`, `global_index`, `baseline_year`, `future_year`,
  - `baseline_cases_per_1000`, `future_cases_per_1000`,
  - `delta_cases_per_1000` (absolute change),
  - `percent_change` (relative to baseline, %),
  - `n_sims_used` (sims contributing to that comparison).
- If `stochastic_average = FALSE` (one row per simulation per future year): the same, plus `simulation_index` and timestep counts.

**Year windows (important):**
We use a 0-indexed mapping `year = floor(timesteps / days_per_year)`.
- Year 0 → timesteps `[0×365, 1×365)` → with day-1 indexing this is **1–364**
- Year 1 → **365–729**
- Year 2 → **730–1094**
- In general, **year _y_ → [y×365, (y+1)×365)** (start inclusive, end exclusive)

**Examples**

Compare the year **before** interventions at `9*365` to the post-intervention years up to the end of a 12-year run (timestep 4380):

```r
tabulate_cases(
  con,              # or raw_db_path = "simulation_database.duckdb"
  parameter_index = 3,       # or global_index = "simulation_results_17.rds"
  baseline_year = 8,         # the year before 9*365  (covers 2920–3284)
  future_years = 9:11,       # years 9,10,11 (covers 3285–4379 altogether)
  stochastic_average = TRUE
)
```

Per-simulation breakdown instead of the stochastic average:

```r
tabulate_cases(
  raw_db_path = raw_db_path,
  global_index = "simulation_results_17.rds",
  baseline_year = 2,
  future_years = c(4,5,6),
  stochastic_average = FALSE,
  output_dir = "results/"
)
```


### Visualization Functions

#### `plot_prevalence()`

Generate prevalence plots over time with intervention campaign markers.

```r
plot_prevalence(con = NULL, raw_db_path = NULL, parameter_index = NULL,
                global_index = NULL, start_timestep = NULL, end_timestep = NULL,
                output_dir = NULL, table_name = "simulation_results", 
                days_per_year = 365)
```

**Parameters:**
- `con`: Optional DuckDB connection
- `raw_db_path`: Path to .duckdb file (if con not provided)
- `parameter_index`: Integer (provide one of parameter_index OR global_index)
- `global_index`: Character string (provide one of parameter_index OR global_index)
- `start_timestep`: Optional start timestep in days
- `end_timestep`: Optional end timestep in days
- `output_dir`: Directory to save PDF (NULL plots to current device)
- `table_name`: Table name
- `days_per_year`: Days per year for conversion (default 365)

**Features:**
- Individual simulation trajectories (grey lines)
- Mean across simulations (red line)
- Campaign intervention markers (bednet, IRS, LSM)
- Reference line at year 9
- Automatic legend with simulation count

## Database Structure

The resulting database contains:

| Column Type | Columns | Description |
|------------|---------|-------------|
| **Identifiers** | `parameter_index`, `simulation_index`, `global_index` | Unique simulation identifiers |
| **Time** | `timesteps` | Simulation timestep in days |
| **Outcomes** | `n_detect_lm_0_1825`, `n_age_0_1825`, `n_inc_clinical_0_36500`, `n_age_0_36500` | Raw simulation outputs |
| **Calculated** | `prevalence`, `cases_per_1000` | Derived metrics |
| **Parameters** | All MINT parameters | Flattened from nested structure |
| **Interventions** | `treatment_dt_bednet`, `treatment_dt_irs`, `treatment_dt_lsm` | Comma-separated timesteps |

## Complete Workflow Example

```r
library(segMINT)
library(DBI)
library(duckdb)

# =============================================================================
# PART 1: Create and Save Database
# =============================================================================

simulation_folder <- "/path/to/simulations"
output_folder <- "/path/to/output"

# Fetch and process files
cat("Step 1: Fetching RDS files...\n")
fetched <- fetch_data(
  file_path = simulation_folder,
  index = "all",
  random = TRUE
)
cat("Found", length(fetched$files), "RDS files\n\n")

# Create database
cat("Step 2: Creating database...\n")
db <- create_database(
  fetched_data = fetched,
  table_name = "simulation_results",
  verbose = TRUE
)

# Handle problematic simulations
if (nrow(db$problematic_sims) > 0) {
  cat("\nProblematic simulations:", nrow(db$problematic_sims), "\n")
  write.csv(
    db$problematic_sims,
    file.path(output_folder, "problematic_simulations.csv"),
    row.names = FALSE
  )
}

# Save to disk
cat("\nStep 3: Writing database to disk...\n")
raw_db_path <- write_database(
  database_object = db,
  file_path = output_folder,
  file_name = "simulation_database.duckdb"
)

DBI::dbDisconnect(db$con)

# =============================================================================
# PART 2: Query and Visualize
# =============================================================================

# Connect to saved database
con <- dbConnect(duckdb(), dbdir = raw_db_path, read_only = TRUE)

# Query with filters
results <- query_database(
  con,
  filters = list(
    seasonal = 1,
    routine = 0,
    eir = c(30, 50),
    Q0 = c(0.5, 0.7)
  )
)
print(head(results))

# Get inputs for specific simulation
inputs <- fetch_inputs(con, parameter_index = 1012)
print(inputs)

# Generate prevalence plot
plot_prevalence(
  con, 
  parameter_index = 1012,
  start_timestep = 6*365,  # years 6-12
  end_timestep = 12*365,
  output_dir = output_folder
)

# Create combined PDF with multiple plots
pdf(file.path(output_folder, "combined_plots.pdf"), width = 10, height = 7)
for (idx in c(1012, 1013, 1014)) {
  plot_prevalence(con, parameter_index = idx, 
                  start_timestep = 6*365, end_timestep = 12*365)
}
dev.off()

DBI::dbDisconnect(con)
```

## Advanced Usage

### Processing Specific File Ranges

```r
# Process files 1-1000 in randomized order
data <- fetch_data("/path/to/files", index = 1:1000, random = TRUE, seed = 42)
db <- create_database(data, "subset_results")
```

### Complex Queries

```r
# Multi-parameter filtering
results <- query_database(
  raw_db_path,
  filters = list(
    seasonal = 1,
    routine = 0,
    eir = c(30, 50),
    Q0 = c(0.5, 0.7),
    phi_bednets = c(0.4, 0.8),
    irs_use = c(0.2, 0.6),
    lsm = c(0.2, 0.5)
  ),
  limit = 1000  # Preview first 1000 rows
)
```

### Direct SQL Queries

```r
# For complex analyses, use SQL directly
con <- dbConnect(duckdb(), dbdir = "simulation_database.duckdb")

results <- dbGetQuery(con, "
  SELECT parameter_index, 
         AVG(prevalence) as mean_prevalence,
         COUNT(DISTINCT simulation_index) as n_sims
  FROM simulation_results 
  WHERE timesteps = 3650
  GROUP BY parameter_index
  ORDER BY mean_prevalence DESC
  LIMIT 10
")

dbDisconnect(con)
```

## Performance Tips

1. **Memory Management**: Process files incrementally with automatic garbage collection
2. **Large Datasets**: Use the `index` parameter to process in batches
3. **Randomization**: Use with fixed seed for reproducible sampling
4. **Progress Tracking**: Keep `verbose = TRUE` for long operations
5. **Database Writing**: Uses efficient ATTACH/CREATE TABLE AS for minimal memory usage

## Troubleshooting

### No files found
- Ensure RDS files match pattern `simulation_results_*.rds`
- Verify correct file path

### Memory issues
- Process in smaller batches using `index` parameter
- Close unused connections with `dbDisconnect()`

### Slow queries
- Create indices on frequently queried columns
- Use `limit` parameter for previewing large results

### Plot issues
- Ensure timestep range contains data
- Check that parameter_index or global_index exists
- Verify output directory has write permissions

## Author

**CosmoNaught**  
GitHub: [github.com/CosmoNaught](https://github.com/CosmoNaught)

## License

MIT License