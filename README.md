# segMINT

An R package for segmenting and processing MINT simulation results stored in RDS files, converting them into queryable DuckDB databases.

## Overview

segMINT provides a streamlined workflow for handling large-scale MINT simulation outputs. It processes nested parameter structures, treatment timesteps, and multiple simulation outputs while tracking any problematic simulations encountered during processing.

## Features

- **Efficient File Processing**: Handle large collections of RDS files with progress tracking
- **Flexible Data Selection**: Process all files or specific subsets
- **Randomization Support**: Optionally randomize file processing order with seed control
- **Robust Error Handling**: Track and report problematic simulations without stopping the pipeline
- **In-Memory Processing**: Create databases in memory before committing to disk
- **DuckDB Integration**: Leverage DuckDB's powerful query capabilities for analysis

## Installation

```r
# Install from source
devtools::install_github("username/segMINT")

# Or install from local directory
devtools::install("path/to/segMINT")
```

### Dependencies

- R (>= 3.5.0)
- DBI (>= 1.1.0)
- duckdb (>= 0.8.0)

## Quick Start

```r
library(segMINT)

# Step 1: Fetch RDS files from your simulation directory
data <- fetch_data(
  file_path = "/path/to/simulation/results",
  index = "all",      # or specify indices like 1:100
  random = FALSE      # set TRUE to randomize order
)

# Step 2: Create database in memory
db <- create_database(
  fetched_data = data,
  table_name = "simulation_results"
)

# Check for any problematic simulations
if (nrow(db$problematic_sims) > 0) {
  print(db$problematic_sims)
}

# Step 3: Write database to disk
write_database(
  database_object = db,
  file_path = "/path/to/output",
  file_name = "simulations.duckdb"
)
```

## Main Functions

### `fetch_data()`

Retrieves RDS files from a directory and initializes tracking for problematic simulations.

```r
fetch_data(file_path, index = "all", random = FALSE, seed = 123)
```

- `file_path`: Directory containing simulation RDS files
- `index`: "all" for all files, or numeric vector for specific files
- `random`: Randomize file processing order
- `seed`: Random seed for reproducibility

### `create_database()`

Processes RDS files and creates an in-memory DuckDB database.

```r
create_database(fetched_data, table_name = "simulation_results", verbose = TRUE)
```

- `fetched_data`: Output from `fetch_data()`
- `table_name`: Name for the database table
- `verbose`: Show progress bar

### `write_database()`

Writes the in-memory database to disk.

```r
write_database(database_object, file_path, file_name)
```

- `database_object`: Output from `create_database()`
- `file_path`: Directory to save the database
- `file_name`: Database filename (should end with .duckdb)

## Database Structure

The resulting database table contains:

- **Simulation identifiers**: `parameter_index`, `simulation_index`, `global_index`
- **Time data**: `timesteps`
- **Outcome measures**: `n_detect_lm_0_1825`, `n_age_0_1825`, `n_inc_clinical_0_36500`, `n_age_0_36500`
- **Flattened parameters**: All MINT parameters as individual columns
- **Treatment timesteps**: `treatment_dt_bednet`, `treatment_dt_irs`, `treatment_dt_lsm` (comma-separated)

## Querying the Database

```r
library(DBI)
library(duckdb)

# Connect to the saved database
con <- dbConnect(duckdb(), dbdir = "simulations.duckdb")

# Example queries
results <- dbGetQuery(con, "
  SELECT * 
  FROM simulation_results 
  WHERE timesteps = 3000
  LIMIT 10
")

# Don't forget to disconnect
dbDisconnect(con)
```

## Handling Problematic Simulations

The package tracks simulations with empty timesteps or other issues:

```r
# After creating database, check problematic simulations
if (nrow(db$problematic_sims) > 0) {
  # Save to CSV for review
  write.csv(db$problematic_sims, "problematic_sims.csv", row.names = FALSE)
  
  # Analyze by parameter index
  summary <- aggregate(
    simulation_index ~ parameter_index, 
    data = db$problematic_sims,
    FUN = length
  )
  print(summary)
}
```

## Performance Tips

1. **Memory Management**: The package processes files incrementally and runs garbage collection between files
2. **Large Datasets**: For very large datasets, consider processing in batches using the `index` parameter
3. **Randomization**: Use randomization with a fixed seed for reproducible sampling of large datasets
4. **Progress Tracking**: Keep `verbose = TRUE` for long-running operations to monitor progress

## Advanced Usage

### Processing Specific File Ranges

```r
# Process files 1-1000 in randomized order
data <- fetch_data("/path/to/files", index = 1:1000, random = TRUE, seed = 42)
db <- create_database(data, "subset_results")
```

### Custom Queries After Creation

```r
# Query directly from the in-memory database before writing to disk
results <- dbGetQuery(db$con, "SELECT COUNT(*) FROM simulation_results")
print(results)
```

## Troubleshooting

### No files found
- Check that your RDS files match the pattern `simulation_results_*.rds`
- Verify the file path is correct

### Memory issues
- Process files in smaller batches using the `index` parameter
- Ensure sufficient RAM for your dataset size

### Database write errors
- Verify write permissions for the output directory
- Check available disk space

## Contributing

Contributions are welcome! Please feel free to submit issues or pull requests.

## License

MIT License