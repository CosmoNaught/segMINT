# Test file for segMINT package functions

library(testthat)
library(segMINT)
library(DBI)
library(duckdb)

# Helper function to create mock RDS files for testing
create_mock_rds <- function(path, n_files = 3, n_sims = 2) {
  dir.create(path, showWarnings = FALSE, recursive = TRUE)
  
  for (i in seq_len(n_files)) {
    # Create mock data structure
    mock_data <- list(
      input = list(
        MINT_parameters = list(
          seasonal = 0,
          param1 = 100,
          nested = list(
            param2 = 200,
            param3 = 300
          )
        ),
        treatment_timesteps = list(
          mass_bednet = c(100, 200, 300),
          irs = c(150, 250),
          lsm = NULL
        )
      ),
      outputs = lapply(seq_len(n_sims), function(j) {
        list(
          timestep = seq(0, 3000, by = 100),
          n_detect_lm_0_1825 = runif(31),
          n_age_0_1825 = rep(1000, 31),
          n_inc_clinical_0_36500 = runif(31),
          n_age_0_36500 = rep(5000, 31)
        )
      })
    )
    
    saveRDS(mock_data, file.path(path, paste0("simulation_results_", i, ".rds")))
  }
}

# Test fetch_data function
test_that("fetch_data works correctly", {
  # Create temporary directory with mock files
  temp_dir <- tempdir()
  test_path <- file.path(temp_dir, "test_segMINT")
  create_mock_rds(test_path, n_files = 5)
  
  # Test fetching all files
  result_all <- fetch_data(test_path, index = "all", random = FALSE)
  expect_type(result_all, "list")
  expect_named(result_all, c("files", "problematic_sims"))
  expect_equal(length(result_all$files), 5)
  expect_s3_class(result_all$problematic_sims, "data.frame")
  expect_equal(nrow(result_all$problematic_sims), 0)
  
  # Test fetching specific files
  result_subset <- fetch_data(test_path, index = c(1, 3, 5), random = FALSE)
  expect_equal(length(result_subset$files), 3)
  
  # Test randomization
  set.seed(123)
  result_random1 <- fetch_data(test_path, index = "all", random = TRUE, seed = 123)
  set.seed(123)
  result_random2 <- fetch_data(test_path, index = "all", random = TRUE, seed = 123)
  expect_equal(result_random1$files, result_random2$files)
  
  # Clean up
  unlink(test_path, recursive = TRUE)
})

# Test create_database function
test_that("create_database works correctly", {
  # Create temporary directory with mock files
  temp_dir <- tempdir()
  test_path <- file.path(temp_dir, "test_segMINT_db")
  create_mock_rds(test_path, n_files = 3, n_sims = 2)
  
  # Fetch files
  fetched <- fetch_data(test_path, index = "all", random = FALSE)
  
  # Create database
  db_result <- create_database(fetched, table_name = "test_table", verbose = FALSE)
  
  # Check result structure
  expect_type(db_result, "list")
  expect_named(db_result, c("con", "table_name", "problematic_sims"))
  expect_s4_class(db_result$con, "duckdb_connection")
  expect_equal(db_result$table_name, "test_table")
  
  # Check that table was created
  tables <- dbListTables(db_result$con)
  expect_true("test_table" %in% tables)
  
  # Check data in table
  row_count <- dbGetQuery(db_result$con, "SELECT COUNT(*) as n FROM test_table")$n
  expect_gt(row_count, 0)
  
  # Clean up
  dbDisconnect(db_result$con)
  unlink(test_path, recursive = TRUE)
})

# Test write_database function
test_that("write_database works correctly", {
  # Create temporary directory with mock files
  temp_dir <- tempdir()
  test_path <- file.path(temp_dir, "test_segMINT_write")
  create_mock_rds(test_path, n_files = 2, n_sims = 2)
  
  # Create database
  fetched <- fetch_data(test_path, index = "all", random = FALSE)
  db_result <- create_database(fetched, table_name = "test_write", verbose = FALSE)
  
  # Write database to disk
  output_file <- "test_database.duckdb"
  output_path <- write_database(db_result, temp_dir, output_file)
  
  # Check that file was created
  expect_true(file.exists(output_path))
  expect_equal(basename(output_path), output_file)
  
  # Connect to saved database and verify
  con_saved <- dbConnect(duckdb(), dbdir = output_path)
  tables_saved <- dbListTables(con_saved)
  expect_true("test_write" %in% tables_saved)
  
  # Check data integrity
  row_count <- dbGetQuery(con_saved, "SELECT COUNT(*) as n FROM test_write")$n
  expect_gt(row_count, 0)
  
  # Clean up
  dbDisconnect(con_saved)
  dbDisconnect(db_result$con)
  unlink(test_path, recursive = TRUE)
  unlink(output_path)
})

# Test handling of problematic simulations
test_that("problematic simulations are tracked correctly", {
  # Create temporary directory with mock files including problematic ones
  temp_dir <- tempdir()
  test_path <- file.path(temp_dir, "test_problematic")
  dir.create(test_path, showWarnings = FALSE, recursive = TRUE)
  
  # Create a mock file with empty simulation
  mock_data_problematic <- list(
    input = list(
      MINT_parameters = list(seasonal = 0),
      treatment_timesteps = list(
        mass_bednet = NULL,
        irs = NULL,
        lsm = NULL
      )
    ),
    outputs = list(
      list(timestep = numeric(0)),  # Empty timestep - problematic
      list(
        timestep = 1:10,
        n_detect_lm_0_1825 = runif(10),
        n_age_0_1825 = rep(100, 10),
        n_inc_clinical_0_36500 = runif(10),
        n_age_0_36500 = rep(500, 10)
      )
    )
  )
  
  saveRDS(mock_data_problematic, file.path(test_path, "simulation_results_1.rds"))
  
  # Process the file
  fetched <- fetch_data(test_path, index = "all", random = FALSE)
  db_result <- create_database(fetched, table_name = "test_prob", verbose = FALSE)
  expect_s3_class(db_result$problematic_sims, "data.frame")
  expect_gt(nrow(db_result$problematic_sims), 0)

  # Optional: also prove the non-empty sim made it into the table
  row_count <- DBI::dbGetQuery(db_result$con, "SELECT COUNT(*) AS n FROM test_prob")$n
  expect_gt(row_count, 0)

  # Clean up
  dbDisconnect(db_result$con)
  unlink(test_path, recursive = TRUE)
})

# Test error handling
test_that("functions handle errors appropriately", {
  # Test fetch_data with non-existent directory
  expect_error(
    fetch_data("/non/existent/path", index = "all"),
    "does not exist"
  )
  
  # Test create_database with invalid input
  expect_error(
    create_database(list(wrong = "structure"), table_name = "test"),
    "must be a list from fetch_data"
  )
  
  # Test write_database with invalid input
  expect_error(
    write_database(list(wrong = "structure"), tempdir(), "test.duckdb"),
    "must be a list from create_database"
  )
})