test_that("create_database() builds DuckDB table with derived columns", {
  skip_if_not_installed("DBI")
  skip_if_not_installed("duckdb")

  td <- withr::local_tempdir()
  # 3 files -> each has 1 non-empty sim with 3 rows = 9 rows total
  .make_dummy_rds(td, 1); .make_dummy_rds(td, 2); .make_dummy_rds(td, 3)

  fetched <- fetch_data(td, index = "all", random = FALSE)
  res <- create_database(fetched, table_name = "simulation_results", verbose = FALSE)

  on.exit({
    # Close if the helper says we should
    if (isTRUE(res$should_close)) try(DBI::dbDisconnect(res$con, shutdown = TRUE), silent = TRUE)
  }, add = TRUE)

  con <- res$con
  expect_true(DBI::dbExistsTable(con, res$table_name))

  n <- DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM simulation_results")$n
  expect_equal(n, 3 * 3)  # 3 files * 3 timesteps for the non-empty sim

  # Check derived metrics on a known row
  row1 <- DBI::dbGetQuery(con,
    "SELECT prevalence, cases_per_1000
     FROM simulation_results
     ORDER BY parameter_index, simulation_index, timesteps
     LIMIT 1"
  )
  expect_equal(row1$prevalence, 1/10)
  expect_equal(row1$cases_per_1000, 1000 * 5/100)

  # Problematic sims should record the single empty sim per file
  expect_equal(nrow(res$problematic_sims), 3)
  expect_setequal(unique(res$problematic_sims$parameter_index), 1:3)
})

test_that("create_database() errors when no files to process", {
  td <- withr::local_tempdir()
  expect_warning(
    fetched <- fetch_data(td, index = "all"),
    "No RDS files found"
    )
  expect_error(create_database(fetched, verbose = FALSE), "No files to process")
})
