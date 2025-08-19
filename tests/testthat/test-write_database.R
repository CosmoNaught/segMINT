test_that("write_database() writes a .duckdb file with the table", {
  skip_if_not_installed("DBI")
  skip_if_not_installed("duckdb")
  skip_on_cran()

  td <- withr::local_tempdir()
  .make_dummy_rds(td, 1); .make_dummy_rds(td, 2)

  fetched <- fetch_data(td, index = "all", random = FALSE)
  dbobj <- create_database(fetched, table_name = "simulation_results", verbose = FALSE)

  out_path <- write_database(dbobj, file_path = td, file_name = "out.duckdb")
  expect_true(file.exists(file.path(td, "out.duckdb")))

  # Open the written DB and verify the table exists and row count matches
  con2 <- DBI::dbConnect(duckdb::duckdb(file.path(td, "out.duckdb"), read_only = TRUE))
  on.exit(try(DBI::dbDisconnect(con2, shutdown = TRUE), silent = TRUE), add = TRUE)

  expect_true(DBI::dbExistsTable(con2, "simulation_results"))
  n2 <- DBI::dbGetQuery(con2, "SELECT COUNT(*) AS n FROM simulation_results")$n
  # 2 files * (one non-empty sim * 3 rows)
  expect_equal(n2, 2 * 3)
})
