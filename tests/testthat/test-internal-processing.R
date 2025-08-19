test_that("process_rds_file_internal() returns df and logs problematic sims", {
  td <- withr::local_tempdir()
  fp <- .make_dummy_rds(td, 7)

  ps <- data.frame(
    parameter_index = integer(),
    simulation_index = integer(),
    global_index = character(),
    stringsAsFactors = FALSE
  )

  got <- segMINT:::process_rds_file_internal(fp, param_index = 7, problematic_sims = ps)
  expect_true(is.list(got))
  expect_true(is.data.frame(got$problematic_sims))
  # 1 empty sim -> one row added
  expect_equal(nrow(got$problematic_sims), 1)
  expect_equal(got$problematic_sims$parameter_index, 7)

  # Non-empty df has 3 rows and includes flattened param cols + treatment_dt_* columns
  expect_true(is.data.frame(got$df))
  expect_equal(nrow(got$df), 3)
  expect_true(all(c("treatment_dt_bednet", "treatment_dt_irs", "treatment_dt_lsm") %in% names(got$df)))
  expect_true(all(c("beta", "rho") %in% names(got$df)))
})
