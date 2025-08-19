test_that("fetch_data() returns files & problematic_sims with 'all'", {
  td <- withr::local_tempdir()
  f1 <- .make_dummy_rds(td, 1)
  f2 <- .make_dummy_rds(td, 2)

  out <- fetch_data(td, index = "all")
  expect_true(is.list(out))
  expect_named(out, c("files", "problematic_sims"))
  expect_setequal(normalizePath(out$files), normalizePath(c(f1, f2)))
  expect_true(is.data.frame(out$problematic_sims))
  expect_equal(nrow(out$problematic_sims), 0)
})

test_that("fetch_data() respects numeric index and missing files", {
  td <- withr::local_tempdir()
  f1 <- .make_dummy_rds(td, 1)
  # Note: index 2 doesn't exist
  out <- fetch_data(td, index = c(1, 2, 3))
  expect_setequal(normalizePath(out$files), normalizePath(c(f1)))
})

test_that("fetch_data(random=TRUE) shuffles and messages seed", {
  td <- withr::local_tempdir()
  .make_dummy_rds(td, 1); .make_dummy_rds(td, 2); .make_dummy_rds(td, 3)
  expect_message(
    out <- fetch_data(td, index = "all", random = TRUE, seed = 123),
    "randomized with seed 123"
  )
  expect_length(out$files, 3)
})

test_that("fetch_data() warns when no RDS files found", {
  td <- withr::local_tempdir()
  expect_warning(
    out <- fetch_data(td, index = "all"),
    "No RDS files found"
  )
  expect_length(out$files, 0)
})

test_that("list_rds_files() matches naming convention", {
  td <- withr::local_tempdir()
  f1 <- .make_dummy_rds(td, 1)
  f3 <- .make_dummy_rds(td, 3)
  got1 <- segMINT:::list_rds_files(td, "all")
  expect_setequal(normalizePath(got1), normalizePath(c(f1, f3)))

  got2 <- segMINT:::list_rds_files(td, c(1, 2, 3))
  expect_setequal(normalizePath(got2), normalizePath(c(f1, f3)))
})
