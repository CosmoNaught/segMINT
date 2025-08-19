#' Create Database from Fetched Files
#'
#' @description
#' Processes RDS files and creates a DuckDB database in memory with the
#' simulation results.
#'
#' @param fetched_data List object returned from fetch_data() containing files and problematic_sims.
#' @param table_name Character string. Name of the table to create in the database.
#' @param verbose Logical. If TRUE, show progress bar. Default is TRUE.
#' @param con con
#' @param raw_db_path write in memory by default but can be created from path
#' @export
create_database <- function(
  fetched_data,
  table_name = "simulation_results",
  verbose = TRUE,
  con = NULL,
  raw_db_path = ":memory:" 
) {
  # Validate inputs
  if (!is.list(fetched_data) || !all(c("files", "problematic_sims") %in% names(fetched_data))) {
    stop("fetched_data must be a list from fetch_data() with 'files' and 'problematic_sims' elements")
  }
  files <- fetched_data$files
  if (length(files) == 0) stop("No files to process")

  # Create or reuse a DuckDB connection (read_only = FALSE because we're writing)
  dc <- get_duck_connection(con = con, raw_db_path = raw_db_path, read_only = FALSE)
  con <- dc$con
  # Note: we RETURN con; caller should close if dc$should_close is TRUE.

  problematic_sims <- fetched_data$problematic_sims
  first_file <- TRUE

  if (verbose) pb <- txtProgressBar(min = 0, max = length(files), style = 3)

  for (i in seq_along(files)) {
    file_path <- files[i]
    result <- tryCatch({
      process_rds_file_internal(file_path, param_index = i, problematic_sims)
    }, error = function(e) {
      message(sprintf("\nError processing '%s': %s", file_path, e$message))
      list(df = NULL, problematic_sims = problematic_sims)
    })

    df <- result$df
    problematic_sims <- result$problematic_sims

    if (!is.null(df) && nrow(df) > 0) {
      df$prevalence <- ifelse(
        is.na(df$n_age_0_1825) | df$n_age_0_1825 == 0,
        NA_real_,
        as.numeric(df$n_detect_lm_0_1825) / as.numeric(df$n_age_0_1825)
      )
      df$cases_per_1000 <- ifelse(
        is.na(df$n_age_0_36500) | df$n_age_0_36500 == 0,
        NA_real_,
        1000.0 * as.numeric(df$n_inc_clinical_0_36500) / as.numeric(df$n_age_0_36500)
      )

      DBI::dbWriteTable(
        conn = con,
        name = table_name,
        value = df,
        overwrite = first_file,
        append   = !first_file
      )
      first_file <- FALSE
    }

    rm(df); gc()
    if (verbose) setTxtProgressBar(pb, i)
  }

  if (verbose) close(pb)

  message(sprintf("\nDatabase created with table '%s'", table_name))
  if (nrow(problematic_sims) > 0) {
    message(sprintf("Encountered %d problematic simulations", nrow(problematic_sims)))
  }

  list(
    con = con,
    table_name = table_name,
    problematic_sims = problematic_sims,
    should_close = dc$should_close  # bubble this up so caller knows to disconnect
  )
}
