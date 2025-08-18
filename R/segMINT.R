#' Fetch RDS Files for Processing
#'
#' @description
#' Retrieves a list of RDS files from a specified directory and initializes
#' a data frame to track problematic simulations.
#'
#' @param file_path Character string. Path to the directory containing RDS files.
#' @param index Either "all" (default) to fetch all files, or an integer/vector of integers
#'   specifying which simulation_results_N.rds files to fetch.
#' @param random Logical. If TRUE, randomize the order of files. Default is FALSE.
#' @param seed Integer. Random seed for reproducibility when random = TRUE. Default is 123.
#'
#' @return A list with two elements:
#'   \item{files}{Character vector of full paths to RDS files}
#'   \item{problematic_sims}{Empty data frame to track problematic simulations}
#'
#' @export
#' @examples
#' \dontrun{
#' # Fetch all RDS files
#' data <- fetch_data("/path/to/folder", index = "all", random = FALSE)
#' 
#' # Fetch specific files
#' data <- fetch_data("/path/to/folder", index = 1:10, random = TRUE)
#' }
fetch_data <- function(file_path, index = "all", random = FALSE, seed = 123) {
  # Validate inputs
  if (!dir.exists(file_path)) {
    stop("The specified file_path does not exist: ", file_path)
  }
  
  # Get list of files
  files <- list_rds_files(file_path, index)
  
  if (length(files) == 0) {
    warning("No RDS files found in the specified directory")
  }
  
  # Randomize if requested
  if (random && length(files) > 0) {
    set.seed(seed)
    files <- sample(files)
    message("File list has been randomized with seed ", seed)
  }
  
  # Initialize problematic simulations tracker
  problematic_sims <- data.frame(
    parameter_index = integer(),
    simulation_index = integer(),
    global_index = character(),
    stringsAsFactors = FALSE
  )
  
  # Return list containing files and problematic_sims
  return(list(
    files = files,
    problematic_sims = problematic_sims
  ))
}

#' Create Database from Fetched Files
#'
#' @description
#' Processes RDS files and creates a DuckDB database in memory with the
#' simulation results.
#'
#' @param fetched_data List object returned from fetch_data() containing files and problematic_sims.
#' @param table_name Character string. Name of the table to create in the database.
#' @param verbose Logical. If TRUE, show progress bar. Default is TRUE.
#'
#' @return A list with three elements:
#'   \item{con}{DuckDB connection object}
#'   \item{table_name}{The name of the created table}
#'   \item{problematic_sims}{Data frame of problematic simulations encountered}
#'
#' @export
#' @importFrom DBI dbConnect dbWriteTable dbDisconnect
#' @importFrom duckdb duckdb
#' @importFrom utils txtProgressBar setTxtProgressBar
#' @examples
#' \dontrun{
#' data <- fetch_data("/path/to/folder", index = "all")
#' db <- create_database(data, table_name = "simulation_results")
#' }
create_database <- function(fetched_data, table_name = "simulation_results", verbose = TRUE) {
  # Validate inputs
  if (!is.list(fetched_data) || !all(c("files", "problematic_sims") %in% names(fetched_data))) {
    stop("fetched_data must be a list from fetch_data() with 'files' and 'problematic_sims' elements")
  }
  
  files <- fetched_data$files
  
  if (length(files) == 0) {
    stop("No files to process")
  }
  
  # Create in-memory DuckDB connection
  con <- dbConnect(duckdb(), dbdir = ":memory:", read_only = FALSE)
  
  # Create a copy of problematic_sims that we can modify
  problematic_sims <- fetched_data$problematic_sims
  
  # Process files
  first_file <- TRUE
  
  if (verbose) {
    pb <- txtProgressBar(min = 0, max = length(files), style = 3)
  }
  
  for (i in seq_along(files)) {
    file_path <- files[i]
    
    # Process the RDS file
    result <- tryCatch({
      process_rds_file_internal(file_path, param_index = i, problematic_sims)
    }, error = function(e) {
      message(sprintf("\nError processing '%s': %s", file_path, e$message))
      return(list(df = NULL, problematic_sims = problematic_sims))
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
    }
    
    # Write to database if we have data
    if (!is.null(df) && nrow(df) > 0) {
      dbWriteTable(
        conn = con,
        name = table_name,
        value = df,
        overwrite = first_file,
        append = !first_file
      )
      first_file <- FALSE
    }
    
    rm(df)
    gc()
    
    if (verbose) {
      setTxtProgressBar(pb, i)
    }
  }
  
  if (verbose) {
    close(pb)
  }
  
  message(sprintf("\nDatabase created with table '%s'", table_name))
  if (nrow(problematic_sims) > 0) {
    message(sprintf("Encountered %d problematic simulations", nrow(problematic_sims)))
  }
  
  # Return the connection and metadata
  return(list(
    con = con,
    table_name = table_name,
    problematic_sims = problematic_sims
  ))
}

#' Write Database to Disk
#'
#' @description
#' Writes an in-memory DuckDB database to a file on disk.
#'
#' @param database_object List object returned from create_database() containing
#'   the connection and table name.
#' @param file_path Character string. Directory where the database file should be saved.
#' @param file_name Character string. Name of the database file (should end with .duckdb).
#'
#' @return Character string. Full path to the created database file.
#'
#' @export
#' @importFrom DBI dbGetQuery dbDisconnect dbConnect
#' @importFrom duckdb duckdb
#' @examples
#' \dontrun{
#' data <- fetch_data("/path/to/folder", index = "all")
#' db <- create_database(data, table_name = "simulation_results")
#' write_database(db, "/path/to/save", "my_database.duckdb")
#' }
write_database <- function(database_object, file_path, file_name) {
  if (!is.list(database_object) || !all(c("con", "table_name") %in% names(database_object))) {
    stop("database_object must be a list from create_database() with 'con' and 'table_name' elements")
  }
  if (!dir.exists(file_path)) stop("The specified file_path does not exist: ", file_path)
  if (!grepl("\\.duckdb$", file_name)) warning("file_name should end with .duckdb")

  full_path  <- file.path(file_path, file_name)
  con_in     <- database_object$con
  table_name <- database_object$table_name

  # copy table from in-memory DB to a persistent .duckdb file without materialising in R
  DBI::dbExecute(
    con_in,
    sprintf(
      "ATTACH '%s' AS outdb (READ_ONLY FALSE);
       CREATE OR REPLACE TABLE outdb.%s AS SELECT * FROM main.%s;
       DETACH outdb;",
      full_path, table_name, table_name
    )
  )

  message(sprintf("Database written to: %s", full_path))
  invisible(full_path)
}

#' Plot prevalence over time (years) from the raw DuckDB
#'
#' @param raw_db_path Path to the .duckdb file created by write_database(). 
#'   Required if con is not provided.
#' @param con Optional DuckDB connection object. If provided, raw_db_path is ignored.
#' @param parameter_index Integer. One of parameter_index OR global_index must be provided.
#' @param global_index Character. One of parameter_index OR global_index must be provided.
#' @param start_timestep Integer, optional. Include data with timesteps >= this value (days).
#' @param end_timestep Integer, optional. Include data with timesteps <= this value (days).
#' @param output_dir Optional dir to save a PDF. If NULL/"" -> plot to current device.
#' @param table_name Name of the base table. Default "simulation_results".
#' @param days_per_year Numeric, default 365.
#'
#' @export
plot_prevalence <- function(con = NULL,
                           raw_db_path = NULL,
                           parameter_index = NULL,
                           global_index = NULL,
                           start_timestep = NULL,
                           end_timestep = NULL,
                           output_dir = NULL,
                           table_name = "simulation_results",
                           days_per_year = 365) {
  
  # Connection handling
  if (is.null(con)) {
    if (is.null(raw_db_path)) {
      stop("Either con or raw_db_path must be provided")
    }
    stopifnot(file.exists(raw_db_path))
    con <- DBI::dbConnect(duckdb::duckdb(), dbdir = raw_db_path, read_only = TRUE)
    close_con <- TRUE
  } else {
    close_con <- FALSE
  }
  
  # Ensure connection is closed if we created it
  if (close_con) {
    on.exit(DBI::dbDisconnect(con), add = TRUE)
  }
  
  if (is.null(parameter_index) && is.null(global_index)) {
    stop("Provide either parameter_index OR global_index")
  }
  if (!is.null(parameter_index) && !is.null(global_index)) {
    warning("Both parameter_index and global_index supplied; using parameter_index.")
    global_index <- NULL
  }
  
  # --- helpers ---
  parse_ts_vec <- function(x) {
    if (is.null(x) || length(x) == 0) return(numeric(0))
    if (is.list(x)) x <- unlist(x, recursive = TRUE, use.names = FALSE)
    if (is.numeric(x)) return(as.numeric(x))
    if (is.character(x)) {
      s <- x[1]
      s <- gsub("^\\s*c?\\(|\\)\\s*$", "", s)  # strip c(...)
      s <- gsub("^\\s*\\[|\\]\\s*$", "", s)    # strip [...]
      parts <- strsplit(s, "[,\\s]+")[[1]]
      parts <- parts[nzchar(parts)]
      vals <- suppressWarnings(as.numeric(parts))
      return(vals[!is.na(vals)])
    }
    numeric(0)
  }
  
  clean_filename <- function(x) gsub("[^A-Za-z0-9_-]", "_", gsub("\\.rds$", "", x))
  
  if (!DBI::dbExistsTable(con, table_name)) {
    stop(sprintf("Table '%s' not found in database", table_name))
  }
  
  # --- WHERE clause(s) ---
  key_filter <- if (!is.null(parameter_index)) {
    sprintf("parameter_index = %d", as.integer(parameter_index))
  } else {
    sprintf("global_index = %s", DBI::dbQuoteString(con, global_index))
  }
  
  range_filter <- character(0)
  if (!is.null(start_timestep))
    range_filter <- c(range_filter, sprintf("timesteps >= %d", as.integer(start_timestep)))
  if (!is.null(end_timestep))
    range_filter <- c(range_filter, sprintf("timesteps <= %d", as.integer(end_timestep)))
  
  where_clause <- paste(c(key_filter, range_filter), collapse = " AND ")
  if (nchar(where_clause) == 0) where_clause <- "1=1"
  
  sim_sql <- sprintf("
    SELECT simulation_index, timesteps, CAST(prevalence AS DOUBLE) AS prevalence
    FROM %s
    WHERE %s
    ORDER BY simulation_index, timesteps
  ", DBI::dbQuoteIdentifier(con, table_name), where_clause)
  
  sim_df <- DBI::dbGetQuery(con, sim_sql)
  if (!nrow(sim_df)) stop("No rows matched your filter; check indices and start/end timesteps.")
  
  # mean across sims
  mean_sql <- sprintf("
    SELECT timesteps, AVG(CAST(prevalence AS DOUBLE)) AS mean_prevalence
    FROM %s
    WHERE %s
    GROUP BY timesteps
    ORDER BY timesteps
  ", DBI::dbQuoteIdentifier(con, table_name), where_clause)
  
  mean_df <- DBI::dbGetQuery(con, mean_sql)
  
  # meta + treatment vectors (any one row matching the key only, not restricted by time)
  meta_key_clause <- if (!is.null(parameter_index)) {
    sprintf("parameter_index = %d", as.integer(parameter_index))
  } else {
    sprintf("global_index = %s", DBI::dbQuoteString(con, global_index))
  }
  
  meta_sql <- sprintf("
    SELECT parameter_index, global_index,
           treatment_dt_bednet, treatment_dt_irs, treatment_dt_lsm
    FROM %s
    WHERE %s
    LIMIT 1
  ", DBI::dbQuoteIdentifier(con, table_name), meta_key_clause)
  
  meta <- DBI::dbGetQuery(con, meta_sql)
  
  # --- convert to years ---
  sim_df$year <- sim_df$timesteps / days_per_year
  mean_df$year <- mean_df$timesteps / days_per_year
  
  # campaign vectors (in days) -> restrict to plotted window and convert to years
  to_years_in_window <- function(v) {
    if (length(v) == 0) return(numeric(0))
    if (!is.null(start_timestep)) v <- v[v >= start_timestep]
    if (!is.null(end_timestep)) v <- v[v <= end_timestep]
    v / days_per_year
  }
  
  bed_years <- to_years_in_window(parse_ts_vec(meta$treatment_dt_bednet))
  irs_years <- to_years_in_window(parse_ts_vec(meta$treatment_dt_irs))
  lsm_years <- to_years_in_window(parse_ts_vec(meta$treatment_dt_lsm))
  
  # --- plotting target / device ---
  if (!is.null(output_dir) && nzchar(output_dir)) {
    if (!dir.exists(output_dir)) dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
    
    pdf_name <- if (!is.null(parameter_index)) {
      sprintf("prevalence_param_%d.pdf", as.integer(parameter_index))
    } else {
      sprintf("prevalence_%s.pdf", clean_filename(meta$global_index[1]))
    }
    
    pdf_path <- file.path(output_dir, pdf_name)
    grDevices::pdf(pdf_path, width = 10, height = 7)
    on.exit(grDevices::dev.off(), add = TRUE)
  }
  
  # ranges
  x_min <- min(sim_df$year, na.rm = TRUE)
  x_max <- max(sim_df$year, na.rm = TRUE)
  y_min <- min(sim_df$prevalence, mean_df$mean_prevalence, na.rm = TRUE)
  y_max <- max(sim_df$prevalence, mean_df$mean_prevalence, na.rm = TRUE)
  
  if (!is.finite(y_min) || !is.finite(y_max)) {
    y_min <- 0; y_max <- 1
  }
  
  # base plot
  graphics::plot(
    NA,
    xlim = c(x_min, x_max),
    ylim = c(y_min, y_max),
    xlab = "Time (years)",
    ylab = "Prevalence",
    main = sprintf("Prevalence over time\nParameter Index: %s | Global Index: %s",
                   meta$parameter_index[1], meta$global_index[1]),
    type = "n",
    las = 1,
    bty = "l"
  )
  
  # all simulations (grey)
  sims <- sort(unique(sim_df$simulation_index))
  for (s in sims) {
    sd <- sim_df[sim_df$simulation_index == s, c("year","prevalence")]
    sd <- sd[stats::complete.cases(sd), ]
    if (nrow(sd) > 1) {
      graphics::lines(sd$year, sd$prevalence,
                     col = grDevices::rgb(0.7, 0.7, 0.7, 0.5), lwd = 0.5)
    }
  }
  
  # mean (red)
  mdf <- mean_df[stats::complete.cases(mean_df), ]
  if (nrow(mdf) > 1) {
    graphics::lines(mdf$year, mdf$mean_prevalence, col = "red", lwd = 2)
  }
  
  # dashed grey line at year 9 (no legend)
  graphics::abline(v = 9, lty = 2, col = "darkgray", lwd = 1.5)
  
  # campaign lines + labels (distinct colors)
  col_bed <- "dodgerblue3"
  col_irs <- "seagreen3"
  col_lsm <- "orchid3"
  
  # y-levels where labels will sit (near the top, staggered)
  y_row <- function(rank) y_max - rank * 0.06 * (y_max - y_min)
  
  draw_vmarkers <- function(xs, col, label, rank) {
    if (!length(xs)) return()
    # keep only those inside current x range
    xs <- xs[xs >= x_min & xs <= x_max]
    if (!length(xs)) return()
    
    y_lab <- y_row(rank)
    for (xv in xs) {
      # vertical dashed line (thicker)
      graphics::abline(v = xv, lty = 2, lwd = 3, col = col)
      # horizontal label (not rotated), slightly below the top
      graphics::text(x = xv, y = y_lab, labels = label,
                    cex = 0.75, col = col, srt = 0, xpd = NA, adj = c(0.5, 0.5))
    }
  }
  
  draw_vmarkers(bed_years, col_bed, "bednet campaign", 1)
  draw_vmarkers(irs_years, col_irs, "irs campaign", 2)
  draw_vmarkers(lsm_years, col_lsm, "lsm campaign", 3)
  
  # legend: top-right, boxed; year-9 not included
  graphics::legend(
    "topright",
    legend = c(sprintf("Individual simulations (n=%d)", length(sims)),
               "Mean across simulations",
               "Bednet campaign",
               "IRS campaign",
               "LSM campaign"),
    col = c(grDevices::rgb(0.7,0.7,0.7), "red", col_bed, col_irs, col_lsm),
    lty = c(1, 1, 2, 2, 2),
    lwd = c(0.5, 2, 3, 3, 3),
    bty = "o"
  )
  
  if (!is.null(output_dir) && nzchar(output_dir)) {
    message(sprintf("Plot saved to: %s", pdf_path))
    invisible(pdf_path)
  } else {
    invisible(NULL)
  }
}

#' Fetch static input parameters for a given parameter/global index
#'
#' @param raw_db_path Path to the .duckdb file. Required if con is not provided.
#' @param con Optional DuckDB connection object. If provided, raw_db_path is ignored.
#' @param parameter_index Integer (optional). One of parameter_index OR global_index must be provided.
#' @param global_index Character (optional). One of parameter_index OR global_index must be provided.
#' @param table_name Table name. Default "simulation_results".
#'
#' @return One-row data.frame with the static inputs.
#' @export
fetch_inputs <- function(con = NULL,
                        raw_db_path = NULL,
                        parameter_index = NULL,
                        global_index = NULL,
                        table_name = "simulation_results") {
  
  # Connection handling
  if (is.null(con)) {
    if (is.null(raw_db_path)) {
      stop("Either con or raw_db_path must be provided")
    }
    stopifnot(file.exists(raw_db_path))
    con <- DBI::dbConnect(duckdb::duckdb(), dbdir = raw_db_path, read_only = TRUE)
    close_con <- TRUE
  } else {
    close_con <- FALSE
  }
  
  # Ensure connection is closed if we created it
  if (close_con) {
    on.exit(DBI::dbDisconnect(con), add = TRUE)
  }
  
  if (is.null(parameter_index) && is.null(global_index)) {
    stop("Provide either parameter_index OR global_index")
  }
  if (!is.null(parameter_index) && !is.null(global_index)) {
    warning("Both parameter_index and global_index supplied; using parameter_index.")
    global_index <- NULL
  }
  
  if (!DBI::dbExistsTable(con, table_name)) {
    stop(sprintf("Table '%s' not found in database", table_name))
  }
  
  inputs <- c(
    "eir","Q0","phi_bednets","seasonal","routine",
    "dn0_use","dn0_future","itn_use","irs_use",
    "itn_future","irs_future","lsm"
  )
  
  sel <- paste(vapply(inputs, \(n) as.character(DBI::dbQuoteIdentifier(con, n)), character(1)),
               collapse = ", ")
  
  key_clause <- if (!is.null(parameter_index)) {
    sprintf("parameter_index = %d", as.integer(parameter_index))
  } else {
    sprintf("global_index = %s", as.character(DBI::dbQuoteString(con, global_index)))
  }
  
  sql <- sprintf("
    SELECT DISTINCT %s
    FROM %s
    WHERE %s
    LIMIT 1
  ", sel, as.character(DBI::dbQuoteIdentifier(con, table_name)), key_clause)
  
  out <- DBI::dbGetQuery(con, sql)
  if (nrow(out) == 0) stop("No data found for the requested index.")
  
  out
}

#' Query static inputs (plus indices) using simple R filters
#'
#' @param raw_db_path Path to the .duckdb file. Required if con is not provided.
#' @param con Optional DuckDB connection object. If provided, raw_db_path is ignored.
#' @param filters Named list of filters where names are column names and values are:
#'   - scalar (numeric/character/logical) -> equality
#'   - numeric vector of length 2 -> inclusive range \code{c(lower, upper)} (e.g., \code{eir = c(30, 50)})
#'   - character vector (length >= 1) -> IN (...)
#'   Multiple filters are AND-ed together.
#'   Examples:
#'     list(parameter_index = 3)
#'     list(global_index = c("fileA.rds","fileB.rds"))
#'     list(prevalence = c(0.1, 0.2), timesteps = c(6*365, 12*365))
#' @param limit Optional integer LIMIT for previewing results.
#' @param table_name Table to query. Default "simulation_results".
#'
#' @return A data.frame with DISTINCT rows of:
#'   parameter_index, global_index, eir, Q0, phi_bednets, seasonal, routine,
#'   dn0_use, dn0_future, itn_use, irs_use, itn_future, irs_future, lsm
#' @export
query_database <- function(con = NULL,
                          raw_db_path = NULL,
                          filters = list(),
                          limit = NULL,
                          table_name = "simulation_results") {
  
  # Connection handling
  if (is.null(con)) {
    if (is.null(raw_db_path)) {
      stop("Either con or raw_db_path must be provided")
    }
    stopifnot(file.exists(raw_db_path))
    con <- DBI::dbConnect(duckdb::duckdb(), dbdir = raw_db_path, read_only = TRUE)
    close_con <- TRUE
  } else {
    close_con <- FALSE
  }
  
  # Ensure connection is closed if we created it
  if (close_con) {
    on.exit(DBI::dbDisconnect(con), add = TRUE)
  }
  
  if (!DBI::dbExistsTable(con, table_name)) {
    stop(sprintf("Table '%s' not found in database", table_name))
  }
  
  # Columns to return
  inputs <- c(
    "eir","Q0","phi_bednets","seasonal","routine",
    "dn0_use","dn0_future","itn_use","irs_use",
    "itn_future","irs_future","lsm"
  )
  return_cols <- c("parameter_index", "global_index", inputs)
  
  # Identifier quoting
  qi <- function(x) vapply(x, \(n) as.character(DBI::dbQuoteIdentifier(con, n)), character(1))
  
  # Build one predicate from a filter value
  build_pred <- function(col, val) {
    col_sql <- qi(col)
    if (is.null(val)) return(NULL)
    
    # logical scalar
    if (is.logical(val) && length(val) == 1) {
      return(sprintf("%s = %s", col_sql, if (val) "TRUE" else "FALSE"))
    }
    
    # numeric (scalar / range / IN)
    if (is.numeric(val)) {
      if (length(val) == 1) {
        return(sprintf("%s = %s", col_sql, format(val, scientific = FALSE)))
      } else if (length(val) == 2) {
        lo <- min(val); hi <- max(val)
        return(sprintf("%s BETWEEN %s AND %s", col_sql,
                      format(lo, scientific = FALSE),
                      format(hi, scientific = FALSE)))
      } else {
        vals <- paste(format(val, scientific = FALSE), collapse = ", ")
        return(sprintf("%s IN (%s)", col_sql, vals))
      }
    }
    
    # character (scalar / IN)
    if (is.character(val)) {
      if (length(val) == 1) {
        return(sprintf("%s = %s", col_sql, as.character(DBI::dbQuoteString(con, val))))
      } else {
        qv <- paste(vapply(val, \(s) as.character(DBI::dbQuoteString(con, s)), character(1)),
                   collapse = ", ")
        return(sprintf("%s IN (%s)", col_sql, qv))
      }
    }
    
    # fallback for complex types
    warning(sprintf("Filter for column '%s' is a complex type; attempting string equality.", col))
    return(sprintf("CAST(%s AS TEXT) = %s", col_sql,
                  as.character(DBI::dbQuoteString(con, as.character(val)))))
  }
  
  preds <- unlist(mapply(build_pred, names(filters), filters,
                        SIMPLIFY = TRUE, USE.NAMES = FALSE))
  where_clause <- if (length(preds)) paste("WHERE", paste(preds, collapse = " AND ")) else ""
  
  sel <- paste(qi(return_cols), collapse = ", ")
  limit_sql <- if (!is.null(limit)) sprintf(" LIMIT %d", as.integer(limit)) else ""
  
  sql <- sprintf(
    "SELECT DISTINCT %s FROM %s %s%s",
    sel,
    as.character(DBI::dbQuoteIdentifier(con, table_name)),
    where_clause,
    limit_sql
  )
  
  DBI::dbGetQuery(con, sql)
}

#' Tabulate annual cases_per_1000 vs a baseline year
#'
#' @description
#' For a given parameter set (by `parameter_index` OR `global_index`), compute the
#' annual mean of `cases_per_1000` for a baseline year and one or more future years,
#' then report absolute and percent changes relative to baseline.
#'
#' Windows are year-aligned as:
#'   year y -> timesteps in [y*days_per_year, (y+1)*days_per_year)
#' (with timesteps assumed to start at 1).
#'
#' @param con Optional DuckDB connection object. If provided, `raw_db_path` is ignored.
#' @param raw_db_path Path to the .duckdb file. Required if `con` is not provided.
#' @param parameter_index Integer (optional). One of `parameter_index` OR `global_index` must be provided.
#' @param global_index Character (optional). One of `parameter_index` OR `global_index` must be provided.
#' @param baseline_year Integer (>= 0). Year used as the baseline (e.g., 2 means days [2*365, 3*365)).
#' @param future_years Integer vector. Years strictly greater than `baseline_year`
#'   (e.g., c(4,5,6)). Any years <= baseline are dropped with a warning.
#' @param stochastic_average Logical. If TRUE (default), average across simulations for
#'   each year using only simulations that have data for both the baseline and that
#'   future year. If FALSE, return per-simulation rows.
#' @param output_dir Optional directory to write a CSV summary. If NULL/"" no file is written.
#' @param table_name Table name in DuckDB. Default "simulation_results".
#' @param days_per_year Numeric, default 365.
#'
#' @return
#' If `stochastic_average = TRUE`: a data.frame with one row per future year and columns:
#'   parameter_index, global_index, baseline_year, future_year, baseline_cases_per_1000,
#'   future_cases_per_1000, delta_cases_per_1000, percent_change, n_sims_used.
#'
#' If `stochastic_average = FALSE`: one row per (simulation_index, future_year) with the same
#'   metrics plus `simulation_index`.
#'
#' If `output_dir` is provided, a CSV is written and the function still returns the data.frame.
#'
#' @export
#' @importFrom DBI dbConnect dbDisconnect dbExistsTable dbGetQuery dbQuoteIdentifier dbQuoteString
#' @importFrom duckdb duckdb
tabulate_cases <- function(con = NULL,
                           raw_db_path = NULL,
                           parameter_index = NULL,
                           global_index = NULL,
                           baseline_year,
                           future_years,
                           stochastic_average = TRUE,
                           output_dir = NULL,
                           table_name = "simulation_results",
                           days_per_year = 365) {

  if (is.null(con)) {
    if (is.null(raw_db_path)) stop("Either con or raw_db_path must be provided")
    stopifnot(file.exists(raw_db_path))
    con <- DBI::dbConnect(duckdb::duckdb(), dbdir = raw_db_path, read_only = TRUE)
    close_con <- TRUE
  } else {
    close_con <- FALSE
  }
  if (close_con) on.exit(DBI::dbDisconnect(con), add = TRUE)

  if (!DBI::dbExistsTable(con, table_name)) {
    stop(sprintf("Table '%s' not found in database", table_name))
  }

  if (is.null(parameter_index) && is.null(global_index)) {
    stop("Provide either parameter_index OR global_index")
  }
  if (!is.null(parameter_index) && !is.null(global_index)) {
    warning("Both parameter_index and global_index supplied; using parameter_index.")
    global_index <- NULL
  }

  # --- validate baseline/future years ---
  if (length(baseline_year) != 1 || is.na(baseline_year) || baseline_year < 0) {
    stop("baseline_year must be a single non-negative integer")
  }
  future_years <- unique(as.integer(future_years))
  if (length(future_years) == 0) stop("future_years must contain at least one year")
  if (any(future_years <= baseline_year)) {
    kept <- future_years[future_years > baseline_year]
    warning(sprintf("Dropping non-future years: %s",
                    paste(setdiff(future_years, kept), collapse = ", ")))
    future_years <- kept
    if (length(future_years) == 0) stop("No valid future years remain after filtering")
  }

  # --- helpers ---
  qi <- function(x) vapply(x, \(n) as.character(DBI::dbQuoteIdentifier(con, n)), character(1))
  clean_filename <- function(x) gsub("[^A-Za-z0-9_-]", "_", x)

  key_clause <- if (!is.null(parameter_index)) {
    sprintf("parameter_index = %d", as.integer(parameter_index))
  } else {
    sprintf("global_index = %s", as.character(DBI::dbQuoteString(con, global_index)))
  }

  # meta (for column echo & filenames)
  meta_sql <- sprintf("
    SELECT parameter_index, global_index
    FROM %s
    WHERE %s
    LIMIT 1
  ", qi(table_name), key_clause)
  meta <- DBI::dbGetQuery(con, meta_sql)
  if (!nrow(meta)) stop("No rows found for the requested index/key")

  # Check available year range to warn on out-of-range requests
  yrange_sql <- sprintf("
    SELECT
      MIN(CAST(FLOOR(timesteps / %f) AS INTEGER)) AS min_year,
      MAX(CAST(FLOOR(timesteps / %f) AS INTEGER)) AS max_year
    FROM %s
    WHERE %s
  ", days_per_year, days_per_year, qi(table_name), key_clause)
  yrng <- DBI::dbGetQuery(con, yrange_sql)
  if (is.finite(yrng$min_year) && is.finite(yrng$max_year)) {
    req_years <- c(baseline_year, future_years)
    if (any(req_years < yrng$min_year | req_years > yrng$max_year)) {
      warning(sprintf(
        "Requested years outside data range [%d, %d] will yield no rows if missing.",
        yrng$min_year, yrng$max_year
      ))
    }
  }

  years_all <- sort(unique(c(baseline_year, future_years)))
  min_start <- as.integer(min(years_all) * days_per_year)
  max_end   <- as.integer((max(years_all) + 1) * days_per_year)
  years_csv <- paste(years_all, collapse = ", ")

  sql <- sprintf("
    WITH base AS (
      SELECT
        simulation_index,
        CAST(FLOOR(timesteps / %f) AS INTEGER) AS year,
        CAST(cases_per_1000 AS DOUBLE) AS cpk
      FROM %s
      WHERE %s
        AND timesteps >= %d AND timesteps < %d
        AND cases_per_1000 IS NOT NULL
    )
    SELECT
      simulation_index,
      year,
      AVG(cpk) AS avg_cases_per_1000,
      COUNT(*) AS n_timesteps
    FROM base
    WHERE year IN (%s)
    GROUP BY simulation_index, year
    ORDER BY simulation_index, year
  ", days_per_year, qi(table_name), key_clause, min_start, max_end, years_csv)

  ann <- DBI::dbGetQuery(con, sql)
  if (!nrow(ann)) stop("No data found for requested windows/years.")

  # Split baseline vs future
  base_df <- ann[ann$year == baseline_year, c("simulation_index", "avg_cases_per_1000", "n_timesteps")]
  names(base_df) <- c("simulation_index", "baseline_cases_per_1000", "n_timesteps_baseline")

  fut_df  <- ann[ann$year %in% future_years, c("simulation_index", "year", "avg_cases_per_1000", "n_timesteps")]
  names(fut_df) <- c("simulation_index", "future_year", "future_cases_per_1000", "n_timesteps_future")

  # Join baseline to future per simulation
  merged <- merge(fut_df, base_df, by = "simulation_index", all.x = TRUE)

  # Compute deltas per simulation
  merged$delta_cases_per_1000 <- merged$future_cases_per_1000 - merged$baseline_cases_per_1000
  merged$percent_change <- ifelse(
    is.na(merged$baseline_cases_per_1000) | merged$baseline_cases_per_1000 == 0,
    NA_real_,
    100 * merged$delta_cases_per_1000 / merged$baseline_cases_per_1000
  )

  # --- aggregate or return per-sim ---
  if (isTRUE(stochastic_average)) {
    # Use only sims that have BOTH baseline and this future_year
    agg_list <- lapply(split(merged, merged$future_year), function(dfy) {
      dfy <- dfy[stats::complete.cases(dfy[, c("future_cases_per_1000", "baseline_cases_per_1000")]), ]
      n_sims_used <- length(unique(dfy$simulation_index))
      data.frame(
        parameter_index             = meta$parameter_index[1],
        global_index                = meta$global_index[1],
        baseline_year               = baseline_year,
        future_year                 = unique(dfy$future_year)[1],
        baseline_cases_per_1000     = if (n_sims_used) mean(dfy$baseline_cases_per_1000) else NA_real_,
        future_cases_per_1000       = if (n_sims_used) mean(dfy$future_cases_per_1000) else NA_real_,
        delta_cases_per_1000        = if (n_sims_used) mean(dfy$delta_cases_per_1000) else NA_real_,
        percent_change              = if (n_sims_used) mean(dfy$percent_change, na.rm = TRUE) else NA_real_,
        n_sims_used                 = n_sims_used,
        row.names = NULL
      )
    })
    out <- do.call(rbind, agg_list)

  } else {
    # Per-simulation rows
    out <- merged[, c("simulation_index",
                      "future_year",
                      "baseline_cases_per_1000",
                      "future_cases_per_1000",
                      "delta_cases_per_1000",
                      "percent_change",
                      "n_timesteps_baseline",
                      "n_timesteps_future")]
    out$parameter_index <- meta$parameter_index[1]
    out$global_index    <- meta$global_index[1]
    out$baseline_year   <- baseline_year
    # Reorder columns
    out <- out[, c("parameter_index","global_index","simulation_index",
                   "baseline_year","future_year",
                   "baseline_cases_per_1000","future_cases_per_1000",
                   "delta_cases_per_1000","percent_change",
                   "n_timesteps_baseline","n_timesteps_future")]
    rownames(out) <- NULL
  }

  if (!is.null(output_dir) && nzchar(output_dir)) {
    if (!dir.exists(output_dir)) dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
    fname <- if (!is.null(parameter_index)) {
      sprintf("cases_summary_param_%d.csv", as.integer(parameter_index))
    } else {
      sprintf("cases_summary_%s.csv", clean_filename(meta$global_index[1]))
    }
    fpath <- file.path(output_dir, fname)
    utils::write.csv(out, fpath, row.names = FALSE)
    message(sprintf("Summary written to: %s", fpath))
  }

  out
}
