# Internal functions - not exported

#' List RDS Files (Internal)
#'
#' @param folder Path to folder containing RDS files
#' @param N Either "all" or an integer/vector of integers
#' @return Character vector of file paths
#' @noRd
list_rds_files <- function(folder, N) {
  if (identical(N, "all") || (is.character(N) && N == "all")) {
    files <- list.files(
      path = folder,
      pattern = "^simulation_results_.*\\.rds$",
      full.names = TRUE
    )
  } else {
    # Handle both single integers and vectors
    if (is.numeric(N)) {
      indices <- N
    } else {
      stop("N must be 'all' or a numeric vector")
    }
    
    candidate_paths <- file.path(folder, paste0("simulation_results_", indices, ".rds"))
    files <- candidate_paths[file.exists(candidate_paths)]
  }
  files
}

#' Flatten Nested Lists (Internal)
#'
#' @param x List to flatten
#' @param parent_key Parent key for naming
#' @return Flattened list
#' @noRd
flatten_list <- function(x, parent_key = "") {
  out <- list()
  for (nm in names(x)) {
    val <- x[[nm]]
    new_name <- if (parent_key == "") nm else paste0(parent_key, "_", nm)
    if (is.list(val) && !is.null(names(val))) {
      deeper <- flatten_list(val, new_name)
      out <- c(out, deeper)
    } else {
      out[[new_name]] <- val
    }
  }
  out
}

#' Process Single RDS File (Internal)
#'
#' This version returns both the processed data frame and updated problematic_sims
#'
#' @param rds_path Path to RDS file
#' @param param_index Parameter index
#' @param problematic_sims Current problematic simulations data frame
#' @return List with df and updated problematic_sims
#' @noRd
process_rds_file_internal <- function(rds_path, param_index, problematic_sims) {
  res <- readRDS(rds_path)

  flattened_params <- flatten_list(res$input$MINT_parameters)
  df_params <- as.data.frame(flattened_params, stringsAsFactors = FALSE)

  bednet <- res$input$treatment_timesteps$mass_bednet
  irs    <- res$input$treatment_timesteps$irs
  lsm    <- res$input$treatment_timesteps$lsm

  df_params$treatment_dt_bednet <- if (!is.null(bednet)) paste(bednet, collapse = ",") else NA
  df_params$treatment_dt_irs    <- if (!is.null(irs))    paste(irs, collapse = ",")    else NA
  df_params$treatment_dt_lsm    <- if (!is.null(lsm))    paste(lsm, collapse = ",")    else NA

  # Identify empties once
  empty_idx <- which(vapply(res$outputs, function(o) length(o$timestep) == 0, logical(1)))
  if (length(empty_idx)) {
    for (i in empty_idx) {
      message(sprintf("\nSkipping empty simulation: file='%s', param_index=%d, simulation_index=%d",
                      rds_path, param_index, i))
    }
    add <- data.frame(
      parameter_index = param_index,
      simulation_index = empty_idx,
      global_index = basename(rds_path),
      stringsAsFactors = FALSE
    )
    problematic_sims <- rbind(problematic_sims, add)
  }

  # Build rows for non-empty sims
  keep_idx <- setdiff(seq_along(res$outputs), empty_idx)
  df_list <- lapply(keep_idx, function(i) {
    out <- res$outputs[[i]]
    df_out <- data.frame(
      parameter_index        = param_index,
      simulation_index       = i,
      global_index           = basename(rds_path),
      timesteps              = out$timestep,
      n_detect_lm_0_1825     = out$n_detect_lm_0_1825,
      n_age_0_1825           = out$n_age_0_1825,
      n_inc_clinical_0_36500 = out$n_inc_clinical_0_36500,
      n_age_0_36500          = out$n_age_0_36500
    )
    cbind(df_out, df_params[rep(1, nrow(df_out)), ])
  })

  df_combined <- if (length(df_list)) do.call(rbind, df_list) else NULL

  list(df = df_combined, problematic_sims = problematic_sims)
}
