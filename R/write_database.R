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
