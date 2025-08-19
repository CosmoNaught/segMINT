#' Fetch RDS Files for Processing
#' 
#' @description
#' Retrieves a list of RDS files from a specified directory and initializes
#' a data frame to track problematic simulations.
#' 
#' @param file_path Character string. Path to the directory containing RDS files.
#' @param index Either "all" (default) to fetch all files, or an integer/vector of integers
#' @param random Logical. If TRUE, randomize the order of files. Default is FALSE.
#' @param seed Integer. Random seed for reproducibility when random = TRUE. Default is 123.
#' @export
fetch_data <- function(file_path, index = "all", random = FALSE, seed = 123) {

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
