# Helper to build a dummy RDS with one empty sim and one populated sim
.make_dummy_rds <- function(path, id) {
  res <- list(
    input = list(
      # Keep parameters simple so flatten_list() (from your package) produces columns
      MINT_parameters = list(beta = 0.5, rho = 2L, nested = list(a = 1L)),
      treatment_timesteps = list(
        mass_bednet = c(10L, 20L),
        irs = integer(),
        lsm = c(5L)
      )
    ),
    outputs = list(
      # empty sim (to test problematic_sims)
      list(
        timestep = integer(0),
        n_detect_lm_0_1825 = integer(0),
        n_age_0_1825 = integer(0),
        n_inc_clinical_0_36500 = integer(0),
        n_age_0_36500 = integer(0)
      ),
      # non-empty sim (3 rows)
      list(
        timestep = 1:3,
        n_detect_lm_0_1825 = c(1, 2, 3),
        n_age_0_1825       = c(10, 10, 10),
        n_inc_clinical_0_36500 = c(5, 7, 9),
        n_age_0_36500      = c(100, 100, 100)
      )
    )
  )
  out <- file.path(path, sprintf("simulation_results_%s.rds", id))
  saveRDS(res, out)
  out
}
