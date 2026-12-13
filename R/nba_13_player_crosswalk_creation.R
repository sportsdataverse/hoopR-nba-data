rm(list = ls())
gcol <- gc()

suppressPackageStartupMessages(suppressMessages(library(dplyr)))
suppressPackageStartupMessages(suppressMessages(library(magrittr)))
suppressPackageStartupMessages(suppressMessages(library(jsonlite)))
suppressPackageStartupMessages(suppressMessages(library(purrr)))
suppressPackageStartupMessages(suppressMessages(library(progressr)))
suppressPackageStartupMessages(suppressMessages(library(data.table)))
suppressPackageStartupMessages(suppressMessages(library(arrow)))
suppressPackageStartupMessages(suppressMessages(library(glue)))
suppressPackageStartupMessages(suppressMessages(library(optparse)))
suppressPackageStartupMessages(suppressMessages(library(tibble)))
suppressPackageStartupMessages(suppressMessages(library(rlang)))

option_list <- list(
  make_option(
    c("-s", "--start_year"),
    action = "store",
    default = hoopR:::most_recent_nba_season(),
    type = "integer",
    help = "Start year of the seasons to process"
  ),
  make_option(
    c("-e", "--end_year"),
    action = "store",
    default = hoopR:::most_recent_nba_season(),
    type = "integer",
    help = "End year of the seasons to process"
  ),
  make_option(
    c("--stats_root"),
    action = "store",
    default = NULL,
    type = "character",
    help = "stats.nba JSON archive root (default $HOOPR_NBA_STATS_RAW_ROOT, else ../hoopR-nba-stats-raw/nba_stats/json)"
  ),
  make_option(
    c("--no_publish"),
    action = "store_true",
    default = FALSE,
    help = "Build and write locally; skip the release and manifest uploads"
  )
)
opt <- parse_args(OptionParser(option_list = option_list))
options(stringsAsFactors = FALSE)
options(scipen = 999)
years_vec <- opt$start_year:opt$end_year
source(file.path("R", "nba_player_crosswalk_helpers.R"))
stats_root <- if (is.null(opt$stats_root)) xw_stats_root_default() else opt$stats_root

# --- main loop -------------------------------------------------------------

build_season_player_crosswalk <- function(y) {
  cli::cli_progress_step(
    msg = "Compiling {y} NBA player crosswalk",
    msg_done = "Compiled {y} NBA player crosswalk!"
  )

  # Built offline from the ESPN parquet + stats.nba JSON archive (the R twin of
  # reshapers.crosswalk_from_archive); a build error fails the season.
  xwalk <- xw_build_player_crosswalk(y, nba_root = "nba", stats_root = stats_root)
  if (nrow(xwalk) == 0) {
    cli::cli_alert_warning(
      "{Sys.time()}: no player crosswalk rows for {y}"
    )
    return(invisible(NULL))
  }
  # Carry unmatched ESPN athletes from their other committed seasons, then refuse
  # to write or publish a season over the unmatched ceiling (the Python twin is
  # reshapers.carry_player_ids / check_player_match_rate).
  xwalk <- xw_carry_player_ids(xwalk, y)
  xw_check_match_rate(xwalk, y)

  ifelse(
    !dir.exists(file.path("nba/crosswalk")),
    dir.create(file.path("nba/crosswalk"), recursive = TRUE),
    FALSE
  )
  ifelse(
    !dir.exists(file.path("nba/crosswalk/rds")),
    dir.create(file.path("nba/crosswalk/rds"), recursive = TRUE),
    FALSE
  )
  ifelse(
    !dir.exists(file.path("nba/crosswalk/parquet")),
    dir.create(file.path("nba/crosswalk/parquet"), recursive = TRUE),
    FALSE
  )

  saveRDS(xwalk, glue::glue("nba/crosswalk/rds/nba_player_crosswalk_{y}.rds"))
  arrow::write_parquet(
    arrow::arrow_table(xwalk, schema = xw_player_schema),
    glue::glue("nba/crosswalk/parquet/nba_player_crosswalk_{y}.parquet"),
    compression = "zstd",
    compression_level = 22
  )

  if (!opt$no_publish) {
    cli::cli_progress_step(
      msg = "Updating {y} NBA Player Crosswalk GitHub Release",
      msg_done = "Updated {y} NBA Player Crosswalk GitHub Release!"
    )

    retry_rate <- purrr::rate_backoff(
      pause_base = 1,
      pause_min = 60,
      max_times = 10
    )
    purrr::insistently(
      sportsdataversedata::sportsdataverse_save,
      rate = retry_rate,
      quiet = FALSE
    )(
      data_frame = xwalk,
      file_name = glue::glue("nba_player_crosswalk_{y}"),
      sportsdataverse_type = "player crosswalk data",
      release_tag = "nba_crosswalk",
      pkg_function = "hoopR::nba_player_crosswalk()",
      file_types = c("rds", "csv", "parquet"),
      .token = Sys.getenv("GITHUB_PAT")
    )
  }

  # --- Manifest row append --------------------------------------------------
  manifest_path <- "nba/crosswalk/nba_player_crosswalk_in_data_repo.csv"
  manifest_row <- tibble::tibble(
    season           = as.integer(y),
    row_count        = as.integer(nrow(xwalk)),
    generated_at_utc = format(Sys.time(), tz = "UTC", usetz = TRUE),
    source_endpoint  = "hoopR::nba_player_crosswalk()"
  )
  if (file.exists(manifest_path)) {
    data.table::fwrite(manifest_row, manifest_path, append = TRUE)
  } else {
    data.table::fwrite(manifest_row, manifest_path)
  }

  rm(xwalk)
  gc()
  invisible(NULL)
}

tictoc::tic()
# Every season runs; a failed one (a gate breach included) fails the script at the end.
failed <- purrr::keep(years_vec, function(y) {
  tryCatch({
    build_season_player_crosswalk(y)
    FALSE
  }, error = function(e) {
    cli::cli_alert_danger(
      "{Sys.time()}: player crosswalk season {y} failed: {e$message}"
    )
    TRUE
  })
})
tictoc::toc()

# --- Manifest upload (idempotent -- overwrites release asset on each run) ----
if (!opt$no_publish) tryCatch({
  source(file.path("R", "manifest_upload_helper.R"), local = TRUE)
  upload_nba_manifest(
    manifest_path        = "nba/crosswalk/nba_player_crosswalk_in_data_repo.csv",
    release_tag          = "nba_crosswalk",
    file_name            = "nba_player_crosswalk_in_data_repo",
    sportsdataverse_type = "player crosswalk manifest",
    pkg_function         = "hoopR::load_nba_player_crosswalk()"
  )
}, error = function(e) {
  cli::cli_alert_warning(
    "{Sys.time()}: player crosswalk manifest upload failed (non-fatal): {e$message}"
  )
})

cli::cli_progress_message("")
rm(years_vec)
gcol <- gc()
if (length(failed)) {
  cli::cli_alert_danger("player crosswalk failed for season(s): {paste(failed, collapse = ', ')}")
  quit(status = 1)
}
