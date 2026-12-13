rm(list = ls())
gcol <- gc()

suppressPackageStartupMessages(suppressMessages(library(dplyr)))
suppressPackageStartupMessages(suppressMessages(library(magrittr)))
suppressPackageStartupMessages(suppressMessages(library(jsonlite)))
suppressPackageStartupMessages(suppressMessages(library(purrr)))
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
    default = NULL,
    type = "integer",
    help = "Start year of the seasons to process (default: the current NBA season)"
  ),
  make_option(
    c("-e", "--end_year"),
    action = "store",
    default = NULL,
    type = "integer",
    help = "End year of the seasons to process (default: start_year)"
  ),
  make_option(
    c("--stats_root"),
    action = "store",
    default = NULL,
    type = "character",
    help = "stats.nba JSON archive root (default $HOOPR_NBA_STATS_RAW_ROOT, else ../hoopR-nba-stats-raw/nba_stats/json)"
  ),
  make_option(
    c("--out_dir"),
    action = "store",
    default = NULL,
    type = "character",
    help = "Write parquet/, rds/ and the manifest here (default nba/crosswalk; a temp dir with --no_publish)"
  ),
  make_option(
    c("--no_publish"),
    action = "store_true",
    default = FALSE,
    help = "Build and write to --out_dir only: no release upload, no manifest"
  )
)
opt <- parse_args(OptionParser(option_list = option_list))
options(stringsAsFactors = FALSE)
options(scipen = 999)
source(file.path("R", "nba_player_crosswalk_helpers.R"))

# hoopR::most_recent_nba_season()'s rule: from October on, the season is next year's.
current_nba_season <- function(today = Sys.Date()) {
  year <- as.integer(format(today, "%Y"))
  if (as.integer(format(today, "%m")) >= 10) year + 1L else year
}
start_year <- opt[["start_year"]] %||% opt[["end_year"]] %||% current_nba_season()
end_year <- opt[["end_year"]] %||% start_year
stopifnot(start_year <= end_year)
years_vec <- start_year:end_year
stats_root <- opt[["stats_root"]] %||% xw_stats_root_default()
no_publish <- isTRUE(opt[["no_publish"]])
# A --no_publish run never touches the tracked tree: it defaults to a fresh dir under the
# system temp dir (not R's session tempdir(), which is deleted on exit).
out_dir <- opt[["out_dir"]] %||%
  if (no_publish) file.path(dirname(tempdir()), basename(tempfile("nba_crosswalk_"))) else file.path("nba", "crosswalk")
if (no_publish) cli::cli_alert_info("--no_publish: writing to {normalizePath(out_dir, mustWork = FALSE)}")
# Carry and the Fox / Yahoo fill read the committed seasons, never out_dir.
committed_dir <- file.path("nba", "crosswalk", "parquet")
manifest_path <- file.path(out_dir, "nba_player_crosswalk_in_data_repo.csv")

# --- main loop -------------------------------------------------------------

build_season_player_crosswalk <- function(y) {
  inputs <- c(
    file.path("nba", "schedules", "parquet", glue::glue("nba_schedule_{y}.parquet")),
    file.path("nba", "game_rosters", "parquet", glue::glue("game_rosters_{y}.parquet"))
  )
  if (!all(file.exists(inputs))) {
    cli::cli_alert_info("{y}: no ESPN schedule / game_rosters parquet yet (preseason), skipped")
    return(invisible(NULL))
  }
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
  # Carry unmatched ESPN athletes from their other committed seasons, keep the committed
  # Fox / Yahoo legs, then refuse to write or publish a season over the unmatched ceiling
  # (the Python twins are reshapers.carry_player_ids / check_player_match_rate).
  xwalk <- xw_carry_player_ids(xwalk, y, xw_dir = committed_dir)
  xwalk <- xw_fill_alt_legs(xwalk, y, xw_dir = committed_dir)
  xw_check_match_rate(xwalk, y)

  dir.create(file.path(out_dir, "rds"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(out_dir, "parquet"), recursive = TRUE, showWarnings = FALSE)
  saveRDS(xwalk, file.path(out_dir, "rds", glue::glue("nba_player_crosswalk_{y}.rds")))
  arrow::write_parquet(
    arrow::arrow_table(xwalk, schema = xw_player_schema),
    file.path(out_dir, "parquet", glue::glue("nba_player_crosswalk_{y}.parquet")),
    compression = "zstd",
    compression_level = 22
  )
  if (no_publish) return(invisible(NULL))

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

  # --- Manifest upsert: one row per season ----------------------------------
  # Replace the season's row rather than append (a blind append left duplicate rows; see
  # python/nba_data_build/config.py manifest_upsert).
  manifest_row <- tibble::tibble(
    season           = as.integer(y),
    row_count        = as.integer(nrow(xwalk)),
    generated_at_utc = format(Sys.time(), tz = "UTC", usetz = TRUE),
    source_endpoint  = "hoopR::nba_player_crosswalk()"
  )
  if (file.exists(manifest_path)) {
    old <- data.table::fread(
      manifest_path,
      colClasses = c(season = "integer", row_count = "integer",
                     generated_at_utc = "character", source_endpoint = "character")
    )
    manifest_row <- dplyr::bind_rows(dplyr::filter(old, .data$season != y), manifest_row)
  }
  data.table::fwrite(manifest_row, manifest_path)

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
if (!no_publish) tryCatch({
  source(file.path("R", "manifest_upload_helper.R"), local = TRUE)
  upload_nba_manifest(
    manifest_path        = manifest_path,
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
