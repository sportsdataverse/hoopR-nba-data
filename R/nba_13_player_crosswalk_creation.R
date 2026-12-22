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
    help = "With --no_publish only: write parquet/ and rds/ here (default a temp dir; never nba/crosswalk)"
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
# A publish run writes the tracked nba/crosswalk (the release and its manifest mirror it);
# a --no_publish run never touches the tracked tree and defaults to a fresh dir under the
# system temp dir (not R's session tempdir(), which is deleted on exit).
tracked_dir <- file.path("nba", "crosswalk")
if (!is.null(opt[["out_dir"]]) && !no_publish) {
  stop("--out_dir needs --no_publish: a publish run writes nba/crosswalk, which the release mirrors", call. = FALSE)
}
out_dir <- opt[["out_dir"]] %||%
  if (no_publish) file.path(dirname(tempdir()), basename(tempfile("nba_crosswalk_"))) else tracked_dir
if (no_publish) {
  out_abs <- normalizePath(out_dir, winslash = "/", mustWork = FALSE)
  tracked_abs <- normalizePath(tracked_dir, winslash = "/", mustWork = FALSE)
  if (out_abs == tracked_abs || startsWith(out_abs, paste0(tracked_abs, "/"))) {
    stop("--out_dir must not be the tracked nba/crosswalk folder under --no_publish", call. = FALSE)
  }
  cli::cli_alert_info("--no_publish: writing to {out_abs}")
}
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
  # reshapers.crosswalk_from_archive), carried, Fox / Yahoo kept, then gated; a build
  # error or a gate breach fails the season.
  xwalk <- xw_stage_season(y, committed_dir = committed_dir, stats_root = stats_root)
  if (nrow(xwalk) == 0) {
    cli::cli_alert_warning(
      "{Sys.time()}: no player crosswalk rows for {y}"
    )
    return(invisible(NULL))
  }

  # Before the first write, so a refused build leaves the tree and the release as they were.
  if (!no_publish) xw_check_publish(xwalk, y)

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

  xw_upsert_manifest(manifest_path, y, nrow(xwalk))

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
# One file lists every season. When a season failed or was refused, this checkout's row for
# it may be older than what the release serves, so the published manifest stays as it is.
if (!no_publish && length(failed)) {
  cli::cli_alert_warning("player crosswalk manifest not uploaded: not every season was published")
}
if (!no_publish && !length(failed)) tryCatch({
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
