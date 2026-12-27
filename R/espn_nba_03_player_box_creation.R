rm(list = ls())
gcol <- gc()
# lib_path <- Sys.getenv("R_LIBS")
# if (!requireNamespace("pacman", quietly = TRUE)) {
#   install.packages("pacman", lib = Sys.getenv("R_LIBS"), repos = "http://cran.us.r-project.org")
# }
suppressPackageStartupMessages(suppressMessages(library(dplyr)))
suppressPackageStartupMessages(suppressMessages(library(magrittr)))
suppressPackageStartupMessages(suppressMessages(library(jsonlite)))
suppressPackageStartupMessages(suppressMessages(library(purrr)))
suppressPackageStartupMessages(suppressMessages(library(progressr)))
suppressPackageStartupMessages(suppressMessages(library(data.table)))
suppressPackageStartupMessages(suppressMessages(library(arrow)))
suppressPackageStartupMessages(suppressMessages(library(glue)))
suppressPackageStartupMessages(suppressMessages(library(optparse)))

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
  )
)
opt <- parse_args(OptionParser(option_list = option_list))
options(stringsAsFactors = FALSE)
options(scipen = 999)
# The Python build publishes every dataset this script writes. Without
# SDV_R_UPLOAD_PBP=1 a manual R run neither uploads nor writes them into the tree
# (sdv_commit_push would commit an R array-order file over the Python one).
r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")
if (nzchar(Sys.getenv("SDV_R_UPLOAD_PBP")) && !r_upload_pbp) {
  cli::cli_alert_warning(
    "SDV_R_UPLOAD_PBP is set to '{Sys.getenv('SDV_R_UPLOAD_PBP')}': only '1' enables the R upload and writes"
  )
}
# The initial upstream schedule (only game_json is read from it). With the gate off it is kept outside the
# committed tree, so sdv_commit_push does not replace the Python-built, stamped schedule with it; scripts
# 02 and 03 read it from the same place.
sched_dir <- if (r_upload_pbp) "nba/schedules" else file.path(dirname(tempdir()), "sdv_r_rollback", "nba", "schedules")
years_vec <- opt$s:opt$e
source(file.path("R", "raw_download_helper.R"))
# --- compile into player_box_{year}.parquet ---------

nba_player_box_games <- function(y) {
  espn_df <- data.frame()
  sched_file <- file.path(sched_dir, "rds", paste0("nba_schedule_", y, ".rds"))
  if (!file.exists(sched_file)) sched_file <- paste0("nba/schedules/rds/nba_schedule_", y, ".rds")
  sched <- readRDS(sched_file)

  season_player_box_list <- sched %>%
    dplyr::filter(.data$game_json == TRUE) %>%
    dplyr::pull("game_id")

  if (length(season_player_box_list) > 0) {
    cli::cli_progress_step(
      msg = "Compiling {y} ESPN NBA Player Boxscores ({length(season_player_box_list)} games)",
      msg_done = "Compiled {y} ESPN NBA Player Boxscores!"
    )

    future::plan("multisession")
    reads <- furrr::future_map(
      season_player_box_list,
      function(x) {
        raw_read(
          x,
          glue::glue("https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main/nba/json/final/{x}.json"),
          function(path) hoopR:::helper_espn_nba_player_box(path)
        )
      },
      .options = furrr::furrr_options(seed = TRUE)
    )
    # the schedule says every one of these files exists
    espn_df <- raw_bind(reads, glue::glue("player_box {y}"), absent = "fail")

    if (r_upload_pbp) {
      cli::cli_progress_step(
        msg = "Updating {y} ESPN NBA Player Boxscores GitHub Release",
        msg_done = "Updated {y} ESPN NBA Player Boxscores GitHub Release!"
      )
    } else {
      cli::cli_alert_warning(
        "Skipped the {y} ESPN NBA Player Boxscores GitHub Release upload (SDV_R_UPLOAD_PBP is not 1)"
      )
    }
  }
  if (nrow(espn_df) > 1) {
    espn_df <- espn_df %>%
      dplyr::arrange(dplyr::desc(.data$game_date)) %>%
      hoopR:::make_hoopR_data(
        "ESPN NBA Player Boxscores from hoopR data repository",
        Sys.time()
      )

    ifelse(
      !dir.exists(file.path("nba/player_box")),
      dir.create(file.path("nba/player_box")),
      FALSE
    )

    # ifelse(!dir.exists(file.path("nba/player_box/csv")), dir.create(file.path("nba/player_box/csv")), FALSE)
    # data.table::fwrite(espn_df, file = paste0("nba/player_box/csv/player_box_", y, ".csv.gz"))

    if (r_upload_pbp) {
      ifelse(
        !dir.exists(file.path("nba/player_box/rds")),
        dir.create(file.path("nba/player_box/rds")),
        FALSE
      )
      saveRDS(espn_df, glue::glue("nba/player_box/rds/player_box_{y}.rds"))

      ifelse(
        !dir.exists(file.path("nba/player_box/parquet")),
        dir.create(file.path("nba/player_box/parquet")),
        FALSE
      )
      arrow::write_parquet(
        espn_df,
        glue::glue("nba/player_box/parquet/player_box_{y}.parquet")
      )
    }

    if (r_upload_pbp) {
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
        data_frame = espn_df,
        file_name = glue::glue("player_box_{y}"),
        sportsdataverse_type = "player boxscores data",
        release_tag = "espn_nba_player_boxscores",
        pkg_function = "hoopR::load_nba_player_box()",
        file_types = c("rds", "csv", "parquet"),
        .token = Sys.getenv("GITHUB_PAT")
      )
    } else {
      cli::cli_alert_warning(
        "Not uploading player_box_{y} to espn_nba_player_boxscores: the Python build publishes it; set SDV_R_UPLOAD_PBP=1 to upload from R"
      )
    }
  }

  sched <- sched %>%
    dplyr::mutate(dplyr::across(
      dplyr::any_of(c(
        "id",
        "game_id",
        "type_id",
        "status_type_id",
        "home_id",
        "home_venue_id",
        "home_conference_id",
        "home_score",
        "away_id",
        "away_venue_id",
        "away_conference_id",
        "away_score",
        "season",
        "season_type",
        "groups_id",
        "tournament_id",
        "venue_id"
      )),
      ~ as.integer(.x)
    )) %>%
    dplyr::mutate(
      status_display_clock = as.character(.data$status_display_clock),
      game_date_time = lubridate::ymd_hm(substr(
        .data$date,
        1,
        nchar(.data$date) - 1
      )) %>%
        lubridate::with_tz(tzone = "America/New_York"),
      game_date = as.Date(substr(.data$game_date_time, 1, 10))
    )

  if (nrow(espn_df) > 0) {
    sched <- sched %>%
      dplyr::mutate(
        player_box = ifelse(
          .data$game_id %in% unique(espn_df$game_id),
          TRUE,
          FALSE
        )
      )
  } else {
    cli::cli_alert_info(
      "{length(season_player_box_list)} ESPN NBA Player Boxscores to be compiled for {y}, skipping Player Boxscores compilation"
    )
    sched$player_box <- FALSE
  }

  final_sched <- sched %>%
    dplyr::distinct() %>%
    dplyr::arrange(dplyr::desc(.data$date))

  final_sched <- final_sched %>%
    hoopR:::make_hoopR_data(
      "ESPN NBA Schedule from hoopR data repository",
      Sys.time()
    )

  if (r_upload_pbp) {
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
      data_frame = final_sched,
      file_name = glue::glue("nba_schedule_{y}"),
      sportsdataverse_type = "schedule data",
      release_tag = "espn_nba_schedules",
      pkg_function = "hoopR::load_nba_schedule()",
      file_types = c("rds", "csv", "parquet"),
      .token = Sys.getenv("GITHUB_PAT")
    )
  } else {
    cli::cli_alert_warning(
      "Not uploading nba_schedule_{y} to espn_nba_schedules: the Python build publishes it; set SDV_R_UPLOAD_PBP=1 to upload from R"
    )
  }

  # data.table::fwrite(final_sched, paste0("nba/schedules/csv/nba_schedule_", y, ".csv"))
  if (r_upload_pbp) {
    dir.create(file.path("nba", "schedules", "rds"), recursive = TRUE, showWarnings = FALSE)
    saveRDS(final_sched, glue::glue("nba/schedules/rds/nba_schedule_{y}.rds"))
    arrow::write_parquet(
      final_sched,
      glue::glue("nba/schedules/parquet/nba_schedule_{y}.parquet")
    )
  } else {
    cli::cli_alert_warning(
      "Not writing the stamped nba_schedule_{y}: it carries R's pbp and box flags and the Python build publishes the schedule; set SDV_R_UPLOAD_PBP=1 to write it from R"
    )
  }
  rm(sched)
  rm(final_sched)

  rm(espn_df)
  gc()
  return(NULL)
}

all_games <- purrr::map(years_vec, function(y) {
  nba_player_box_games(y)
  return(NULL)
})


cli::cli_progress_step(
  msg = "Compiling ESPN NBA master schedule",
  msg_done = "ESPN NBA master schedule compiled and written to disk"
)

sched_list <- list.files(path = glue::glue("nba/schedules/rds/"))
sched_g <- purrr::map_dfr(sched_list, function(x) {
  sched <- readRDS(paste0("nba/schedules/rds/", x)) %>%
    dplyr::mutate(dplyr::across(
      dplyr::any_of(c(
        "id",
        "game_id",
        "type_id",
        "status_type_id",
        "home_id",
        "home_venue_id",
        "home_conference_id",
        "home_score",
        "away_id",
        "away_venue_id",
        "away_conference_id",
        "away_score",
        "season",
        "season_type",
        "groups_id",
        "tournament_id",
        "venue_id"
      )),
      ~ as.integer(.x)
    )) %>%
    dplyr::mutate(
      status_display_clock = as.character(.data$status_display_clock),
      game_date_time = lubridate::ymd_hm(substr(
        .data$date,
        1,
        nchar(.data$date) - 1
      )) %>%
        lubridate::with_tz(tzone = "America/New_York"),
      game_date = as.Date(substr(.data$game_date_time, 1, 10))
    )
  return(sched)
})

sched_g <- sched_g %>%
  hoopR:::make_hoopR_data(
    "ESPN NBA Schedule from hoopR data repository",
    Sys.time()
  )

final_sched <- sched_g %>%
  dplyr::arrange(dplyr::desc(.data$date))

if (r_upload_pbp) {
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
    data_frame = final_sched,
    file_name = glue::glue("nba_schedule_master"),
    sportsdataverse_type = "schedule data",
    release_tag = "espn_nba_schedules",
    pkg_function = "hoopR::load_nba_schedule()",
    file_types = c("rds", "csv", "parquet"),
    .token = Sys.getenv("GITHUB_PAT")
  )
} else {
  cli::cli_alert_warning(
    "Not uploading nba_schedule_master to espn_nba_schedules: the Python build publishes it; set SDV_R_UPLOAD_PBP=1 to upload from R"
  )
}

if (r_upload_pbp) {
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
    data_frame = final_sched %>%
      dplyr::filter(.data$PBP == TRUE),
    file_name = glue::glue("nba_games_in_data_repo"),
    sportsdataverse_type = "schedule data",
    release_tag = "espn_nba_schedules",
    pkg_function = "hoopR::load_nba_schedule()",
    file_types = c("rds", "csv", "parquet"),
    .token = Sys.getenv("GITHUB_PAT")
  )
} else {
  cli::cli_alert_warning(
    "Not uploading nba_games_in_data_repo to espn_nba_schedules: the Python build publishes it; set SDV_R_UPLOAD_PBP=1 to upload from R"
  )
}

# data.table::fwrite(sched_g %>%
#                      dplyr::arrange(dplyr::desc(.data$date)), "nba/nba_schedule_master.csv")
# data.table::fwrite(sched_g %>%
#                      dplyr::filter(.data$PBP == TRUE) %>%
#                      dplyr::arrange(dplyr::desc(.data$date)), "nba/nba_games_in_data_repo.csv")

# arrow::write_parquet(sched_g %>%
#                        dplyr::arrange(dplyr::desc(.data$date)), glue::glue("nba/nba_schedule_master.parquet"))
# arrow::write_parquet(sched_g %>%
#                        dplyr::filter(.data$PBP == TRUE) %>%
#                        dplyr::arrange(dplyr::desc(.data$date)), "nba/nba_games_in_data_repo.parquet")

cli::cli_progress_message("")

rm(all_games)
rm(sched_g)
rm(final_sched)
rm(sched_list)
rm(years_vec)
gcol <- gc()
