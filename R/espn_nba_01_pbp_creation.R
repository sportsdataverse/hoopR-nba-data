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
  ),
  make_option(
    c("-n", "--no_upload"),
    action = "store_true",
    default = FALSE,
    help = "Write local rds/parquet only; skip the GitHub Release upload"
  )
)
opt <- parse_args(OptionParser(option_list = option_list))
options(stringsAsFactors = FALSE)
options(scipen = 999)
# The Python build publishes every dataset this script writes. Without SDV_R_UPLOAD_PBP=1 a
# manual R run neither uploads nor writes them into the tree (sdv_commit_push would commit an R
# array-order file over the Python one). --no_upload is a local dry run, so it still writes.
r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")
r_write <- r_upload_pbp || isTRUE(opt$no_upload)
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

# Optional local checkout of hoopR-nba-raw (env HOOPR_NBA_RAW_DIR). When set,
# schedules + per-game JSON are read from disk instead of raw.githubusercontent.
raw_base <- Sys.getenv(
  "HOOPR_NBA_RAW_DIR",
  unset = "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main"
)
raw_is_local <- !grepl("^http", raw_base)

# Per-game athlete lookup from the summary payload's boxscore.players tree —
# the same file the pbp parse reads, so adding names costs no extra HTTP.
espn_nba_game_athletes <- function(path) {
  empty <- data.frame(
    athlete_id = integer(0),
    athlete_display_name = character(0),
    stringsAsFactors = FALSE
  )
  gj <- tryCatch(
    jsonlite::fromJSON(path, simplifyVector = FALSE),
    error = function(e) NULL
  )
  players <- purrr::pluck(gj, "boxscore", "players", .default = list())
  out <- purrr::map_dfr(players, function(tm) {
    purrr::map_dfr(
      purrr::pluck(tm, "statistics", .default = list()),
      function(st) {
        purrr::map_dfr(
          purrr::pluck(st, "athletes", .default = list()),
          function(a) {
            data.frame(
              athlete_id = suppressWarnings(as.integer(
                purrr::pluck(a, "athlete", "id", .default = NA_character_)
              )),
              athlete_display_name = purrr::pluck(
                a,
                "athlete",
                "displayName",
                .default = NA_character_
              ),
              stringsAsFactors = FALSE
            )
          }
        )
      }
    )
  })
  if (nrow(out) == 0) {
    return(empty)
  }
  out %>%
    dplyr::filter(!is.na(.data$athlete_id)) %>%
    dplyr::distinct(.data$athlete_id, .keep_all = TRUE)
}

# --- season-level pbp repairs (hoopR #178 / #146 / #140) ----------------------
# Mirror of python/nba_data_build/repairs.py -- both pipelines move together.

# LOCF with backward fill for leading NAs (no zoo/tidyr dependency).
repair_locf <- function(x) {
  ok <- which(!is.na(x))
  if (length(ok) == 0) {
    return(x)
  }
  idx <- findInterval(seq_along(x), ok)
  out <- x[ok[pmax(idx, 1)]]
  out[idx == 0] <- x[ok[1]]
  out
}

# NBA regulation is 4 periods; the longest game ever reached 6 OTs (period
# 10). Anything above is upstream garbage (#178's "25OT" row).
REPAIR_PERIOD_MAX <- 10

repair_one_pbp_game <- function(sub) {
  # #178: a row with an impossible period borrows its period identity and
  # half/game seconds offsets from the nearest valid row in sequence order
  # (ESPN appends the re-keyed play at the END of the feed, so its feed
  # neighbour is "End of Game"); its own clock-derived quarter seconds are
  # kept, and the garbage end_* trio is pinned to the repaired start_* values.
  b <- !is.na(sub$period_number) & sub$period_number > REPAIR_PERIOD_MAX
  so <- if ("sequence_number" %in% names(sub)) {
    order(sub$sequence_number, seq_len(nrow(sub)), na.last = TRUE)
  } else {
    seq_len(nrow(sub))
  }
  if (any(b)) {
    for (cc in intersect(
      c("period_number", "period", "qtr", "period_display_value", "half", "game_half"),
      names(sub)
    )) {
      v <- sub[[cc]]
      v[b] <- NA
      v[so] <- repair_locf(v[so])
      sub[[cc]] <- v
    }
    sec_cols <- c(
      "start_quarter_seconds_remaining",
      "start_half_seconds_remaining",
      "start_game_seconds_remaining"
    )
    if (all(sec_cols %in% names(sub))) {
      for (tgt in sec_cols[2:3]) {
        off <- sub[[tgt]] - sub$start_quarter_seconds_remaining
        off[b] <- NA
        off[so] <- repair_locf(off[so])
        sub[[tgt]][b] <- sub$start_quarter_seconds_remaining[b] + off[b]
      }
      for (i in seq_along(sec_cols)) {
        end_c <- sub("^start_", "end_", sec_cols[i])
        if (end_c %in% names(sub)) {
          sub[[end_c]][b] <- sub[[sec_cols[i]]][b]
        }
      }
    }
  }
  # #146: stable-sort within period by descending game clock (existing order
  # kept for ties); rows with no clock inherit a neighbour's key.
  ck <- if ("start_quarter_seconds_remaining" %in% names(sub)) {
    as.numeric(sub$start_quarter_seconds_remaining)
  } else {
    rep(NA_real_, nrow(sub))
  }
  if (all(c("clock_minutes", "clock_seconds") %in% names(sub))) {
    fallback <- as.numeric(sub$clock_minutes) * 60 + as.numeric(sub$clock_seconds)
    ck[is.na(ck)] <- fallback[is.na(ck)]
  }
  ck <- stats::ave(ck, sub$period_number, FUN = repair_locf)
  o <- order(sub$period_number, -ck, seq_len(nrow(sub)), na.last = TRUE)
  # A "rebuilt" score is a running sum in feed order: keep each row's own
  # points and re-accumulate them in the new order (hoopR-nba-data#23).
  rebuilt <- "score_source" %in% names(sub) &&
    all(sub$score_source == "rebuilt", na.rm = TRUE)
  pts <- lapply(c(home_score = "home_score", away_score = "away_score"), function(cc) {
    diff(c(0L, sub[[cc]]))
  })
  sub <- sub[o, ]
  if (rebuilt) {
    for (cc in names(pts)) {
      sub[[cc]][] <- cumsum(pts[[cc]][o])
    }
  }
  # recompute the order-dependent columns
  if ("game_play_number" %in% names(sub)) {
    sub$game_play_number <- seq_len(nrow(sub))
  }
  laglead <- list(
    lag_qtr = c("qtr", 1L), lead_qtr = c("qtr", -1L),
    lag_half = c("half", 1L), lead_half = c("half", -1L),
    lag_game_half = c("game_half", 1L), lead_game_half = c("game_half", -1L)
  )
  for (cc in names(laglead)) {
    src <- laglead[[cc]][1]
    if (cc %in% names(sub) && src %in% names(sub)) {
      sub[[cc]] <- if (laglead[[cc]][2] == "1") {
        dplyr::lag(sub[[src]])
      } else {
        dplyr::lead(sub[[src]])
      }
    }
  }
  sub
}

repair_nba_pbp <- function(df) {
  if (nrow(df) == 0 || !all(c("game_id", "period_number") %in% names(df))) {
    return(sign_nba_game_spread(df))
  }
  bad_period_games <- unique(df$game_id[
    !is.na(df$period_number) & df$period_number > REPAIR_PERIOD_MAX
  ])
  # games whose cumulative scores are not monotone non-decreasing in stored order
  viol_games <- if (all(c("home_score", "away_score") %in% names(df))) {
    v <- df %>%
      dplyr::group_by(.data$game_id) %>%
      dplyr::summarise(
        v = any(diff(.data$home_score) < 0, na.rm = TRUE) |
          any(diff(.data$away_score) < 0, na.rm = TRUE),
        .groups = "drop"
      )
    v$game_id[v$v]
  } else {
    integer(0)
  }
  affected <- union(bad_period_games, viol_games)
  if (length(affected) > 0) {
    cli::cli_alert_info(
      "pbp repair (#178/#146): repairing {length(affected)} game{?s}: {affected}"
    )
    for (g in affected) {
      idx <- which(df$game_id == g)
      df[idx, ] <- repair_one_pbp_game(df[idx, ])
    }
  }
  # Scores are never clamped here: hoopR's helper_espn_nba_pbp() rebuilds them
  # from the scoring plays when that reproduces the official final (score_source),
  # and the retired running-max clamp rewrote the games it flags as ESPN's (it also
  # worsened 128 games in 2024). A reordered "rebuilt" game only has its running
  # sum re-accumulated in the new order. Mirrors python/nba_data_build/repairs.py.

  # #140: replace pickcenter-default spreads with real consensus closing lines
  # from the committed odds-api lookup (game_spread_available flips TRUE only
  # when a real book line was injected; games with no line keep the default).
  lk_path <- "nba/betting_lines/closing_lines_odds_api.parquet"
  spread_cols <- c(
    "game_spread", "home_team_spread", "home_favorite", "game_spread_available"
  )
  if (file.exists(lk_path) && all(spread_cols %in% names(df))) {
    lk <- arrow::read_parquet(lk_path) %>%
      dplyr::select(
        "game_id", "game_spread", "home_team_spread", "home_favorite"
      ) %>%
      dplyr::distinct(.data$game_id, .keep_all = TRUE)
    m <- match(as.numeric(df$game_id), as.numeric(lk$game_id))
    need <- (is.na(df$game_spread_available) | df$game_spread_available == FALSE)
    hit <- need & !is.na(m) & !is.na(lk$home_team_spread[m])
    if (any(hit)) {
      cli::cli_alert_info(
        "pbp repair (#140): injected closing spreads for {length(unique(df$game_id[hit]))} game{?s}"
      )
      # game_spread is ESPN's signed home line (negative = home favored, sdv-py ACC-0214): the
      # negation of the lookup's home_team_spread (the lookup's own game_spread is unsigned)
      df$game_spread[hit] <- -lk$home_team_spread[m[hit]]
      df$home_team_spread[hit] <- lk$home_team_spread[m[hit]]
      df$home_favorite[hit] <- lk$home_favorite[m[hit]]
      df$game_spread_available[hit] <- TRUE
    }
  } else if (!file.exists(lk_path)) {
    cli::cli_alert_warning(
      "pbp repair (#140): {lk_path} missing -- spread injection skipped"
    )
  }
  sign_nba_game_spread(df)
}

# ACC-0214: game_spread is ESPN's signed home line (negative = home favored) on every row, the
# negation of home_team_spread, whichever processor version built the row (older ones stored it
# unsigned). Mirrors python/nba_data_build/repairs.py::_sign_game_spread.
sign_nba_game_spread <- function(df) {
  if (all(c("game_spread", "home_team_spread") %in% names(df))) {
    signed <- !is.na(df$home_team_spread)
    df$game_spread[signed] <- -df$home_team_spread[signed]
  }
  df
}

# --- compile into play_by_play_{year}.parquet ---------
nba_pbp_games <- function(y) {
  espn_df <- data.frame()
  if (raw_is_local) {
    sched <- readRDS(file.path(
      raw_base,
      "nba/schedules/rds",
      paste0("nba_schedule_", y, ".rds")
    ))
  } else {
    sched <- hoopR:::rds_from_url(paste0(
      raw_base,
      "/nba/schedules/rds/nba_schedule_",
      y,
      ".rds"
    ))
  }
  ifelse(
    !dir.exists(file.path(sched_dir, "rds")),
    dir.create(file.path(sched_dir, "rds"), recursive = TRUE),
    FALSE
  )
  ifelse(
    !dir.exists(file.path(sched_dir, "parquet")),
    dir.create(file.path(sched_dir, "parquet"), recursive = TRUE),
    FALSE
  )
  saveRDS(sched, file.path(sched_dir, "rds", glue::glue("nba_schedule_{y}.rds")))
  arrow::write_parquet(
    sched,
    file.path(sched_dir, "parquet", glue::glue("nba_schedule_{y}.parquet"))
  )

  season_pbp_list <- sched %>%
    dplyr::filter(.data$game_json == TRUE) %>%
    dplyr::pull("game_id")

  if (length(season_pbp_list) > 0) {
    cli::cli_progress_step(
      msg = "Compiling {y} ESPN NBA pbps ({length(season_pbp_list)} games)",
      msg_done = "Compiled {y} ESPN NBA pbps!"
    )

    future::plan("multisession")
    espn_df <- furrr::future_map_dfr(
      season_pbp_list,
      function(x) {
        tryCatch(
          {
            local_path <- if (raw_is_local) {
              file.path(raw_base, "nba/json/final", paste0(x, ".json"))
            } else {
              tf <- tempfile(fileext = ".json")
              utils::download.file(
                glue::glue("{raw_base}/nba/json/final/{x}.json"),
                tf,
                quiet = TRUE,
                mode = "wb"
              )
              tf
            }
            plays <- hoopR:::helper_espn_nba_pbp(local_path)
            if (!is.null(plays) && nrow(plays) > 0) {
              lk <- espn_nba_game_athletes(local_path)
              for (i in 1:3) {
                idc <- paste0("athlete_id_", i)
                nmc <- paste0("athlete_name_", i)
                if (idc %in% colnames(plays) && nrow(lk) > 0) {
                  plays <- plays %>%
                    dplyr::left_join(
                      stats::setNames(lk, c(idc, nmc)),
                      by = idc
                    )
                } else {
                  plays[[nmc]] <- NA_character_
                }
              }
            }
            if (!raw_is_local) {
              unlink(local_path)
            }
            plays
          },
          error = function(e) NULL,
          warning = function(w) NULL
        )
      },
      .options = furrr::furrr_options(seed = TRUE)
    )

    if (!("coordinate_x" %in% colnames(espn_df)) && length(espn_df) > 1) {
      espn_df <- espn_df %>%
        dplyr::mutate(
          coordinate_x = NA_real_,
          coordinate_y = NA_real_,
          coordinate_x_raw = NA_real_,
          coordinate_y_raw = NA_real_
        )
    }

    if (!("type_abbreviation" %in% colnames(espn_df)) && length(espn_df) > 1) {
      espn_df <- espn_df %>%
        dplyr::mutate(
          type_abbreviation = NA_character_
        )
    }

    if (r_upload_pbp) {
      cli::cli_progress_step(
        msg = "Updating {y} ESPN NBA PBP GitHub Release",
        msg_done = "Updated {y} ESPN NBA PBP GitHub Release!"
      )
    } else {
      cli::cli_alert_warning(
        "Skipped the {y} ESPN NBA PBP GitHub Release upload (SDV_R_UPLOAD_PBP is not 1)"
      )
    }
  }
  if (nrow(espn_df) > 1) {
    espn_df <- repair_nba_pbp(espn_df)
    espn_df <- espn_df %>%
      dplyr::arrange(dplyr::desc(.data$game_date)) %>%
      hoopR:::make_hoopR_data(
        "ESPN NBA Play-by-Play from hoopR data repository",
        Sys.time()
      )

    # The Python build (python/nba_data_build) is the espn_nba_pbp and espn_nba_shots
    # publisher. Without SDV_R_UPLOAD_PBP=1 this R rollback path neither uploads nor writes the pbp or
    # the shots derived from it below (a committed R array-order file under nba/ would be
    # picked up by sdv_commit_push). The in-memory frame still feeds the shots step.
    # --no_upload is a local dry run, so it still writes.
    if (r_write) {
      ifelse(
        !dir.exists(file.path("nba/pbp")),
        dir.create(file.path("nba/pbp")),
        FALSE
      )
      # ifelse(!dir.exists(file.path("nba/pbp/csv")), dir.create(file.path("nba/pbp/csv")), FALSE)
      # data.table::fwrite(espn_df, file = paste0("nba/pbp/csv/play_by_play_", y, ".csv.gz"))

      ifelse(
        !dir.exists(file.path("nba/pbp/rds")),
        dir.create(file.path("nba/pbp/rds")),
        FALSE
      )
      saveRDS(espn_df, glue::glue("nba/pbp/rds/play_by_play_{y}.rds"))

      ifelse(
        !dir.exists(file.path("nba/pbp/parquet")),
        dir.create(file.path("nba/pbp/parquet")),
        FALSE
      )
      arrow::write_parquet(
        espn_df,
        paste0("nba/pbp/parquet/play_by_play_", y, ".parquet")
      )
    }

    if (!opt$no_upload && !r_upload_pbp) {
      cli::cli_alert_warning(
        "Not uploading or writing play_by_play_{y} (espn_nba_pbp): the Python build publishes it; set SDV_R_UPLOAD_PBP=1 to upload from R"
      )
    }
    if (!opt$no_upload && r_upload_pbp) {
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
        file_name = glue::glue("play_by_play_{y}"),
        sportsdataverse_type = "play-by-play data",
        release_tag = "espn_nba_pbp",
        pkg_function = "hoopR::load_nba_pbp()",
        file_types = c("rds", "csv", "parquet"),
        .token = Sys.getenv("GITHUB_PAT")
      )
    }

    # Shots are derived from the in-memory pbp frame and only ever written or uploaded, so
    # they are not built at all when the gate is off.
    if (r_write) {
      # --- Shots extraction (derived from in-memory PBP frame; no extra HTTP) ---
      shots_df <- espn_df %>%
        dplyr::filter(.data$shooting_play == TRUE) %>%
        dplyr::mutate(
          team_name = ifelse(
            .data$team_id == .data$home_team_id,
            .data$home_team_name,
            .data$away_team_name
          ),
          team_mascot = ifelse(
            .data$team_id == .data$home_team_id,
            .data$home_team_mascot,
            .data$away_team_mascot
          ),
          team_abbrev = ifelse(
            .data$team_id == .data$home_team_id,
            .data$home_team_abbrev,
            .data$away_team_abbrev
          )
        ) %>%
        dplyr::select(
          dplyr::any_of(c(
            "game_id",
            "season",
            "period_number",
            "clock_display_value",
            "team_id",
            "athlete_id_1",
            "athlete_id_2",
            "type_id",
            "type_text",
            "scoring_play",
            "score_value",
            "coordinate_x",
            "coordinate_y",
            "coordinate_x_raw",
            "coordinate_y_raw",
            "athlete_name_1",
            "athlete_name_2",
            "team_name",
            "team_mascot",
            "team_abbrev"
          ))
        )

      if (nrow(shots_df) > 0) {
        shots_df <- shots_df %>%
          hoopR:::make_hoopR_data(
            "ESPN NBA Shots from hoopR data repository",
            Sys.time()
          )

        ifelse(!dir.exists(file.path("nba/shots")), dir.create(file.path("nba/shots")), FALSE)
        ifelse(!dir.exists(file.path("nba/shots/rds")), dir.create(file.path("nba/shots/rds")), FALSE)
        ifelse(!dir.exists(file.path("nba/shots/parquet")), dir.create(file.path("nba/shots/parquet")), FALSE)
        saveRDS(shots_df, glue::glue("nba/shots/rds/shots_{y}.rds"))
        arrow::write_parquet(shots_df, glue::glue("nba/shots/parquet/shots_{y}.parquet"))

        cli::cli_progress_step(
          msg = "Updating {y} ESPN NBA Shots GitHub Release",
          msg_done = "Updated {y} ESPN NBA Shots GitHub Release!"
        )

        if (!opt$no_upload && r_upload_pbp) {
          shots_retry_rate <- purrr::rate_backoff(pause_base = 1, pause_min = 1, max_times = 5)
          purrr::insistently(
            sportsdataversedata::sportsdataverse_save,
            rate = shots_retry_rate,
            quiet = FALSE
          )(
            data_frame = shots_df,
            file_name = glue::glue("shots_{y}"),
            sportsdataverse_type = "shots data",
            release_tag = "espn_nba_shots",
            pkg_function = "hoopR::load_nba_pbp()",
            file_types = c("rds", "csv", "parquet"),
            .token = Sys.getenv("GITHUB_PAT")
          )
        }
      }
    } else {
      cli::cli_alert_warning(
        "Not building, uploading or writing shots_{y} (espn_nba_shots): the Python build publishes it; set SDV_R_UPLOAD_PBP=1 to upload from R"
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
        PBP = ifelse(.data$game_id %in% unique(espn_df$game_id), TRUE, FALSE)
      )
  } else {
    cli::cli_alert_info(
      "{length(season_pbp_list)} ESPN NBA pbps to be compiled for {y}, skipping PBP compilation"
    )
    sched$PBP <- FALSE
  }

  final_sched <- sched %>%
    dplyr::distinct() %>%
    dplyr::arrange(dplyr::desc(.data$date))

  final_sched <- final_sched %>%
    hoopR:::make_hoopR_data(
      "ESPN NBA Schedule from hoopR data repository",
      Sys.time()
    )

  # data.table::fwrite(final_sched, paste0("nba/schedules/csv/nba_schedule_", y, ".csv"))
  if (r_write) {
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
  nba_pbp_games(y)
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

rm(sched_g)
rm(sched_list)
rm(years_vec)
gcol <- gc()
