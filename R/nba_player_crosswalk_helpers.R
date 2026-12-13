# Helpers for R/nba_13_player_crosswalk_creation.R -- sourced, not a stage.
# The R twin of python/nba_data_build/reshapers.py carry_player_ids() and
# check_player_match_rate(); keep the rule and the ceiling identical on both sides.

# Worst unmatched share (nba_player_id NA) a season may publish. Measured
# 2026-12-13 on the 2002-2027 release with the carry applied: worst 2006 at
# 9/532 (1.7%); before the carry 2010 was 31/546 (5.7%). Raise it only with a
# new measurement, never to pass a build. Same value as Python's
# MAX_PLAYER_UNMATCHED_SHARE.
xw_max_unmatched_share <- 0.03
# The ceiling for a season built before Nov 15 of its start year (opening-week
# builds of 2027 ran 4.2-11.1% with the carry). Same values as Python's
# MAX_PLAYER_UNMATCHED_SHARE_OPENING and OPENING_WEEKS_END.
xw_max_unmatched_share_opening <- 0.15
xw_opening_weeks_end <- "11-15"

# Fill unmatched rows from the same ESPN athlete's match in the OTHER committed
# seasons under `xw_dir`. Only matcher-paired rows are sources: a committed
# "espn_id_carry" row is never carried again. An ESPN id is carried only when
# every source season maps it to one stats id, never onto a stats id another ESPN
# athlete (or a row with no ESPN id) holds in season `y`, never when two open ESPN
# athletes would take the same stats id, and never when the athlete already holds
# a different stats id in another stint of `y`. Carried rows: match_method
# "espn_id_carry", match_keys "espn_athlete_id", the source rows' lowest confidence.
xw_carry_player_ids <- function(xwalk, y, xw_dir = "nba/crosswalk/parquet") {
  paths <- list.files(xw_dir, pattern = "^nba_player_crosswalk_[0-9]{4}\\.parquet$", full.names = TRUE)
  paths <- paths[basename(paths) != glue::glue("nba_player_crosswalk_{y}.parquet")]
  if (length(paths) == 0) return(xwalk)
  stopifnot(is.character(xwalk$espn_athlete_id), is.character(xwalk$nba_player_id))
  cols <- c("espn_athlete_id", "nba_player_id", "nba_player_name", "match_method", "match_confidence")
  prev <- purrr::map_dfr(paths, function(p) {
    f <- as.data.frame(arrow::read_parquet(p, col_select = dplyr::all_of(cols)))
    # one dtype per id, checked per file: character ids only, never coerced through numeric
    if (!is.character(f$espn_athlete_id) || !is.character(f$nba_player_id)) {
      stop(glue::glue("{basename(p)}: espn_athlete_id / nba_player_id are not character"), call. = FALSE)
    }
    f
  })
  prev <- prev %>%
    dplyr::filter(!is.na(.data$nba_player_id),
                  is.na(.data$match_method) | .data$match_method != "espn_id_carry") %>%
    dplyr::group_by(.data$espn_athlete_id) %>%
    dplyr::summarise(
      n_ids = dplyr::n_distinct(.data$nba_player_id),
      carry_id = dplyr::first(.data$nba_player_id),
      carry_name = dplyr::last(stats::na.omit(.data$nba_player_name)),
      carry_conf = if (all(is.na(.data$match_confidence))) NA_real_ else min(.data$match_confidence, na.rm = TRUE),
      .groups = "drop"
    ) %>%
    dplyr::filter(.data$n_ids == 1) %>%
    dplyr::select(-"n_ids")
  held <- xwalk %>%
    dplyr::filter(!is.na(.data$nba_player_id)) %>%
    dplyr::distinct(carry_id = .data$nba_player_id, holder = .data$espn_athlete_id)
  cand <- xwalk %>%
    dplyr::filter(is.na(.data$nba_player_id), !is.na(.data$espn_athlete_id)) %>%
    dplyr::distinct(.data$espn_athlete_id) %>%
    dplyr::inner_join(prev, by = "espn_athlete_id") %>%
    # two open ESPN athletes that would take one stats id: neither does
    dplyr::filter(dplyr::n() == 1, .by = "carry_id")
  taken <- cand %>%
    dplyr::inner_join(held, by = "carry_id", relationship = "many-to-many") %>%
    dplyr::filter(is.na(.data$holder) | .data$holder != .data$espn_athlete_id)
  split <- cand %>%
    dplyr::inner_join(dplyr::rename(held, own = "carry_id", espn_athlete_id = "holder"),
                      by = "espn_athlete_id", relationship = "many-to-many") %>%
    dplyr::filter(.data$own != .data$carry_id)
  cand <- cand %>%
    dplyr::anti_join(dplyr::bind_rows(dplyr::select(taken, "espn_athlete_id"),
                                      dplyr::select(split, "espn_athlete_id")),
                     by = "espn_athlete_id")
  if (nrow(cand) == 0) return(xwalk)
  out <- xwalk %>%
    dplyr::left_join(cand, by = "espn_athlete_id") %>%
    dplyr::mutate(
      fill = is.na(.data$nba_player_id) & !is.na(.data$carry_id),
      nba_player_id = dplyr::if_else(.data$fill, .data$carry_id, .data$nba_player_id),
      nba_player_name = dplyr::if_else(.data$fill, .data$carry_name, .data$nba_player_name),
      match_method = dplyr::if_else(.data$fill, "espn_id_carry", .data$match_method),
      match_confidence = dplyr::if_else(.data$fill, .data$carry_conf, .data$match_confidence),
      match_keys = dplyr::if_else(.data$fill, "espn_athlete_id", .data$match_keys)
    ) %>%
    dplyr::select(-"fill", -"carry_id", -"carry_name", -"carry_conf")
  cli::cli_alert_info("player crosswalk {y}: {sum(out$match_method == 'espn_id_carry')} rows carried from the other committed seasons")
  out
}

# stop() when the season's unmatched share is over the ceiling (an empty frame passes).
xw_check_match_rate <- function(xwalk, y, today = Sys.Date()) {
  n <- nrow(xwalk)
  if (n == 0) return(invisible(TRUE))
  miss <- sum(is.na(xwalk$nba_player_id))
  ceiling <- if (today < as.Date(paste0(y - 1, "-", xw_opening_weeks_end))) {
    xw_max_unmatched_share_opening
  } else {
    xw_max_unmatched_share
  }
  if (miss / n > ceiling) {
    stop(glue::glue(
      "player crosswalk {y}: {miss}/{n} rows ({round(100 * miss / n, 1)}%) have no nba_player_id, ",
      "over the {100 * ceiling}% ceiling"
    ), call. = FALSE)
  }
  invisible(TRUE)
}
