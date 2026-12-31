# Helpers for R/nba_13_player_crosswalk_creation.R -- sourced, not a stage.
# The R twin of python/nba_data_build/reshapers.py carry_player_ids() and
# check_player_match_rate(); keep the rule and the ceiling identical on both sides.
# xw_build_player_crosswalk() (bottom) is the twin of reshapers.crosswalk_from_archive's
# player leg; tests/r/player_crosswalk_parity.R checks it against the committed seasons.

suppressPackageStartupMessages(library(dplyr))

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
  cli::cli_alert_info(
    "player crosswalk {y}: {sum(out$match_method == 'espn_id_carry')} rows carried from the other committed seasons"
  )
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

# --- archive builder ---------------------------------------------------------
# R twin of sdv-py's player leg of _crosswalk_basketball_archive.build_archive_crosswalks
# (pinned in uv.lock): ESPN schedule + game rosters against the stats.nba JSON archive,
# matched per (game, team) block and voted into one row per ESPN athlete per team.
# The builder leaves the Fox and Yahoo legs NA; xw_fill_alt_legs() keeps the committed
# ones. Every id is character; team ids are integer.

xw_jw_floor <- 0.92
xw_team_pair_floor <- 0.5
xw_roster_pair_floor <- 5
xw_match_keys <- "game_id+team+name+jersey"

# Arrow schema of the published parquet (polars writes large_string).
xw_player_schema <- arrow::schema(
  season = arrow::int32(), espn_team_id = arrow::int32(),
  team_abbreviation = arrow::large_utf8(), player_name = arrow::large_utf8(),
  espn_athlete_id = arrow::large_utf8(), espn_full_name = arrow::large_utf8(),
  espn_jersey = arrow::large_utf8(), espn_position = arrow::large_utf8(),
  nba_player_id = arrow::large_utf8(), nba_player_name = arrow::large_utf8(),
  nba_jersey_num = arrow::large_utf8(), nba_position = arrow::large_utf8(),
  fox_athlete_id = arrow::large_utf8(), fox_player = arrow::large_utf8(),
  fox_jersey = arrow::large_utf8(), fox_position_group = arrow::large_utf8(),
  yahoo_player_id = arrow::large_utf8(), yahoo_player_name = arrow::large_utf8(),
  match_method = arrow::large_utf8(), match_confidence = arrow::float64(),
  match_keys = arrow::large_utf8(), bbref_player_id = arrow::large_utf8()
)

xw_stats_root_default <- function() {
  root <- Sys.getenv("HOOPR_NBA_STATS_RAW_ROOT")
  if (nzchar(root)) root else file.path("..", "hoopR-nba-stats-raw", "nba_stats", "json")
}

# An integer or digit-string id as character (Python's cast(Int64).cast(Utf8)); never a double.
xw_id_chr <- function(x, what) {
  if (is.integer(x)) return(as.character(x))
  if (is.character(x)) {
    if (!all(grepl("^[0-9]+$", x[!is.na(x)]))) stop(glue::glue("{what}: non-digit id strings"), call. = FALSE)
    v <- suppressWarnings(as.integer(x))
    if (any(is.na(v) & !is.na(x))) stop(glue::glue("{what}: id strings out of integer range"), call. = FALSE)
    return(as.character(v))
  }
  stop(glue::glue("{what}: expected an integer or character id, got {class(x)[1]}"), call. = FALSE)
}

xw_int_id <- function(x, what) {
  if (!is.integer(x)) stop(glue::glue("{what}: expected integer, got {class(x)[1]}"), call. = FALSE)
  x
}

# normalize_name: NFKD then drop non-ASCII (Python's encode("ascii", "ignore"), not
# stringi's Latin-ASCII, which keeps o for ø and i for the dotless i).
xw_normalize_name <- function(x) {
  x <- as.character(x)
  out <- gsub("[^\\x01-\\x7F]", "", stringi::stri_trans_nfkd(x), perl = TRUE)
  out <- tolower(out)
  out <- gsub("['`]", "", out)
  out <- gsub("[._-]", " ", out)
  out <- gsub("\\b(jr|sr|ii|iii|iv)\\b", "", out, perl = TRUE)
  out <- gsub("[^a-z ]", " ", out)
  out <- trimws(gsub("\\s+", " ", out, perl = TRUE))
  out[is.na(x)] <- ""
  out
}

# jaro_winkler(p = 0.1): Jaro with window floor(max/2) - 1 and real half-transpositions,
# plus the prefix boost (prefix capped at 4). Same float operations as the Python.
xw_jaro_winkler <- function(a, b, p = 0.1) {
  if (identical(a, b)) return(1)
  x <- utf8ToInt(a)
  y <- utf8ToInt(b)
  n1 <- length(x)
  n2 <- length(y)
  if (n1 == 0L || n2 == 0L) return(0)
  window <- max(max(n1, n2) %/% 2L - 1L, 0L)
  m1 <- logical(n1)
  m2 <- logical(n2)
  for (i in seq_len(n1)) {
    lo <- max(1L, i - window)
    hi <- min(n2, i + window)
    if (lo > hi) next
    js <- lo:hi
    j <- js[!m2[js] & y[js] == x[i]]
    if (length(j)) {
      m1[i] <- TRUE
      m2[j[1]] <- TRUE
    }
  }
  matches <- sum(m1)
  if (matches == 0L) return(0)
  half_t <- sum(x[m1] != y[m2]) / 2
  jaro <- (matches / n1 + matches / n2 + (matches - half_t) / matches) / 3
  k <- min(n1, n2, 4L)
  prefix <- 0L
  while (prefix < k && x[prefix + 1L] == y[prefix + 1L]) prefix <- prefix + 1L
  jaro + prefix * p * (1 - jaro)
}

# One block of fuzzy_match(..., exact_tiebreak = TRUE): exact name first (jersey breaks a
# multi-hit tie), then the best Jaro-Winkler >= min_confidence over the unused right rows
# (jersey breaks an equal-best tie). Greedy in left order; a blank key never matches.
xw_fuzzy_block <- function(l_key, l_jersey, r_id, r_key, r_jersey, min_confidence = xw_jw_floor) {
  nl <- length(l_key)
  r_key[is.na(r_key)] <- ""
  used <- logical(length(r_id))
  right <- rep(NA_character_, nl)
  method <- rep("unmatched", nl)
  conf <- rep(NA_real_, nl)
  pending <- integer(0)
  for (i in seq_len(nl)) {
    if (is.na(l_key[i]) || !nzchar(l_key[i])) next
    hits <- which(!used & r_key == l_key[i])
    if (!length(hits)) {
      pending <- c(pending, i)
      next
    }
    if (length(hits) > 1 && !is.na(l_jersey[i])) {
      jt <- hits[which(!is.na(r_jersey[hits]) & r_jersey[hits] == l_jersey[i])]
      if (length(jt)) hits <- jt
    }
    used[hits[1]] <- TRUE
    right[i] <- r_id[hits[1]]
    method[i] <- "exact_name"
    conf[i] <- 1
  }
  for (i in pending) {
    avail <- which(!used)
    if (!length(avail)) next
    sims <- vapply(avail, function(k) xw_jaro_winkler(l_key[i], r_key[k]), numeric(1))
    best <- max(sims)
    conf[i] <- best
    if (best < min_confidence) next
    cands <- avail[sims >= best - 1e-9]
    if (length(cands) > 1) {
      jt <- cands[which(!is.na(r_jersey[cands]) & !is.na(l_jersey[i]) & r_jersey[cands] == l_jersey[i])]
      if (length(jt)) cands <- jt
    }
    used[cands[1]] <- TRUE
    right[i] <- r_id[cands[1]]
    method[i] <- "fuzzy_jw"
  }
  list(right_id = right, match_method = method, match_confidence = conf)
}

# A normalized name's words sorted (C order), NA for fewer than two words.
xw_order_free <- function(key) {
  key <- as.character(key)
  key[is.na(key)] <- ""
  vapply(strsplit(key, " ", fixed = TRUE), function(w) {
    w <- w[nzchar(w)]
    if (length(w) < 2) NA_character_ else paste(sort(w, method = "radix"), collapse = " ")
  }, character(1))
}

# _match_name_order: an open left row takes an unused right row with the same words in
# another order when that word set belongs to exactly one open row on each side.
xw_match_name_order <- function(m, l_id, l_key, r_id, r_key) {
  open <- unique(l_id[is.na(m$right_id)])
  if (!length(open)) return(m)
  used <- m$right_id[!is.na(m$right_id)]
  lk <- xw_order_free(l_key)
  rk <- xw_order_free(r_key)
  lsel <- !is.na(l_id) & l_id %in% open & !is.na(lk)
  rsel <- !is.na(r_id) & !(r_id %in% used) & !is.na(rk)
  lcount <- table(lk[lsel])
  rcount <- table(rk[rsel])
  keys <- unique(lk[lsel])
  keys <- keys[lcount[keys] == 1 & keys %in% names(rcount) & rcount[keys] %in% 1]
  if (!length(keys)) return(m)
  found_l <- l_id[lsel][match(keys, lk[lsel])]
  found_r <- r_id[rsel][match(keys, rk[rsel])]
  # a dict in Python: the last key wins for a left id
  hit <- l_id %in% found_l
  m$right_id[hit] <- rev(found_r)[match(l_id[hit], rev(found_l))]
  m$match_method[hit] <- "name_order"
  m$match_confidence[hit] <- 1
  m
}

# vote_block_matches: match each (game, team) block, then vote one stats id per ESPN
# athlete per team. The top candidate wins on games, then exact-name games, then
# reordered-name games; a tie on all three between the top two stays unmatched.
xw_vote_block_matches <- function(left, right, min_confidence = xw_jw_floor) {
  r_rows <- split(seq_len(nrow(right)), right$block)
  l_rows <- split(seq_len(nrow(left)), left$block)
  game_pairs <- purrr::list_rbind(purrr::map(names(l_rows), function(b) {
    li <- l_rows[[b]]
    ri <- if (is.null(r_rows[[b]])) integer(0) else r_rows[[b]]
    m <- xw_fuzzy_block(left$name_key[li], left$jersey[li], right$id[ri], right$name_key[ri],
                        right$jersey[ri], min_confidence)
    m <- xw_match_name_order(m, left$id[li], left$name_key[li], right$id[ri], right$name_key[ri])
    tibble::tibble(block = b, left_id = left$id[li], right_id = m$right_id,
                   match_method = m$match_method, match_confidence = m$match_confidence)
  }))
  empty <- tibble::tibble(espn_team_id = integer(), espn_athlete_id = character(), right_id = character(),
                          match_method = character(), match_confidence = double())
  if (is.null(game_pairs) || nrow(game_pairs) == 0) return(empty)
  game_pairs <- game_pairs %>%
    dplyr::inner_join(dplyr::select(left, "block", left_id = "id", "espn_team_id"),
                      by = c("block", "left_id"), relationship = "many-to-many", na_matches = "never") %>%
    dplyr::filter(!is.na(.data$right_id))
  if (nrow(game_pairs) == 0) return(empty)
  games_seen <- dplyr::count(game_pairs, .data$espn_team_id, .data$left_id, name = "n_games")
  game_pairs %>%
    dplyr::summarise(
      n = dplyr::n(),
      n_exact = sum(.data$match_method == "exact_name"),
      n_order = sum(.data$match_method == "name_order"),
      .by = c("espn_team_id", "left_id", "right_id")
    ) %>%
    dplyr::arrange(.data$espn_team_id, .data$left_id, dplyr::desc(.data$n), dplyr::desc(.data$n_exact),
                   dplyr::desc(.data$n_order), .data$right_id) %>%
    dplyr::mutate(
      tied = dplyr::coalesce(dplyr::lead(.data$n) == .data$n & dplyr::lead(.data$n_exact) == .data$n_exact &
                               dplyr::lead(.data$n_order) == .data$n_order, FALSE),
      .by = c("espn_team_id", "left_id")
    ) %>%
    dplyr::slice_head(n = 1, by = c("espn_team_id", "left_id")) %>%
    dplyr::filter(!.data$tied) %>%
    dplyr::inner_join(games_seen, by = c("espn_team_id", "left_id")) %>%
    dplyr::transmute(
      espn_team_id = .data$espn_team_id,
      espn_athlete_id = .data$left_id,
      right_id = .data$right_id,
      match_method = dplyr::case_when(
        .data$n_exact * 2 >= .data$n ~ "exact_name",
        .data$n_order * 2 >= .data$n ~ "name_order",
        .default = "fuzzy_jw"
      ),
      match_confidence = .data$n / .data$n_games
    )
}

xw_load_json <- function(path) {
  raw <- readBin(path, "raw", file.info(path)$size)
  if (length(raw) >= 2 && raw[1] == as.raw(0x1f) && raw[2] == as.raw(0x8b)) raw <- memDecompress(raw, "gzip")
  jsonlite::parse_json(rawToChar(raw), simplifyVector = FALSE)
}

# One scalar of a parsed JSON object as character, NA when null or absent (clean it with xw_clean).
xw_raw <- function(v) if (is.null(v) || length(v) != 1 || is.list(v)) NA_character_ else as.character(v)

# xw_raw() of one key across a list of parsed JSON objects.
xw_field <- function(objs, key) vapply(objs, function(o) xw_raw(o[[key]]), character(1))

# Python's _text() over a character vector: str(value).strip(), NA when empty.
xw_clean <- function(x) {
  x <- trimws(x, whitespace = "[\\h\\v]")
  x[!is.na(x) & !nzchar(x)] <- NA_character_
  x
}

xw_result_rows <- function(payload, name) {
  if (!is.list(payload)) return(list())
  for (rs in payload[["resultSets"]]) {
    if (is.list(rs) && identical(rs[["name"]], name)) {
      headers <- unlist(rs[["headers"]])
      return(lapply(rs[["rowSet"]], function(r) stats::setNames(r, headers[seq_along(r)])))
    }
  }
  list()
}

# read_stats_archive(), the games and players frames (teams are not used by the player leg).
xw_read_stats_archive <- function(stats_root, season) {
  if (!dir.exists(stats_root)) stop(glue::glue("stats archive not found: {stats_root}"), call. = FALSE)
  box_dir <- file.path(stats_root, "boxscoretraditionalv3", season)
  if (!dir.exists(box_dir)) stop(glue::glue("no {season} box scores in the stats archive: {box_dir}"), call. = FALSE)
  box_paths <- sort(list.files(box_dir, "\\.json$", full.names = TRUE), method = "radix")
  games <- vector("list", length(box_paths))
  players <- vector("list", length(box_paths))
  unreadable <- 0L
  for (k in seq_along(box_paths)) {
    box <- tryCatch(xw_load_json(box_paths[k])[["boxScoreTraditional"]], error = function(e) NULL)
    if (!is.list(box) || is.null(box[["gameId"]])) {
      unreadable <- unreadable + 1L
      next
    }
    gid <- as.character(box[["gameId"]])
    games[[k]] <- list(nba_game_id = gid, nba_home_team_id = xw_raw(box[["homeTeamId"]]),
                       nba_away_team_id = xw_raw(box[["awayTeamId"]]))
    sides <- list()
    for (side in c("homeTeam", "awayTeam")) {
      team <- box[[side]]
      tid <- xw_clean(xw_raw(team[["teamId"]]))
      ps <- team[["players"]]
      if (is.na(tid) || !length(ps)) next
      sides[[side]] <- list(
        nba_game_id = rep(gid, length(ps)), nba_team_id = rep(tid, length(ps)),
        nba_player_id = xw_field(ps, "personId"), first = xw_field(ps, "firstName"),
        family = xw_field(ps, "familyName"), nba_jersey_num = xw_field(ps, "jerseyNum"),
        nba_position = xw_field(ps, "position")
      )
    }
    players[[k]] <- data.table::rbindlist(sides)
  }
  if (unreadable) cli::cli_alert_warning("nba {season}: {unreadable} unreadable box score files skipped")

  # Game date: boxscoresummaryv2 (the last file for an id wins), then the game log fills the rest.
  dates <- character(0)
  bad_meta <- 0L
  for (path in sort(list.files(file.path(stats_root, "boxscoresummaryv2", season), "\\.json$", full.names = TRUE),
                    method = "radix")) {
    rows <- tryCatch(xw_result_rows(xw_load_json(path), "GameSummary"), error = function(e) NULL)
    if (is.null(rows)) {
      bad_meta <- bad_meta + 1L
      next
    }
    if (!length(rows)) next
    sid <- xw_clean(xw_raw(rows[[1]][["GAME_ID"]]))
    if (!is.na(sid)) dates[[sid]] <- substr(xw_clean(xw_raw(rows[[1]][["GAME_DATE_EST"]])), 1, 10)
  }
  for (name in c("regular-season.json", "playoffs.json")) {
    path <- file.path(stats_root, "leaguegamelog", season, name)
    if (!file.exists(path)) next
    rows <- tryCatch(xw_result_rows(xw_load_json(path), "LeagueGameLog"), error = function(e) NULL)
    if (is.null(rows)) {
      bad_meta <- bad_meta + 1L
      next
    }
    # a game still dateless takes its first dated log row
    log <- data.frame(lid = xw_clean(xw_field(rows, "GAME_ID")),
                      date = substr(xw_clean(xw_field(rows, "GAME_DATE")), 1, 10))
    log <- log[!is.na(log$lid) & !is.na(log$date), ]
    log <- log[!duplicated(log$lid), ]
    need <- is.na(dates[log$lid])
    dates[log$lid[need]] <- log$date[need]
  }
  if (bad_meta) cli::cli_alert_warning("nba {season}: {bad_meta} unreadable summary / game log files skipped")

  games <- data.table::rbindlist(games)
  if (!nrow(games)) {
    games <- tibble::tibble(nba_game_id = character(), nba_home_team_id = character(), nba_away_team_id = character())
  }
  games$nba_home_team_id <- xw_clean(games$nba_home_team_id)
  games$nba_away_team_id <- xw_clean(games$nba_away_team_id)
  raw_dates <- unname(dates[games$nba_game_id])
  games$game_date <- as.Date(raw_dates, format = "%Y-%m-%d")
  bad <- !is.na(raw_dates) & is.na(games$game_date)
  if (any(bad)) {
    stop(glue::glue("nba {season}: unparseable stats game dates, e.g. {raw_dates[bad][1]}"), call. = FALSE)
  }
  players <- data.table::rbindlist(players)
  if (!nrow(players)) {
    players <- tibble::tibble(nba_game_id = character(), nba_team_id = character(), nba_player_id = character(),
                              first = character(), family = character(), nba_jersey_num = character(),
                              nba_position = character())
  }
  first <- xw_clean(players$first)
  family <- xw_clean(players$family)
  players <- tibble::tibble(
    nba_game_id = players$nba_game_id,
    nba_team_id = players$nba_team_id,
    nba_player_id = xw_clean(players$nba_player_id),
    nba_player_name = dplyr::case_when(
      is.na(first) ~ family, is.na(family) ~ first, .default = paste(first, family)
    ),
    nba_jersey_num = xw_clean(players$nba_jersey_num),
    nba_position = xw_clean(players$nba_position)
  )
  list(games = tibble::as_tibble(games), players = players)
}

# _pair_teams: stats team -> ESPN team by (date, side) co-occurrence, greedy one-to-one;
# a tie with another open candidate of either team stays unpaired.
xw_pair_teams <- function(espn_games, stats_games) {
  long <- function(df, home, away) {
    dplyr::bind_rows(
      tibble::tibble(game_date = df$game_date, side = "home", team = df[[home]]),
      tibble::tibble(game_date = df$game_date, side = "away", team = df[[away]])
    ) %>% dplyr::filter(!is.na(.data$game_date), !is.na(.data$team))
  }
  e <- dplyr::rename(long(espn_games, "home_espn_team_id", "away_espn_team_id"), espn_team_id = "team")
  s <- dplyr::rename(long(stats_games, "nba_home_team_id", "nba_away_team_id"), nba_team_id = "team")
  stopifnot(inherits(e$game_date, "Date"), inherits(s$game_date, "Date"))
  e <- dplyr::filter(e, .data$game_date %in% s$game_date)
  appearances <- dplyr::count(e, .data$espn_team_id, name = "n_espn")
  cands <- e %>%
    dplyr::inner_join(s, by = c("game_date", "side"), relationship = "many-to-many", na_matches = "never") %>%
    dplyr::count(.data$espn_team_id, .data$nba_team_id, name = "n") %>%
    dplyr::inner_join(appearances, by = "espn_team_id") %>%
    dplyr::mutate(share = .data$n / .data$n_espn) %>%
    dplyr::filter(.data$share >= xw_team_pair_floor) %>%
    dplyr::arrange(dplyr::desc(.data$n), dplyr::desc(.data$share), .data$espn_team_id, .data$nba_team_id)
  used_e <- integer(0)
  used_s <- character(0)
  for (k in seq_len(nrow(cands))) {
    ei <- cands$espn_team_id[k]
    si <- cands$nba_team_id[k]
    if (ei %in% used_e || si %in% used_s) next
    tie <- cands$n == cands$n[k] & xor(cands$espn_team_id == ei, cands$nba_team_id == si) &
      !(cands$espn_team_id %in% used_e) & !(cands$nba_team_id %in% used_s)
    if (any(tie)) next
    used_e <- c(used_e, ei)
    used_s <- c(used_s, si)
  }
  tibble::tibble(espn_team_id = used_e, nba_team_id = used_s)
}

# _pair_exhibition_by_roster: sides the date pairing left open pair on the names they share
# on one date (>= 5), one count level at a time from the highest; a tie leaves both open.
xw_pair_exhibition_by_roster <- function(pairs, espn_games, rosters, stats) {
  used_e <- pairs$espn_team_id
  used_s <- pairs$nba_team_id
  e <- tibble::tibble(
    espn_game_id = xw_id_chr(rosters$game_id, "game_rosters.game_id"),
    espn_team_id = xw_int_id(rosters$team_id, "game_rosters.team_id"),
    name = as.character(rosters$athlete_display_name)
  ) %>%
    dplyr::filter(!is.na(.data$espn_team_id), !(.data$espn_team_id %in% used_e)) %>%
    dplyr::inner_join(dplyr::select(espn_games, "espn_game_id", "game_date"), by = "espn_game_id",
                      relationship = "many-to-one", na_matches = "never")
  s <- stats$players %>%
    dplyr::select("nba_game_id", "nba_team_id", name = "nba_player_name") %>%
    dplyr::filter(!is.na(.data$nba_team_id), !(.data$nba_team_id %in% used_s)) %>%
    dplyr::inner_join(dplyr::select(stats$games, "nba_game_id", "game_date"), by = "nba_game_id",
                      relationship = "many-to-one", na_matches = "never")
  if (nrow(e) == 0 || nrow(s) == 0) return(pairs)
  e$key <- xw_normalize_name(e$name)
  s$key <- xw_normalize_name(s$name)
  e <- dplyr::filter(e, .data$key != "")
  sizes <- dplyr::summarise(e, n_espn = dplyr::n_distinct(.data$key), .by = "espn_team_id")
  shared <- dplyr::inner_join(e, dplyr::select(s, -"name"), by = c("game_date", "key"),
                              relationship = "many-to-many", na_matches = "never")
  if (nrow(shared) == 0) return(pairs)
  cands <- shared %>%
    dplyr::summarise(n = dplyr::n_distinct(.data$key), .by = c("game_date", "espn_team_id", "nba_team_id")) %>%
    dplyr::summarise(n = max(.data$n), .by = c("espn_team_id", "nba_team_id")) %>%
    dplyr::filter(.data$n >= xw_roster_pair_floor) %>%
    dplyr::inner_join(sizes, by = "espn_team_id") %>%
    dplyr::arrange(dplyr::desc(.data$n), .data$espn_team_id, .data$nba_team_id)
  added <- pairs[0, ]
  for (lvl in unique(cands$n)) {
    live <- dplyr::filter(cands, .data$n == lvl, !(.data$espn_team_id %in% used_e), !(.data$nba_team_id %in% used_s))
    keep <- live[!(live$espn_team_id %in% live$espn_team_id[duplicated(live$espn_team_id)]) &
                   !(live$nba_team_id %in% live$nba_team_id[duplicated(live$nba_team_id)]), ]
    added <- dplyr::bind_rows(added, dplyr::select(keep, "espn_team_id", "nba_team_id"))
    used_e <- c(used_e, live$espn_team_id)
    used_s <- c(used_s, live$nba_team_id)
  }
  if (nrow(added)) {
    cli::cli_alert_info("nba: {nrow(added)} team(s) paired by shared roster names")
  }
  dplyr::bind_rows(pairs, added)
}

# _franchise_team_ids: ESPN teams in the connected component of the game graph with the
# most games (exhibition sides only play each other).
xw_franchise_team_ids <- function(espn_games) {
  edges <- espn_games[!is.na(espn_games$home_espn_team_id) & !is.na(espn_games$away_espn_team_id), ]
  teams <- unique(c(edges$home_espn_team_id, edges$away_espn_team_id))
  comp <- seq_along(teams)
  h <- match(edges$home_espn_team_id, teams)
  a <- match(edges$away_espn_team_id, teams)
  repeat {
    nxt <- comp
    lo <- pmin(nxt[h], nxt[a])
    for (k in seq_along(h)) {
      nxt[h[k]] <- min(nxt[h[k]], lo[k])
      nxt[a[k]] <- min(nxt[a[k]], lo[k])
    }
    nxt <- nxt[nxt]
    if (identical(nxt, comp)) break
    comp <- nxt
  }
  games <- table(comp[h])
  if (!length(games)) return(integer(0))
  # ponytail: a tie between two equally large components takes the first; Python takes the first root seen.
  best <- as.integer(names(games)[which.max(games)])
  teams[comp == best]
}

# One season's player crosswalk, built from the archive. Writes and uploads nothing.
xw_build_player_crosswalk <- function(y, nba_root = "nba", stats_root = xw_stats_root_default(),
                                      min_confidence = xw_jw_floor) {
  schedule <- arrow::read_parquet(file.path(nba_root, "schedules", "parquet", glue::glue("nba_schedule_{y}.parquet")))
  rosters <- arrow::read_parquet(file.path(nba_root, "game_rosters", "parquet", glue::glue("game_rosters_{y}.parquet")))
  stats <- xw_read_stats_archive(stats_root, y)

  espn_games <- tibble::tibble(
    espn_game_id = xw_id_chr(schedule$game_id, "schedule.game_id"),
    game_date = schedule$game_date,
    home_espn_team_id = xw_int_id(schedule$home_id, "schedule.home_id"),
    away_espn_team_id = xw_int_id(schedule$away_id, "schedule.away_id")
  )
  stopifnot(inherits(espn_games$game_date, "Date"))
  espn_games <- espn_games[!duplicated(espn_games$espn_game_id), ]

  pairs <- xw_pair_exhibition_by_roster(xw_pair_teams(espn_games, stats$games), espn_games, rosters, stats)
  stopifnot(is.integer(pairs$espn_team_id), is.character(pairs$nba_team_id))

  # Schedule crosswalk "both" games: (ET date, home, away) with the stats sides resolved through the pairs.
  stats_keyed <- stats$games %>%
    dplyr::mutate(
      home_espn_team_id = pairs$espn_team_id[match(.data$nba_home_team_id, pairs$nba_team_id)],
      away_espn_team_id = pairs$espn_team_id[match(.data$nba_away_team_id, pairs$nba_team_id)]
    )
  matched <- dplyr::inner_join(espn_games, stats_keyed, by = c("game_date", "home_espn_team_id", "away_espn_team_id"),
                               relationship = "many-to-many", na_matches = "never") %>%
    dplyr::select("espn_game_id", "nba_game_id")

  espn <- tibble::tibble(
    espn_game_id = xw_id_chr(rosters$game_id, "game_rosters.game_id"),
    espn_team_id = xw_int_id(rosters$team_id, "game_rosters.team_id"),
    team_abbreviation = as.character(rosters$team_abbreviation),
    espn_athlete_id = xw_id_chr(rosters$athlete_id, "game_rosters.athlete_id"),
    espn_full_name = as.character(rosters$athlete_display_name),
    espn_jersey = as.character(rosters$athlete_jersey),
    espn_position = as.character(rosters$athlete_position)
  ) %>%
    dplyr::filter(!is.na(.data$espn_athlete_id), !is.na(.data$espn_team_id)) %>%
    dplyr::left_join(dplyr::select(espn_games, "espn_game_id", "game_date"), by = "espn_game_id",
                     relationship = "many-to-one", na_matches = "never")

  left <- espn %>%
    dplyr::inner_join(matched, by = "espn_game_id", relationship = "many-to-many", na_matches = "never") %>%
    dplyr::transmute(block = paste(.data$espn_game_id, .data$espn_team_id, sep = "|"),
                     espn_team_id = .data$espn_team_id, id = .data$espn_athlete_id,
                     name_key = xw_normalize_name(.data$espn_full_name), jersey = .data$espn_jersey)
  to_espn <- dplyr::select(pairs, "nba_team_id", "espn_team_id")
  stopifnot(is.character(stats$players$nba_team_id), is.character(stats$players$nba_game_id),
            is.character(matched$nba_game_id))
  right <- stats$players %>%
    dplyr::inner_join(matched, by = "nba_game_id", relationship = "many-to-many", na_matches = "never") %>%
    dplyr::inner_join(to_espn, by = "nba_team_id", relationship = "many-to-one", na_matches = "never") %>%
    dplyr::transmute(block = paste(.data$espn_game_id, .data$espn_team_id, sep = "|"), id = .data$nba_player_id,
                     name_key = xw_normalize_name(.data$nba_player_name), jersey = .data$nba_jersey_num)

  keys <- c("espn_team_id", "espn_athlete_id")
  best <- dplyr::rename(xw_vote_block_matches(left, right, min_confidence), nba_player_id = "right_id")

  latest_espn <- espn[order(espn$game_date, na.last = FALSE), ]
  latest_espn <- latest_espn[!duplicated(latest_espn[keys], fromLast = TRUE), ]
  stats_latest <- stats$players %>%
    dplyr::left_join(dplyr::select(stats$games, "nba_game_id", "game_date"), by = "nba_game_id",
                     relationship = "many-to-one", na_matches = "never") %>%
    dplyr::inner_join(to_espn, by = "nba_team_id", relationship = "many-to-one", na_matches = "never")
  stats_latest <- stats_latest[order(stats_latest$game_date, na.last = FALSE), ]
  stats_latest <- stats_latest[!duplicated(stats_latest[c("nba_player_id", "espn_team_id")], fromLast = TRUE),
                               c("nba_player_id", "espn_team_id", "nba_player_name", "nba_jersey_num", "nba_position")]
  stopifnot(is.character(best$nba_player_id), is.character(stats_latest$nba_player_id),
            is.integer(best$espn_team_id), is.integer(latest_espn$espn_team_id))

  out <- latest_espn %>%
    dplyr::left_join(best, by = keys, relationship = "one-to-one", na_matches = "never") %>%
    dplyr::left_join(stats_latest, by = c("nba_player_id", "espn_team_id"), relationship = "many-to-one",
                     na_matches = "never") %>%
    dplyr::mutate(
      season = as.integer(y),
      player_name = xw_normalize_name(.data$espn_full_name),
      match_method = dplyr::coalesce(.data$match_method, "unmatched"),
      match_keys = dplyr::if_else(is.na(.data$nba_player_id), NA_character_, xw_match_keys),
      fox_athlete_id = NA_character_, fox_player = NA_character_, fox_jersey = NA_character_,
      fox_position_group = NA_character_, yahoo_player_id = NA_character_, yahoo_player_name = NA_character_,
      bbref_player_id = NA_character_
    ) %>%
    dplyr::filter(.data$espn_team_id %in% xw_franchise_team_ids(espn_games)) %>%
    dplyr::arrange(.data$espn_team_id, !is.na(.data$espn_full_name), .data$espn_full_name, .data$espn_athlete_id)
  out[names(xw_player_schema)]
}

xw_alt_columns <- c("fox_athlete_id", "fox_player", "fox_jersey", "fox_position_group",
                    "yahoo_player_id", "yahoo_player_name")

# Keep the committed season's Fox / Yahoo player legs (filled by the Python stage from the
# alt data) where the R build leaves them NA, matched on (espn_team_id, espn_athlete_id):
# a non-NA built value wins. The player twin of reshapers.carry_fox_game_legs, but stricter:
# a duplicated committed key stops here (many-to-one), where Python drops ambiguous rows.
# While R is the fallback these columns stay as of the last Python run, and an athlete new
# to R's build gets NA there. With no committed file the columns stay as built.
xw_fill_alt_legs <- function(xwalk, y, xw_dir = "nba/crosswalk/parquet") {
  path <- file.path(xw_dir, glue::glue("nba_player_crosswalk_{y}.parquet"))
  if (!file.exists(path)) return(xwalk)
  keys <- c("espn_team_id", "espn_athlete_id")
  prev <- as.data.frame(arrow::read_parquet(path, col_select = dplyr::all_of(c(keys, xw_alt_columns))))
  ok <- is.integer(prev$espn_team_id) && is.integer(xwalk$espn_team_id) &&
    is.character(prev$espn_athlete_id) && is.character(xwalk$espn_athlete_id) &&
    all(vapply(prev[xw_alt_columns], is.character, logical(1)))
  if (!ok) stop(glue::glue("{basename(path)}: key or Fox / Yahoo column types differ from the build"), call. = FALSE)
  prev <- prev[!is.na(prev$espn_team_id) & !is.na(prev$espn_athlete_id), ]
  hit <- dplyr::left_join(xwalk[keys], prev, by = keys, relationship = "many-to-one", na_matches = "never")
  for (col in xw_alt_columns) xwalk[[col]] <- dplyr::coalesce(xwalk[[col]], hit[[col]])
  cli::cli_alert_info("player crosswalk {y}: Fox / Yahoo legs kept from {basename(path)}")
  xwalk
}

# Basketball-Reference player id by nba.com player id, the R twin of reshapers.add_bbref_ids: same list
# (python/nba_data_build/data/README.md), last column, NA where the player has no id.
xw_bbref_ids_csv <- file.path("python", "nba_data_build", "data", "nba_bbref_player_ids.csv")
xw_add_bbref_ids <- function(xwalk, path = xw_bbref_ids_csv) {
  ids <- utils::read.csv(path, colClasses = "character", na.strings = "", encoding = "UTF-8")
  stopifnot(is.character(xwalk$nba_player_id), !anyDuplicated(ids$player_id))
  xwalk$bbref_player_id <- ids$bbref_player_id[match(xwalk$nba_player_id, ids$player_id, incomparables = NA)]
  xwalk
}

# One season as the stage publishes it: build from the archive, carry ids from the other
# committed seasons, keep the committed Fox / Yahoo legs, then the unmatched gate.
# The parity script calls this too, so it checks the stage's own wiring.
xw_stage_season <- function(y, committed_dir = file.path("nba", "crosswalk", "parquet"),
                            stats_root = xw_stats_root_default(), nba_root = "nba") {
  xwalk <- xw_build_player_crosswalk(y, nba_root = nba_root, stats_root = stats_root)
  if (nrow(xwalk) == 0) return(xwalk)
  xwalk <- xw_carry_player_ids(xwalk, y, xw_dir = committed_dir)
  xwalk <- xw_fill_alt_legs(xwalk, y, xw_dir = committed_dir)
  xw_check_match_rate(xwalk, y)
  xw_add_bbref_ids(xwalk)
}

# --- publish guard -----------------------------------------------------------
# R twin of nba_data_build/publish_guard.py for this one dataset (its _compare, crosswalk
# branch), same limits: DEFAULT_SHRINK, _FREE_GAMES and MIN_COLUMN_USE. Only the distinct ids
# count: a dropped duplicate, or a row no provider matched, loses nothing.
xw_guard_shrink <- 0.01
xw_guard_free <- 2
xw_guard_min_use <- 0.01

# What `new` would lose against the published `old`, one string per problem; none = character(0).
xw_publish_problems <- function(new, old) {
  use <- vapply(old, function(x) mean(!is.na(x)), numeric(1))
  used <- names(old)[!is.na(use) & use > xw_guard_min_use]
  out <- character()
  gone <- setdiff(used, names(new))
  if (length(gone)) {
    out <- c(out, glue::glue("lost {length(gone)} published column(s): {paste(utils::head(gone, 10), collapse = ', ')}"))
  }
  emptied <- purrr::keep(intersect(used, names(new)), function(col) all(is.na(new[[col]])))
  if (length(emptied)) {
    out <- c(out, glue::glue(
      "{length(emptied)} published column(s) are now all null: {paste(utils::head(emptied, 10), collapse = ', ')}"
    ))
  }
  distinct_ids <- function(x) length(unique(x[!is.na(x)]))
  xw_big <- function(n) formatC(n, big.mark = ",", format = "d")
  for (col in intersect(grep("_id$", names(old), value = TRUE), names(new))) {
    was <- distinct_ids(old[[col]])
    now <- distinct_ids(new[[col]])
    if (was - now > max(xw_guard_shrink * was, xw_guard_free)) {
      out <- c(out, glue::glue("distinct {col} fell from {xw_big(was)} to {xw_big(now)}"))
    }
  }
  as.character(out)
}

# The published parquet of season `y`, or NULL when the release has none (404). Any other
# failed download stops: a file that cannot be read is one the new build can't be checked against.
xw_published_player_crosswalk <- function(y, tag = "nba_crosswalk") {
  name <- glue::glue("nba_player_crosswalk_{y}.parquet")
  url <- glue::glue("https://github.com/sportsdataverse/sportsdataverse-data/releases/download/{tag}/{name}")
  path <- tempfile(fileext = ".parquet")
  on.exit(unlink(path), add = TRUE)
  res <- curl::curl_fetch_disk(url, path)
  if (res$status_code == 404) return(NULL)
  if (res$status_code != 200) stop(glue::glue("{name}: HTTP {res$status_code}"), call. = FALSE)
  as.data.frame(arrow::read_parquet(path, mmap = FALSE))
}

# stop() when publishing `xwalk` would lose published data, before anything is written to the
# tree or uploaded. SDV_SKIP_PUBLISH_GUARD=1 (as in Python) publishes anyway, with a warning.
xw_check_publish <- function(xwalk, y, published = xw_published_player_crosswalk) {
  found <- tryCatch({
    old <- published(y)
    if (is.null(old)) character() else xw_publish_problems(xwalk, old)
  }, error = function(e) {
    paste("could not compare with the published file:", conditionMessage(e))
  })
  if (length(found) == 0) {
    cli::cli_alert_info("player crosswalk {y}: publish guard ok")
    return(invisible(TRUE))
  }
  text <- glue::glue("player crosswalk {y}: {paste(found, collapse = '; ')}")
  if (tolower(trimws(Sys.getenv("SDV_SKIP_PUBLISH_GUARD"))) %in% c("1", "true", "yes")) {
    cli::cli_alert_warning("{text} -- publishing anyway (SDV_SKIP_PUBLISH_GUARD is set)")
    return(invisible(FALSE))
  }
  cat(glue::glue("::error ::{text}. Not published."), "\n", sep = "")
  stop(glue::glue(
    "{text}. Not published; the release and the tree keep their current file. ",
    "If the loss is intended, rerun with SDV_SKIP_PUBLISH_GUARD=1."
  ), call. = FALSE)
}

# Upsert one season's row into the crosswalk manifest: replace that season's row (a blind
# append left duplicates), keep the column types, sort by season (nba_data_build io.py).
xw_upsert_manifest <- function(manifest_path, y, row_count, endpoint = "hoopR::nba_player_crosswalk()") {
  row <- data.frame(
    season = as.integer(y), row_count = as.integer(row_count),
    generated_at_utc = format(Sys.time(), tz = "UTC", usetz = TRUE), source_endpoint = endpoint
  )
  if (file.exists(manifest_path)) {
    old <- as.data.frame(data.table::fread(
      manifest_path,
      colClasses = c(season = "integer", row_count = "integer",
                     generated_at_utc = "character", source_endpoint = "character")
    ))
    row <- rbind(old[old$season != y, names(row)], row)
  }
  data.table::fwrite(row[order(row$season), ], manifest_path)
  invisible(manifest_path)
}
