# Parity of the R archive player crosswalk (R/nba_player_crosswalk_helpers.R, after the
# carry) against the committed Python-built parquet, per season.
#
#   Rscript tests/r/player_crosswalk_parity.R --seasons 2003,2010 [--nba_root nba]
#     [--stats_root ../hoopR-nba-stats-raw/nba_stats/json] [--diff_csv diffs.csv]
#
# Run from the repo root. Prints one table row per season and every differing row;
# exits 1 when any season differs (rows, nba_player_id, match_method, confidence > 1e-9
# or the Arrow schema).
suppressPackageStartupMessages(library(dplyr))
suppressPackageStartupMessages(library(optparse))
opt <- parse_args(OptionParser(option_list = list(
  make_option("--seasons", type = "character"),
  make_option("--nba_root", type = "character", default = "nba"),
  make_option("--stats_root", type = "character", default = NULL),
  make_option("--diff_csv", type = "character", default = NULL)
)))
source(file.path("R", "nba_player_crosswalk_helpers.R"))
stats_root <- if (is.null(opt$stats_root)) xw_stats_root_default() else opt$stats_root
ref_dir <- file.path(opt$nba_root, "crosswalk", "parquet")
keys <- c("espn_team_id", "espn_athlete_id")

same <- function(a, b) (is.na(a) & is.na(b)) | (!is.na(a) & !is.na(b) & a == b)

summary_rows <- list()
diff_rows <- list()
for (y in as.integer(strsplit(opt$seasons, ",")[[1]])) {
  r <- xw_carry_player_ids(xw_build_player_crosswalk(y, opt$nba_root, stats_root), y, xw_dir = ref_dir)
  ref_tbl <- arrow::read_parquet(file.path(ref_dir, glue::glue("nba_player_crosswalk_{y}.parquet")),
                                 as_data_frame = FALSE)
  py <- as.data.frame(ref_tbl)
  schema_ok <- arrow::arrow_table(r, schema = xw_player_schema)$schema$Equals(ref_tbl$schema)
  stopifnot(!anyDuplicated(r[keys]), !anyDuplicated(py[keys]))
  j <- dplyr::full_join(
    dplyr::mutate(r, in_r = TRUE), dplyr::mutate(py, in_py = TRUE),
    by = keys, suffix = c("_r", "_py"), na_matches = "never"
  )
  both <- !is.na(j$in_r) & !is.na(j$in_py)
  d_id <- both & !same(j$nba_player_id_r, j$nba_player_id_py)
  d_method <- both & !same(j$match_method_r, j$match_method_py)
  d_conf <- both & !((is.na(j$match_confidence_r) & is.na(j$match_confidence_py)) |
                       (abs(j$match_confidence_r - j$match_confidence_py) <= 1e-9 %in% TRUE))
  d_conf[is.na(d_conf)] <- TRUE
  bad <- is.na(j$in_r) | is.na(j$in_py) | d_id | d_method | d_conf
  summary_rows[[length(summary_rows) + 1]] <- tibble::tibble(
    season = y, rows_r = nrow(r), rows_py = nrow(py), only_r = sum(is.na(j$in_py)),
    only_py = sum(is.na(j$in_r)), nba_player_id = sum(d_id), match_method = sum(d_method),
    match_confidence = sum(d_conf), unmatched_r = sum(is.na(r$nba_player_id)),
    unmatched_py = sum(is.na(py$nba_player_id)), schema = schema_ok
  )
  if (any(bad)) {
    diff_rows[[length(diff_rows) + 1]] <- j[bad, ] %>%
      dplyr::transmute(season = y, espn_team_id, espn_athlete_id,
                       espn_full_name = dplyr::coalesce(espn_full_name_r, espn_full_name_py),
                       nba_player_id_r, nba_player_id_py, match_method_r, match_method_py,
                       match_confidence_r, match_confidence_py)
  }
}
res <- dplyr::bind_rows(summary_rows)
print(as.data.frame(res), row.names = FALSE)
diffs <- dplyr::bind_rows(diff_rows)
if (nrow(diffs)) {
  print(as.data.frame(diffs), row.names = FALSE)
  if (!is.null(opt$diff_csv)) data.table::fwrite(diffs, opt$diff_csv)
}
ok <- nrow(diffs) == 0 && all(res$schema)
cat(if (ok) "PARITY OK\n" else "PARITY DIFF\n")
quit(status = if (ok) 0 else 1)
