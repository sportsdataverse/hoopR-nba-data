# Parity of the R archive player crosswalk (xw_stage_season in R/nba_player_crosswalk_helpers.R:
# build, carry, Fox / Yahoo fill, gate, the stage's own wiring) against the committed
# Python-built parquet.
#
#   Rscript tests/r/player_crosswalk_parity.R --seasons 2003,2010 [--nba_root nba]
#     [--stats_root ../hoopR-nba-stats-raw/nba_stats/json] [--diff_csv diffs.csv]
#   Rscript tests/r/player_crosswalk_parity.R --seasons 2010 --candidate out/nba_player_crosswalk_2010.parquet
#
# --candidate compares a parquet the stage script wrote instead of building (one season).
# Run from the repo root. Compares every column of xw_player_schema (match_confidence within
# 1e-9, the rest exactly), the row order and the Arrow schema; prints one row per season and
# every differing row, and exits 1 when any season differs. Refuses a reference parquet that is
# untracked, has uncommitted changes or was not written by polars, so it never compares R
# against R.
suppressPackageStartupMessages(library(dplyr))
suppressPackageStartupMessages(library(optparse))
opt <- parse_args(OptionParser(option_list = list(
  make_option("--seasons", type = "character"),
  make_option("--nba_root", type = "character", default = "nba"),
  make_option("--stats_root", type = "character", default = NULL),
  make_option("--diff_csv", type = "character", default = NULL),
  make_option("--candidate", type = "character", default = NULL)
)))
source(file.path("R", "nba_player_crosswalk_helpers.R"))
stats_root <- if (is.null(opt[["stats_root"]])) xw_stats_root_default() else opt[["stats_root"]]
ref_dir <- file.path(opt[["nba_root"]], "crosswalk", "parquet")
keys <- c("espn_team_id", "espn_athlete_id")
cols <- setdiff(names(xw_player_schema), keys)

# The parquet footer's created_by string, which polars stamps "Polars (python) version ...";
# R's arrow writer stamps "parquet-cpp-arrow ...".
# shortcut: a byte search of the thrift footer, not a thrift parse; fine for these files.
written_by_polars <- function(path) {
  size <- file.info(path)$size
  con <- file(path, "rb")
  on.exit(close(con))
  seek(con, size - 8)
  footer_len <- readBin(con, "integer", n = 1, size = 4, endian = "little")
  seek(con, size - 8 - footer_len)
  footer <- readBin(con, "raw", footer_len)
  length(grepRaw("Polars (python) version", footer, fixed = TRUE)) > 0 &&
    length(grepRaw("parquet-cpp-arrow", footer, fixed = TRUE)) == 0
}

same <- function(a, b) (is.na(a) & is.na(b)) | (!is.na(a) & !is.na(b) & a == b) %in% TRUE

summary_rows <- list()
diff_rows <- list()
seasons <- as.integer(strsplit(opt[["seasons"]], ",")[[1]])
if (!is.null(opt[["candidate"]]) && length(seasons) != 1) stop("--candidate takes one season")
for (y in seasons) {
  ref <- file.path(ref_dir, glue::glue("nba_player_crosswalk_{y}.parquet"))
  tracked <- system2("git", c("ls-files", "--error-unmatch", "--", ref), stdout = FALSE, stderr = FALSE) == 0
  clean <- system2("git", c("diff", "--quiet", "HEAD", "--", ref)) == 0
  if (!tracked || !clean) stop(glue::glue("{ref} is untracked or has uncommitted changes; refusing to compare"))
  if (!written_by_polars(ref)) stop(glue::glue("{ref} was not written by polars; refusing to compare R with R"))

  if (is.null(opt[["candidate"]])) {
    r <- xw_stage_season(y, committed_dir = ref_dir, stats_root = stats_root, nba_root = opt[["nba_root"]])
    r_schema <- arrow::arrow_table(r, schema = xw_player_schema)$schema
  } else {
    cand <- arrow::read_parquet(opt[["candidate"]], as_data_frame = FALSE)
    r <- as.data.frame(cand)
    r_schema <- cand$schema
  }
  ref_tbl <- arrow::read_parquet(ref, as_data_frame = FALSE)
  py <- as.data.frame(ref_tbl)
  schema_ok <- r_schema$Equals(ref_tbl$schema)
  order_ok <- nrow(r) == nrow(py) && identical(paste(r$espn_team_id, r$espn_athlete_id),
                                               paste(py$espn_team_id, py$espn_athlete_id))
  stopifnot(!anyDuplicated(r[keys]), !anyDuplicated(py[keys]))
  j <- dplyr::full_join(
    dplyr::mutate(r, in_r = TRUE), dplyr::mutate(py, in_py = TRUE),
    by = keys, suffix = c("_r", "_py"), na_matches = "never"
  )
  both <- !is.na(j$in_r) & !is.na(j$in_py)
  differs <- vapply(cols, function(col) {
    a <- j[[paste0(col, "_r")]]
    b <- j[[paste0(col, "_py")]]
    ok <- if (col == "match_confidence") {
      (is.na(a) & is.na(b)) | (abs(a - b) <= 1e-9) %in% TRUE
    } else {
      same(a, b)
    }
    both & !ok
  }, logical(nrow(j)))
  differs <- matrix(differs, nrow = nrow(j), dimnames = list(NULL, cols))
  bad <- is.na(j$in_r) | is.na(j$in_py) | rowSums(differs) > 0
  n_by_col <- colSums(differs)
  summary_rows[[length(summary_rows) + 1]] <- tibble::tibble(
    season = y, rows_r = nrow(r), rows_py = nrow(py), only_r = sum(is.na(j$in_py)),
    only_py = sum(is.na(j$in_r)), cols_compared = length(cols) + length(keys),
    cells_differing = sum(differs),
    cols_differing = if (any(n_by_col > 0)) paste0(names(n_by_col)[n_by_col > 0], "=", n_by_col[n_by_col > 0],
                                                   collapse = ";") else "none",
    unmatched_r = sum(is.na(r$nba_player_id)), unmatched_py = sum(is.na(py$nba_player_id)),
    row_order = order_ok, schema = schema_ok
  )
  if (any(bad)) {
    diff_rows[[length(diff_rows) + 1]] <- tibble::tibble(
      season = y, espn_team_id = j$espn_team_id[bad], espn_athlete_id = j$espn_athlete_id[bad],
      side = ifelse(is.na(j$in_py[bad]), "only_r", ifelse(is.na(j$in_r[bad]), "only_py", "both")),
      cols = apply(differs[bad, , drop = FALSE], 1, function(x) paste(cols[x], collapse = ";"))
    )
  }
}
res <- dplyr::bind_rows(summary_rows)
print(as.data.frame(res), row.names = FALSE)
diffs <- dplyr::bind_rows(diff_rows)
if (nrow(diffs)) {
  print(as.data.frame(diffs), row.names = FALSE)
  if (!is.null(opt[["diff_csv"]])) data.table::fwrite(diffs, opt[["diff_csv"]])
}
ok <- nrow(diffs) == 0 && all(res$schema) && all(res$row_order)
cat(if (ok) "PARITY OK\n" else "PARITY DIFF\n")
quit(status = if (ok) 0 else 1)
