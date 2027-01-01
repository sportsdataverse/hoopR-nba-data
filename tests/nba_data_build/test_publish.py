import subprocess
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import io, publish
from nba_data_build.config import PKG_FUNCTION, REGISTRY

_SIDECARS = ("timestamp.", "package_function.")


def _data_assets(calls):
    """Uploaded asset names minus the release sidecars."""
    return sorted(
        Path(c[3]).name
        for c in calls
        if c[:2] == ["release", "upload"] and not Path(c[3]).name.startswith(_SIDECARS)
    )


def test_publish_uploads_each_file_with_clobber(tmp_path):
    spec = REGISTRY["schedules"]  # write_tree_csv=True, not manifested
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    calls = []
    res = publish.publish_dataset(
        spec,
        2025,
        base=tmp_path,
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,  # release already exists
    )
    uploads = [c for c in calls if c[:2] == ["release", "upload"]]
    assets = _data_assets(calls)  # gh release upload <tag> <path>
    assert assets == ["nba_schedule_2025.csv", "nba_schedule_2025.parquet", "nba_schedule_2025.rds"]
    assert all("--clobber" in c for c in uploads)
    assert res["tag"] == spec.tag


def test_publish_generates_csv_on_the_fly_for_write_tree_csv_false(tmp_path):
    # team_box has no committed tree csv -- publish must still ship a plain
    # .csv release asset, built from the parquet at publish time.
    spec = REGISTRY["team_box"]
    io.write_dataset(pl.DataFrame({"game_id": [1], "team_id": [2]}), spec, 2025, base=tmp_path)
    assert not (tmp_path / "team_box" / "csv").exists()
    calls = []
    publish.publish_dataset(
        spec,
        2025,
        base=tmp_path,
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )
    uploads = [c for c in calls if c[:2] == ["release", "upload"]]
    assets = _data_assets(calls)
    assert assets == ["team_box_2025.csv", "team_box_2025.parquet", "team_box_2025.rds"]
    # the on-the-fly csv actually carries the data (not an empty placeholder).
    csv_path = next(Path(c[3]) for c in uploads if Path(c[3]).name == "team_box_2025.csv")
    assert pl.read_csv(csv_path).height == 1


def test_publish_uploads_manifest_for_manifested_datasets(tmp_path):
    spec = REGISTRY["standings"]
    io.write_dataset(pl.DataFrame({"team_id": [1]}), spec, 2025, base=tmp_path)
    calls = []
    publish.publish_dataset(
        spec,
        2025,
        base=tmp_path,
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )
    assets = _data_assets(calls)
    assert assets == [
        "nba_standings_in_data_repo.csv",
        "standings_2025.csv",
        "standings_2025.parquet",
        "standings_2025.rds",
    ]


def test_published_manifest_collapses_the_log_to_the_latest_run_per_season(tmp_path):
    spec = REGISTRY["standings"]
    io.write_dataset(pl.DataFrame({"team_id": [1]}), spec, 2024, base=tmp_path)
    io.write_dataset(pl.DataFrame({"team_id": [1]}), spec, 2025, base=tmp_path)
    io.write_dataset(pl.DataFrame({"team_id": [1, 2, 3]}), spec, 2025, base=tmp_path)  # rerun

    asset = publish._manifest_asset(spec, tmp_path)
    m = pl.read_csv(asset)
    assert m["season"].to_list() == [2024, 2025]
    assert m["row_count"].to_list() == [1, 3]


def test_publish_creates_release_when_missing(tmp_path):
    spec = REGISTRY["schedules"]
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    calls = []
    publish.publish_dataset(
        spec,
        2025,
        base=tmp_path,
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: False,
    )
    assert any(c[:2] == ["release", "create"] for c in calls)


def test_publish_stamps_the_tag_with_timestamp_and_package_function(tmp_path):
    """Every publish re-stamps the four sidecars R's sportsdataverse_save() writes."""
    spec = REGISTRY["schedules"]
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    calls = []
    publish.publish_dataset(
        spec,
        2025,
        base=tmp_path,
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )
    uploads = [c for c in calls if c[:2] == ["release", "upload"]]
    sidecars = [Path(c[3]).name for c in uploads if Path(c[3]).name.startswith(_SIDECARS)]
    assert sidecars == [
        "timestamp.txt",
        "timestamp.json",
        "package_function.txt",
        "package_function.json",
    ]
    # stamped LAST -- the timestamp must describe a finished upload
    assert [Path(c[3]).name for c in uploads][-4:] == sidecars
    assert all(c[-1] == "--clobber" and c[2] == spec.tag for c in uploads)


def test_dry_run_stamps_nothing(tmp_path):
    spec = REGISTRY["schedules"]
    io.write_dataset(pl.DataFrame({"game_id": [1]}), spec, 2025, base=tmp_path)
    calls = []
    publish.publish_dataset(
        spec, 2025, base=tmp_path, dry_run=True, runner=lambda args: calls.append(args)
    )
    assert calls == []


def test_every_registry_tag_has_a_package_function():
    """A new dataset must not publish an unnamed tag."""
    missing = sorted({s.tag for s in REGISTRY.values()} - set(PKG_FUNCTION))
    assert missing == [], f"tags with no PKG_FUNCTION entry: {missing}"


def test_no_upload_means_no_stamp(tmp_path):
    """A run that published nothing must not move the timestamp."""
    spec = REGISTRY["schedules"]  # nothing written under tmp_path
    calls = []
    publish.publish_dataset(
        spec,
        2025,
        base=tmp_path,
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )
    assert calls == []


def _standings(tmp_path):
    spec = REGISTRY["standings"]  # manifested: parquet + rds + csv + manifest
    io.write_dataset(pl.DataFrame({"team_id": [1]}), spec, 2025, base=tmp_path)
    return spec, publish._dataset_files(spec, 2025, tmp_path)


def _publish_against(monkeypatch, tmp_path, spec, listing):
    monkeypatch.setattr(publish, "_release_digests", lambda tag, repo: listing)
    calls = []
    res = publish.publish_dataset(spec, 2025, base=tmp_path, runner=calls.append)
    return res, [Path(c[3]).name for c in calls if c[:2] == ["release", "upload"]], calls


def test_unchanged_parquet_skips_season_even_though_rds_and_manifest_restamped(
    tmp_path, monkeypatch
):
    spec, files = _standings(tmp_path)
    listing = {f.name: "sha256:yesterdays-bytes" for f in files}
    pq = next(f for f in files if f.suffix == ".parquet")
    listing[pq.name] = publish._sha256(pq)
    res, uploads, calls = _publish_against(monkeypatch, tmp_path, spec, listing)
    assert res["uploaded"] == 0 and calls == []  # no upload, no sidecar stamp


def test_changed_parquet_uploads_changed_files_parquet_last_then_stamps(tmp_path, monkeypatch):
    spec, files = _standings(tmp_path)
    listing = {f.name: publish._sha256(f) for f in files}
    pq = next(f for f in files if f.suffix == ".parquet")
    rds = next(f for f in files if f.suffix == ".rds")
    listing[pq.name] = listing[rds.name] = "sha256:stale"
    res, uploads, _calls = _publish_against(monkeypatch, tmp_path, spec, listing)
    assert uploads[:2] == [rds.name, pq.name]  # csv + manifest unchanged -> skipped
    assert len(uploads) == 2 + 4 and res["uploaded"] == 2


def test_missing_sibling_uploads_even_when_parquet_matches(tmp_path, monkeypatch):
    spec, files = _standings(tmp_path)
    pq = next(f for f in files if f.suffix == ".parquet")
    _res, uploads, _calls = _publish_against(
        monkeypatch, tmp_path, spec, {pq.name: publish._sha256(pq)}
    )
    assert uploads[: len(files)][-1] == pq.name and len(uploads) == len(files) + 4


def test_no_release_creates_it_then_uploads_everything(tmp_path, monkeypatch):
    spec, files = _standings(tmp_path)
    res, uploads, calls = _publish_against(monkeypatch, tmp_path, spec, None)
    assert calls[0][:3] == ["release", "create", spec.tag]
    assert res["uploaded"] == len(files) and uploads[len(files) - 1].endswith(".parquet")


_UPLOAD = ["release", "upload", "t", "d/f.csv", "--repo", "o/r", "--clobber"]


class _GitHub:
    """Answers ``gh`` from a list of upload errors (None = it landed) and the unfinished assets."""

    def __init__(self, monkeypatch, errors, stuck=()):
        self.errors, self.stuck = iter(errors), dict(stuck)
        self.asked, self.slept = [], []
        monkeypatch.setattr(publish.subprocess, "run", self.run)
        monkeypatch.setattr(publish.time, "sleep", self.slept.append)

    def run(self, cmd, **_kwargs):
        out = ""
        if cmd[1] == "release":
            self.asked.append(cmd)
            if error := next(self.errors):
                raise subprocess.CalledProcessError(1, cmd, "", error)
        elif "DELETE" in cmd:
            del self.stuck[cmd[-1].rsplit("/", 1)[1]]
        elif "--paginate" in cmd:
            out = "".join(f"{i}\t{n}\n" for i, n in self.stuck.items())
        else:
            out = "357060675\n"
        return subprocess.CompletedProcess(cmd, 0, out, "")


@pytest.mark.parametrize(
    "args, error, tries",
    [
        (_UPLOAD, "HTTP 500 (https://api.github.com/repos/o/r/releases/assets/977485192)", 3),
        (_UPLOAD, "gh: API rate limit exceeded for user ID 1. (HTTP 403)", 1),
        (["release", "create", "t", "--repo", "o/r"], "HTTP 502", 1),
    ],
)
def test_only_an_uploads_server_error_is_repeated(monkeypatch, args, error, tries):
    """--clobber deletes first: on 2026-12-31 one 500 left a WNBA file off its release."""
    gh = _GitHub(monkeypatch, [error] * 3)
    with pytest.raises(subprocess.CalledProcessError):
        publish._gh(args)
    assert gh.asked == [["gh", *args]] * tries
    assert gh.slept == list(publish._UPLOAD_RETRY_WAITS)[: tries - 1]


def test_an_upload_that_lands_on_the_second_try_counts(monkeypatch):
    gh = _GitHub(monkeypatch, ["HTTP 502", None])
    publish._gh(_UPLOAD)
    assert gh.asked == [["gh", *_UPLOAD]] * 2


def test_a_half_uploaded_asset_is_cleared_before_the_repeat(monkeypatch):
    gh = _GitHub(monkeypatch, ["already_exists", None], stuck={"1": "f.csv", "2": "g.csv"})
    publish._gh(_UPLOAD)
    assert gh.stuck == {"2": "g.csv"}  # another file's asset is not this upload's to delete
    assert len(gh.asked) == 2 and gh.slept == []
