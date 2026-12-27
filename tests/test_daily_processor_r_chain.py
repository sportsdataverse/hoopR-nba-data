"""``run_r`` in the daily processor script (``-l R``): a failed 01 or 02 stops the stages that read its schedule.

01, 02 and 03 hand the season's schedule on through the working tree, each adding its flag (``PBP``,
``team_box``, ``player_box``), and 03 publishes it. The test takes ``run_r`` out of the script and runs it in
a throw-away git repo with a fake ``Rscript`` that rewrites the schedule and fails the stage it is told to.
Same file in hoopR-mbb-data and hoopR-nba-data.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = next((Path(__file__).resolve().parents[1] / "scripts").glob("daily_*_data_processor.sh"))
LEAGUE = SCRIPT.name.split("_")[1]
BASH = shutil.which("bash")
STAGES = ["01_pbp", "02_team_box", "03_player_box", "04_rosters"]

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")

RSCRIPT = f"""#!/usr/bin/env bash
stage=$(basename "$1" _creation.R); stage=${{stage#espn_{LEAGUE}_}}
echo "$stage" >> "$RAN"
case "$stage" in 01*|02*|03*) echo "$stage" > {LEAGUE}/schedules/2027.txt; echo new > {LEAGUE}/schedules/new.txt ;; esac
[ "$stage" != "$FAILS" ]
"""


def _function(name):
    m = re.search(
        rf"^([ \t]*){name}\(\) \{{\n.*?^\1\}}\n",
        SCRIPT.read_text(encoding="utf-8"),
        flags=re.S | re.M,
    )
    assert m, f"{name} not found in {SCRIPT.name}"
    return m.group(0)


def _run(tmp_path, fails):
    schedules = tmp_path / "repo" / LEAGUE / "schedules"
    schedules.mkdir(parents=True)
    (schedules / "2027.txt").write_text("committed\n")
    rscript = tmp_path / "bin" / "Rscript"
    rscript.parent.mkdir()
    rscript.write_text(RSCRIPT, encoding="utf-8", newline="\n")
    rscript.chmod(0o755)
    driver = (
        "set -u\ngit init -q . && git add -A && git -c user.name=t -c user.email=t@t commit -qm base\n"
        "i=2027; SEASON_RC=0; R_CHAIN_FAILED=0; WP_INPUT_RC=0\n"
        + _function("discard_local")
        + _function("run_r")
        + "".join(f"run_r R/espn_{LEAGUE}_{s}_creation.R\n" for s in STAGES)
        + 'echo "SEASON_RC=$SEASON_RC WP_INPUT_RC=$WP_INPUT_RC"\n'
    )
    env = os.environ | {
        "RAN": str(tmp_path / "ran"),
        "FAILS": fails,
        "PATH": f"{rscript.parent}{os.pathsep}{os.environ['PATH']}",
    }
    r = subprocess.run(
        [BASH, "-c", driver],
        cwd=tmp_path / "repo",
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 0, r.stdout + r.stderr
    # win probabilities are never built on a schedule that was put back (men's; the NBA script has no such step)
    assert ("WP_INPUT_RC=0" in r.stdout) == (fails == "none" or LEAGUE == "nba")
    files = {p.name: p.read_text().strip() for p in schedules.iterdir()}
    return (tmp_path / "ran").read_text().split(), "SEASON_RC=0" in r.stdout, files


@pytest.mark.parametrize(
    ("fails", "ran"),
    [
        ("01_pbp", ["01_pbp", "04_rosters"]),
        ("02_team_box", ["01_pbp", "02_team_box", "04_rosters"]),
        ("03_player_box", STAGES),
    ],
)
def test_a_failed_stage_stops_the_ones_that_read_its_schedule_and_puts_the_schedule_back(
    tmp_path, fails, ran
):
    assert _run(tmp_path, fails) == (ran, False, {"2027.txt": "committed"})


def test_every_stage_runs_and_the_schedule_stays_when_none_fails(tmp_path):
    assert _run(tmp_path, "none") == (STAGES, True, {"2027.txt": "03_player_box", "new.txt": "new"})
