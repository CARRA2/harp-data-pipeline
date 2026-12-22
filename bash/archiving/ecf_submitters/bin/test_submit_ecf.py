import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import submit_ecf


class Node:
    def __init__(self, name):
        self.name = name
        self.variables = {}
        self.limits = {}
        self.children = {}
        self.trigger = None
        self.inlimits = []
        self.defstatus = None

    def add_suite(self, name):
        return self.add_family(name)

    def add_family(self, name):
        child = Node(name)
        self.children[name] = child
        return child

    add_task = add_family

    def add_variable(self, name, value):
        self.variables[name] = value

    def add_limit(self, name, value):
        self.limits[name] = value

    def add_inlimit(self, value):
        self.inlimits.append(value)

    def add_trigger(self, value):
        self.trigger = value

    def add_defstatus(self, value):
        self.defstatus = value

    def save_as_defs(self, path):
        Path(path).write_text("definition", encoding="utf-8")


FAKE_EC = SimpleNamespace(
    Defs=lambda: Node("defs"), InLimit=lambda *args: args, DState=SimpleNamespace(suspended="suspended"),
)


@pytest.fixture(autouse=True)
def default_stream(monkeypatch, tmp_path):
    monkeypatch.setenv("ECFPROJ_STREAMS", "no-ar-pa")
    monkeypatch.setenv("SCRATCH", str(tmp_path))


def settings(*args):
    return submit_ecf.resolve_settings(submit_ecf.build_argument_parser().parse_args(args))


def test_reference_selection_and_periods():
    config = settings(
        "--period-start", "200701", "--period-end", "200712",
        "--daily-means-an", "--monthly-means-an", "--params-sfc", "167",
        "--max-period-batches", "2", "--dbase", "marsscratch", "--expver", "0002",
    )
    defs, batch_count = submit_ecf.build_suite(config, FAKE_EC)
    suite = defs.children["carra2_selected_200701_200712"]
    assert batch_count == 0
    assert suite.limits["period_batches"] == 2
    assert suite.variables["CARRA_PIPE_AN_SFC"] == "167"
    assert suite.variables["CARRA_PIPE_AN_SOL"] == "260199/260644"
    assert suite.variables["CARRA_MARS_EXPVER"] == "0002"
    assert suite.variables["DBASE"] == "marsscratch"
    assert list(suite.children) == [f"2007{month:02d}" for month in range(1, 13)]
    for period, family in suite.children.items():
        assert family.variables["CARRA_PERIOD"] == period
        assert family.inlimits == [("period_batches", "", 1, True, False)]
        stream = family.children["pan_arctic"]
        assert set(stream.children) == {"daily", "monthly", "archive"}
        assert set(stream.children["daily"].children) == {"daily_mean_an_insta_sfc"}
        assert set(stream.children["monthly"].children) == {"monthly_means_an_insta_SFC"}
        assert stream.children["monthly"].children["monthly_means_an_insta_SFC"].trigger == (
            "../daily/daily_mean_an_insta_sfc == complete"
        )
        archive = stream.children["archive"].children
        assert archive["archive_daily_mean_an"].trigger == "(../daily/daily_mean_an_insta_sfc == complete)"
        assert archive["archive_monthly_mean_an"].trigger == "(../monthly/monthly_means_an_insta_SFC == complete)"


def test_all_selects_supported_tasks():
    config = settings("-p", "202001", "--all")
    defs, batch_count = submit_ecf.build_suite(config, FAKE_EC)
    stream = defs.children["carra2_selected_202001"].children["202001"].children["pan_arctic"]
    assert set(config["processing"]) == {
        "daily-sums", "monthly-sums", "daily-means-analysis", "daily-means-forecast",
        "monthly-means-analysis", "daily-minmax", "monthly-minmax",
    }
    assert set(stream.children) == {"daily", "monthly", "archive"}
    assert set(stream.children["daily"].children) == {
        "daily_mean_an_insta_hl", "daily_mean_an_insta_pl",
        "daily_mean_an_insta_sfc", "daily_mean_an_insta_ml",
        "daily_mean_fc_sfc", "daily_minmax_fc_sfc",
        *(f"daily_sum_fc_sfc_batch{i}" for i in range(1, batch_count + 1)),
    }
    assert set(stream.children["monthly"].children) == {
        "monthly_means_an_insta_HL", "monthly_means_an_insta_PL",
        "monthly_means_an_insta_SFC", "monthly_means_an_insta_ML",
        "monthly_minmax", "monthly_means_of_daily_sums",
    }
    archive = stream.children["archive"].children
    assert set(archive) == {
        "archive_daily_mean_an", "archive_daily_mean_fc", "archive_daily_minmax_fc",
        "archive_daily_sums_fc", "archive_monthly_mean_an", "archive_monthly_minmax_fc",
        "archive_monthly_daysum_fc",
    }
    assert archive["archive_daily_mean_fc"].trigger == "(../daily/daily_mean_fc_sfc == complete)"
    assert archive["archive_daily_minmax_fc"].trigger == "(../daily/daily_minmax_fc_sfc == complete)"
    assert archive["archive_monthly_minmax_fc"].trigger == "(../monthly/monthly_minmax == complete)"
    assert archive["archive_monthly_daysum_fc"].trigger == "(../monthly/monthly_means_of_daily_sums == complete)"
    assert archive["archive_daily_mean_an"].trigger == " and ".join(
        f"(../daily/daily_mean_an_insta_{level} == complete)" for level in ("hl", "pl", "sfc", "ml")
    )
    assert archive["archive_monthly_mean_an"].trigger == " and ".join(
        f"(../monthly/monthly_means_an_insta_{level} == complete)" for level in ("HL", "PL", "SFC", "ML")
    )
    assert archive["archive_daily_sums_fc"].trigger == " and ".join(
        f"(../daily/daily_sum_fc_sfc_batch{i} == complete)" for i in range(1, batch_count + 1)
    )
    assert batch_count > 0


def test_all_overrides_yaml_and_combines_with_explicit_selections(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text("period: '202001'\nprocessing: [monthly-sums]\n", encoding="utf-8")
    config = settings("--from-yaml", str(path), "--all", "--daily-sums", "--processing", "daily-minmax")
    assert config["processing"] == list(submit_ecf.PROCESSING)
    assert settings("-p", "202001", "--all", "--params-sfc", "167")["levels"] == ["sfc"]


def test_selected_definition_with_ecflow(monkeypatch, tmp_path):
    ec = pytest.importorskip("ecflow")
    monkeypatch.setenv("ECFPROJ_STREAMS", "no-ar-pa")
    config = settings(
        "--period-start", "200701", "--period-end", "200712",
        "--daily-means-an", "--monthly-means-an", "--params-sfc", "167",
        "--max-period-batches", "2", "--dbase", "marsscratch", "--expver", "0002",
    )
    defs, _ = submit_ecf.build_suite(config, ec)
    assert not defs.check()
    output = tmp_path / "suite.def"
    defs.save_as_defs(str(output))
    lines = [line.strip() for line in output.read_text(encoding="utf-8").splitlines()]
    assert "suite carra2_selected_200701_200712" in lines
    assert "limit period_batches 2" in lines
    assert "edit CARRA_PIPE_AN_SFC '167'" in lines
    assert "edit CARRA_MARS_EXPVER '0002'" in lines
    assert "edit DBASE 'marsscratch'" in lines
    for month in range(1, 13):
        assert f"family 2007{month:02d}" in lines
    assert lines.count("family pan_arctic") == 12
    assert lines.count("task daily_mean_an_insta_sfc") == 12
    assert lines.count("task monthly_means_an_insta_SFC") == 12
    assert lines.count("trigger ../daily/daily_mean_an_insta_sfc == complete") == 12
    assert lines.count("task archive_daily_mean_an") == 12
    assert lines.count("task archive_monthly_mean_an") == 12


def test_all_triggers_with_ecflow():
    ec = pytest.importorskip("ecflow")
    defs, _ = submit_ecf.build_suite(settings("-p", "202001", "--all"), ec)
    assert not defs.check()


def test_monthly_only_and_batches():
    config = settings("-p", "201912", "--daily-sums", "--monthly-sums", "--params-acc", "47,146,169", "-b", "7")
    defs, batches = submit_ecf.build_suite(config, FAKE_EC)
    suite = defs.children["carra2_selected_201912"]
    stream = suite.children["201912"].children["pan_arctic"]
    assert batches == 3
    assert suite.variables["CARRA_PAR_FC_ACC_batch2"] == "146"
    assert stream.children["monthly"].children["monthly_means_of_daily_sums"].trigger == (
        "((../daily/daily_sum_fc_sfc_batch1 == complete) and (../daily/daily_sum_fc_sfc_batch2 == complete)"
        " and (../daily/daily_sum_fc_sfc_batch3 == complete))"
    )
    config = settings("-p", "202001", "--monthly-means-an", "--params-sfc", "167")
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    stream = defs.children["carra2_selected_202001"].children["202001"].children["pan_arctic"]
    assert "daily" not in stream.children
    assert stream.children["monthly"].children["monthly_means_an_insta_SFC"].trigger is None
    assert stream.children["archive"].children["archive_monthly_mean_an"].trigger == (
        "(../monthly/monthly_means_an_insta_SFC == complete)"
    )


def test_daily_only_creates_archive_tasks():
    config = settings("-p", "202001", "--daily-means-an", "--params-hl", "130")
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    stream = defs.children["carra2_selected_202001"].children["202001"].children["pan_arctic"]
    assert set(stream.children) == {"daily", "archive"}
    assert stream.children["archive"].children["archive_daily_mean_an"].trigger == (
        "(../daily/daily_mean_an_insta_hl == complete)"
    )


def work_entry(period, origin, stream, kind, level, processing, params):
    return {
        "period": period, "origin": origin, "stream": stream,
        "type": kind, "levtype": level, "processing": processing, "params": params,
    }


@pytest.fixture
def worklist_file(tmp_path):
    rows = [
        work_entry("202201", "no-ar-cw", "dame", "an", "sfc", "mean", ["167", "263006"]),
        work_entry("202201", "no-ar-cw", "moda", "an", "sfc", "mean", ["167", "31"]),
        work_entry("202201", "no-ar-cw", "moda", "an", "pl", "mean", ["130"]),
        work_entry("202201", "no-ar-cw", "dame", "fc", "sfc", "min_max", ["201", "49"]),
        work_entry("202201", "no-ar-cw", "moda", "fc", "sfc", "min_max", ["202"]),
        work_entry("202201", "no-ar-cw", "dame", "fc", "sfc", "sum", ["47"]),
        work_entry("202201", "no-ar-cw", "moda", "fc", "sfc", "mean_of_daily_sums", ["146"]),
        work_entry("202201", "no-ar-cw", "moda", "an", "sol", "mean", ["260644"]),
        work_entry("202203", "no-ar-ce", "dame", "fc", "sfc", "mean", ["260648"]),
    ]
    path = tmp_path / "worklist.json"
    path.write_text(json.dumps(rows), encoding="utf-8")
    return path


def test_worklist_builds_per_period_and_origin_tasks(worklist_file):
    config = settings("--worklist", str(worklist_file), "-b", "2")
    assert config["periods"] == ["202201", "202203"]
    assert config["streams"] == ["no-ar-cw", "no-ar-ce"]
    assert any("parameter 49" in warning for warning in config["worklist_warnings"])
    assert any("sol" in warning for warning in config["worklist_warnings"])
    assert any("also processes monthly parameters" in warning for warning in config["worklist_warnings"])
    defs, batch_count = submit_ecf.build_suite(config, FAKE_EC)
    suite = defs.children["carra2_selected_202201_202203"]
    assert set(suite.children["202201"].children) == {"west"}
    assert set(suite.children["202203"].children) == {"east"}
    west = suite.children["202201"].children["west"].children
    daily, monthly, archive = (west[name].children for name in ("daily", "monthly", "archive"))
    assert daily["daily_mean_an_insta_sfc"].variables["CARRA_PIPE_AN_SFC"] == "167/260649/31"
    assert monthly["monthly_means_an_insta_SFC"].variables["CARRA_MONTHLY_AN_SFC_PARAMS"] == "167/31"
    assert archive["archive_daily_mean_an"].variables["CARRA_PIPE_AN_SFC"] == "167/260649"
    assert archive["archive_monthly_mean_an"].variables["CARRA_PIPE_AN_SFC"] == "167/31"
    assert archive["archive_daily_mean_an"].variables["CARRA_SELECTED_LEVELS"] == "sfc"
    assert archive["archive_monthly_mean_an"].variables["CARRA_SELECTED_LEVELS"] == "pl sfc"
    assert monthly["monthly_means_an_insta_PL"].trigger is None
    assert daily["daily_minmax_fc_sfc"].variables["CARRA_PIPE_FC_SFC_MM"] == "201/202"
    assert monthly["monthly_minmax"].variables["CARRA_SELECTED_FC_SFC"] == "202"
    assert archive["archive_daily_minmax_fc"].variables["CARRA_SELECTED_FC_SFC"] == "201"
    assert west["daily"].variables["CARRA_PIPE_FC_ACC"] == "47/146"
    assert batch_count == 2
    assert archive["archive_daily_sums_fc"].variables["CARRA_PIPE_FC_ACC"] == "47"
    assert archive["archive_monthly_daysum_fc"].variables["CARRA_PIPE_FC_ACC"] == "146"
    east = suite.children["202203"].children["east"].children
    assert set(east) == {"daily", "archive"}
    assert east["daily"].children["daily_mean_fc_sfc"].variables["CARRA_PIPE_FC_SFC_IN"] == "260648"


@pytest.mark.parametrize(("extra", "expected"), [
    (("--period-start", "202202"), ["202203"]),
    (("--period-end", "202202"), ["202201"]),
    (("--period-range", "202201:202202"), ["202201"]),
    (("--period", "202203"), ["202203"]),
    (("--streams", "no-ar-ce"), ["202203"]),
])
def test_worklist_filters(worklist_file, extra, expected):
    config = settings("--worklist", str(worklist_file), *extra)
    assert config["periods"] == expected


def test_worklist_rejects_conflicting_options_and_empty_selection(worklist_file):
    for extra in (
        ("--daily-sums",), ("--all",), ("--params-sfc", "167"),
        ("--param-levels", "sfc"), ("--period-range", "202201:"),
        ("--period-start", "202204"),
    ):
        with pytest.raises(ValueError):
            settings("--worklist", str(worklist_file), *extra)


def test_worklist_rejects_invalid_entries(tmp_path):
    path = tmp_path / "bad.json"
    for row in (
        {"period": "202213", "origin": "no-ar-cw"},
        work_entry("202201", "bad-origin", "dame", "an", "sfc", "mean", ["167"]),
        work_entry("202201", "no-ar-cw", "dame", "an", "sfc", "mean", ["167;bad"]),
        work_entry("202201", "no-ar-cw", "dame", "an", "sfc", "mean", []),
    ):
        path.write_text(json.dumps([row]), encoding="utf-8")
        with pytest.raises(ValueError, match="worklist entry"):
            settings("--worklist", str(path))


def test_worklist_yaml_and_duplicate_entries(tmp_path):
    row = work_entry("202201", "no-ar-cw", "dame", "an", "sfc", "mean", ["167", "167"])
    path = tmp_path / "worklist.json"
    path.write_text(json.dumps([row, row]), encoding="utf-8")
    config_path = tmp_path / "settings.yaml"
    config_path.write_text(
        f"worklist: {json.dumps(str(path))}\nperiod_start: '202201'\n", encoding="utf-8",
    )
    config = settings("--from-yaml", str(config_path))
    assert config["worklist"]["202201"]["no-ar-cw"]["daily-means-analysis"]["AN_SFC"] == ["167"]


def test_worklist_warnings_are_printed(worklist_file, monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "ecflow", FAKE_EC)
    assert submit_ecf.main(["--worklist", str(worklist_file), "--dry-run"]) == 0
    errors = capsys.readouterr().err
    assert "WARNING: Skipped unsupported parameter 49" in errors
    assert "WARNING: Skipped unsupported" in errors


def test_worklist_rejects_malformed_json(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError):
        settings("--worklist", str(path))


def test_example_worklist_selects_supported_products():
    example = Path(__file__).resolve().parents[4] / "gaps_no-ar-cw_2022.json"
    config = settings("--worklist", str(example), "--period", "202201")
    products = config["worklist"]["202201"]["no-ar-cw"]
    assert products["daily-minmax"]["FC_SFC_MM"] == ["201", "202"]
    assert "173" in products["daily-means-analysis"]["AN_SFC"]
    assert "260649" in products["daily-means-analysis"]["AN_SFC"]
    assert any("precipitation_type" in warning for warning in config["worklist_warnings"])
    assert any("moda/fc/sfc/mean" in warning for warning in config["worklist_warnings"])


def test_worklist_triggers_with_ecflow(worklist_file):
    ec = pytest.importorskip("ecflow")
    defs, _ = submit_ecf.build_suite(settings("--worklist", str(worklist_file)), ec)
    assert not defs.check()


@pytest.mark.parametrize("arguments", [
    ("-p", "202013", "--daily-sums"),
    ("--period-range", "202002:202001", "--daily-sums"),
    ("-p", "202001", "--daily-sums", "-b", "0"),
    ("-p", "202001", "--monthly-sums", "--override", "fc-unknown", "1"),
    ("-p", "202001", "--daily-sums", "--params-acc", "47//146"),
    ("-p", "202001", "--monthly-minmax", "--params-fc-sfc", "228029"),
])
def test_invalid_settings(arguments):
    with pytest.raises(ValueError):
        settings(*arguments)


def test_yaml_cli_precedence(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text(
        "period: '202001'\nprocessing: [monthly-means-analysis]\n"
        "parameter_overrides:\n  an-sfc: '31'\nmax_period_batches: 2\n"
        "queue: normal\nparallel_limit: 4\n",
        encoding="utf-8",
    )
    config = settings("--from-yaml", str(path), "--params-sfc", "167", "--max-period-batches", "3")
    assert config["periods"] == ["202001"]
    assert config["params"]["AN_SFC"] == "167"
    assert config["levels"] == ["sfc"]
    assert config["max_period_batches"] == 3
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    suite = defs.children["carra2_selected_202001"]
    assert suite.variables["QUEUE"] == "normal"
    assert suite.limits["par"] == 4


def test_sol_parameter_override_is_passed_without_selecting_sol_task():
    config = settings("-p", "202001", "--daily-means-an", "--params-sol", "260644")
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    suite = defs.children["carra2_selected_202001"]
    stream = suite.children["202001"].children["pan_arctic"]
    assert suite.variables["CARRA_PIPE_AN_SOL"] == "260644"
    assert "daily_mean_an_sol" not in stream.children["daily"].children


def test_sfc_output_directory_is_resolved_at_submission(monkeypatch, tmp_path):
    config = settings("-p", "202001", "--daily-means-an", "--params-sfc", "167")
    assert config["means_output"] == str(tmp_path / "mars-pull" / "carra2")
    output = tmp_path / "selected-output"
    config = settings("-p", "202001", "--daily-means-an", "--means-output", str(output))
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    assert defs.children["carra2_selected_202001"].variables["MEANS_OUTPUT"] == str(output)
    monkeypatch.delenv("SCRATCH")
    with pytest.raises(ValueError, match="means-output"):
        settings("-p", "202001", "--daily-means-an")
    with pytest.raises(ValueError, match="means-output"):
        settings("-p", "202001", "--monthly-means-an", "--params-sfc", "167")
    with pytest.raises(ValueError, match="means-output"):
        settings("-p", "202001", "--daily-means-an", "--monthly-means-an", "--params-hl", "130")
    with pytest.raises(ValueError, match="means-output"):
        settings("-p", "202001", "--daily-means-an", "--params-hl", "130")
    with pytest.raises(ValueError, match="absolute output directory"):
        settings("-p", "202001", "--daily-means-an", "--means-output", "relative")


def test_monthly_sfc_threshold_yaml_and_cli(tmp_path):
    selection = tmp_path / "selection.yaml"
    selection.write_text(
        "period: '200702'\nprocessing: [monthly-means-analysis]\n"
        "parameter_overrides:\n  an-sfc: '167'\nmin_monthly_days: 26\n",
        encoding="utf-8",
    )
    config = settings("--from-yaml", str(selection))
    assert config["min_monthly_days"] == 26
    config = settings("--from-yaml", str(selection), "--min-monthly-days", "27")
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    assert defs.children["carra2_selected_200702"].variables["MAXDAY_MMEANS"] == "27"
    for minimum in ("0", "-1"):
        with pytest.raises(ValueError, match="positive integer"):
            settings("--from-yaml", str(selection), "--min-monthly-days", minimum)


def test_means_output_yaml_and_cli_precedence(monkeypatch, tmp_path):
    monkeypatch.setenv("MEANS_OUTPUT_FAC2", str(tmp_path / "legacy-data"))
    config = settings("-p", "202001", "--monthly-means-an")
    assert config["means_output"] == str(tmp_path / "mars-pull" / "carra2")
    selection = tmp_path / "selection.yaml"
    selection.write_text(
        f"period: '202001'\nprocessing: [monthly-means-analysis]\nmeans_output: {tmp_path / 'yaml-data'}\n",
        encoding="utf-8",
    )
    assert settings("--from-yaml", str(selection))["means_output"] == str(tmp_path / "yaml-data")
    config = settings("--from-yaml", str(selection), "--means-output", str(tmp_path / "selected-data"))
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    assert defs.children["carra2_selected_202001"].variables["MEANS_OUTPUT"] == str(tmp_path / "selected-data")


def test_project_directory_is_used_by_server_jobs_and_templates(monkeypatch, tmp_path):
    project = tmp_path / "server-visible-project"
    ecf_dir = project / "share" / "ecf"
    config_dir = project / "share" / "config"
    ecf_dir.mkdir(parents=True)
    config_dir.mkdir(parents=True)
    (ecf_dir / "sbatch.means.h").write_text("header", encoding="utf-8")
    (config_dir / "config.means").write_text("config", encoding="utf-8")
    monkeypatch.delenv("MEANS_TOOLS_DIR", raising=False)
    config = settings("-p", "202001", "--monthly-means-an", "--ecfproj-lib", str(project))
    defs, _ = submit_ecf.build_suite(config, FAKE_EC)
    suite = defs.children["carra2_selected_202001"]
    assert suite.variables["ECFPROJ_LIB"] == str(project)
    assert suite.variables["ECF_FILES"] == str(ecf_dir)
    assert suite.variables["ECF_INCLUDE"] == str(ecf_dir)
    assert suite.variables["MEANS_SCR"] == str(project / "bin")
    assert suite.variables["MEANS_TOOLS_DIR"] == str(project.parent.parent.parent / "bin")


def test_project_directory_yaml_and_cli_precedence(tmp_path):
    project = tmp_path / "project"
    (project / "share" / "ecf").mkdir(parents=True)
    (project / "share" / "config").mkdir(parents=True)
    (project / "share" / "ecf" / "sbatch.means.h").write_text("header", encoding="utf-8")
    (project / "share" / "config" / "config.means").write_text("config", encoding="utf-8")
    yaml_file = tmp_path / "settings.yaml"
    yaml_file.write_text(
        f"period: '202001'\nprocessing: [monthly-means-analysis]\necfproj_lib: '{project}'\n",
        encoding="utf-8",
    )
    assert settings("--from-yaml", str(yaml_file))["ecfproj_lib"] == str(project)
    assert settings("--from-yaml", str(yaml_file), "--ecfproj-lib", str(submit_ecf.LIB))["ecfproj_lib"] == str(submit_ecf.LIB)
    with pytest.raises(ValueError, match="absolute project directory"):
        settings("-p", "202001", "--monthly-means-an", "--ecfproj-lib", "relative/path")
    with pytest.raises(ValueError, match="configuration header"):
        settings("-p", "202001", "--monthly-means-an", "--ecfproj-lib", str(tmp_path / "missing"))


@pytest.mark.parametrize("suspended", [False, True])
def test_submission_lifecycle(monkeypatch, tmp_path, capsys, suspended):
    calls = []

    class Client:
        def __init__(self, host, port):
            calls.append(("connect", host, port))

        def load(self, defs, force):
            assert defs.children["carra2_selected_202001"].defstatus == ("suspended" if suspended else None)
            calls.append(("load", force))

        def suspend(self, path):
            calls.append(("suspend", path))

        def begin_suite(self, path, force):
            calls.append(("begin", path, force))

        def resume(self, path):
            calls.append(("resume", path))

    fake = SimpleNamespace(Defs=FAKE_EC.Defs, InLimit=FAKE_EC.InLimit, DState=FAKE_EC.DState, Client=Client)
    monkeypatch.setitem(sys.modules, "ecflow", fake)
    monkeypatch.setattr(submit_ecf, "prepare_submission", lambda config, count: calls.append(("prepare", count)))
    output = tmp_path / "suite.def"
    result = submit_ecf.main([
        "-p", "202001", "--monthly-means-an", "--ecf-host", "example", "--ecf-port", "3141",
        "--force", "--output-def", str(output),
        *(["--suspended"] if suspended else []),
    ])
    assert result == 0
    assert output.read_text(encoding="utf-8") == "definition"
    assert calls == [
        ("prepare", 0), ("connect", "example", "3141"), ("load", True),
        ("suspend", "/carra2_selected_202001"),
        ("begin", "/carra2_selected_202001", True),
        *([] if suspended else [("resume", "/carra2_selected_202001")]),
    ]
    assert ("(suspended)" in capsys.readouterr().out) == suspended


def test_suspended_yaml_and_validation(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text(
        "period: '202001'\nprocessing: [monthly-sums]\nsuspended: true\n", encoding="utf-8",
    )
    assert settings("--from-yaml", str(path))["suspended"] is True
    defs, _ = submit_ecf.build_suite(settings("--from-yaml", str(path)), FAKE_EC)
    assert defs.children["carra2_selected_202001"].defstatus == "suspended"
    path.write_text(
        "period: '202001'\nprocessing: [monthly-sums]\nsuspended: 'true'\n", encoding="utf-8",
    )
    with pytest.raises(ValueError, match="suspended must be booleans"):
        settings("--from-yaml", str(path))
    assert settings("--from-yaml", str(path), "--suspended")["suspended"] is True


def test_suspended_definition_with_ecflow():
    ec = pytest.importorskip("ecflow")
    defs, _ = submit_ecf.build_suite(settings("-p", "202001", "--monthly-sums", "--suspended"), ec)
    assert "defstatus suspended" in str(defs)


@pytest.mark.parametrize("suspended", [False, True])
def test_dry_run_does_not_prepare_or_connect(monkeypatch, tmp_path, suspended):
    def unexpected(*args, **kwargs):
        pytest.fail("dry run must not prepare or submit")

    fake = SimpleNamespace(Defs=FAKE_EC.Defs, InLimit=FAKE_EC.InLimit, DState=FAKE_EC.DState, Client=unexpected)
    monkeypatch.setitem(sys.modules, "ecflow", fake)
    monkeypatch.setattr(submit_ecf, "prepare_submission", unexpected)
    output = tmp_path / "suite.def"
    assert submit_ecf.main([
        "-p", "202001", "--daily-sums", "--dry-run", "--output-def", str(output),
        *(["--suspended"] if suspended else []),
    ]) == 0
    assert output.exists()


def test_prepare_creates_only_missing_batch_templates(monkeypatch, tmp_path):
    ecf_dir = tmp_path / "share" / "ecf"
    ecf_dir.mkdir(parents=True)
    (ecf_dir / "daily_sum_fc_sfc_batch_template.ecf").write_text(
        "batchREPLACEBATCHNUMBER", encoding="utf-8"
    )
    existing = ecf_dir / "daily_sum_fc_sfc_batch1.ecf"
    existing.write_text("existing", encoding="utf-8")
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "utils.sh").touch()
    (tools / "grib_mean.x").touch()
    monkeypatch.setattr(submit_ecf.os, "access", lambda path, mode: True)
    config = {"means_tools_dir": str(tools), "workdir": str(tmp_path / "work"), "ecfproj_lib": str(tmp_path)}
    submit_ecf.prepare_submission(config, 2)
    assert existing.read_text(encoding="utf-8") == "existing"
    assert (ecf_dir / "daily_sum_fc_sfc_batch2.ecf").read_text(encoding="utf-8") == "batch2"
    assert (tmp_path / "work").is_dir()


def test_failed_load_does_not_begin_suite(monkeypatch, tmp_path, capsys):
    class Client:
        def __init__(self, host, port):
            pass

        def load(self, defs, force):
            raise RuntimeError("server unavailable")

    fake = SimpleNamespace(Defs=FAKE_EC.Defs, InLimit=FAKE_EC.InLimit, Client=Client)
    monkeypatch.setitem(sys.modules, "ecflow", fake)
    monkeypatch.setattr(submit_ecf, "prepare_submission", lambda config, count: None)
    result = submit_ecf.main([
        "-p", "202001", "--monthly-means-an", "--output-def", str(tmp_path / "suite.def"),
    ])
    assert result == 1
    assert "server unavailable" in capsys.readouterr().err
