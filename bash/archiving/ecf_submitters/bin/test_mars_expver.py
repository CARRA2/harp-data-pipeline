import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


BIN = Path(__file__).resolve().parent
ARCHIVE = BIN.parent.parent / "archive_submitters"

ENV_SCRIPT = """
export MEANS_OUTPUT="$TEST_ROOT/data"
export MEANS_OUTPUT_FAC2="$TEST_ROOT/fac2"
export CARRA_PAR_AN_HL=130
gmean=mock_gmean
ml() { :; }
module() { :; }
substring() { echo "${1:$(($2 - 1)):$(($3 - $2 + 1))}"; }
maxday_month() { MAXDAY=31; }
newdate() { echo 2020020100; }
mars() { cat >> "$MARS_LOG"; }
grib_ls() { echo 1; }
grib_count() { echo 1; }
grib_filter() { if [ "$1" = "-o" ]; then : > "$2"; fi; }
mock_gmean() {
    while [ "$#" -gt 0 ]; do
        if [ "$1" = "-o" ]; then : > "$2"; return; fi
        shift
    done
}
"""


class MarsExpverTests(unittest.TestCase):
    def test_daily_analysis_templates_use_ecflow_period(self):
        for level in ("hl", "ml", "pl", "sfc"):
            for inherited_period in (None, "199901"):
                with self.subTest(level=level, inherited_period=inherited_period), tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    script = root / f"daily_mean_an_insta_{level}.sh"
                    script.write_text('#!/bin/bash\nprintf "%s\\n" "$@" > "$TEST_ROOT/args"\n', encoding="utf-8")
                    script.chmod(0o755)
                    template = (BIN.parent / "share/ecf" / f"daily_mean_an_insta_{level}.ecf").read_text(
                        encoding="utf-8"
                    )
                    invocation = "ORIGIN=" + template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
                    substitutions = {
                        "ECFPROJ_STREAM": "no-ar-pa", "MEANS_SCR": tmp, "CARRA_PERIOD": "202001",
                        f"CARRA_PIPE_AN_{level.upper()}:__unset__": "130",
                        "CARRA_MARS_EXPVER:prod": "0002", "MEANS_OUTPUT:__unset__": "/tmp/output",
                        "MEANS_TOOLS_DIR:__unset__": "/tmp/tools",
                    }
                    for name, value in substitutions.items():
                        invocation = invocation.replace(f"%{name}%", value)
                    env = os.environ.copy()
                    env.pop("CARRA_PERIOD", None)
                    env["TEST_ROOT"] = tmp
                    if inherited_period is not None:
                        env["CARRA_PERIOD"] = inherited_period
                    result = subprocess.run(
                        ["bash", "-u", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual((root / "args").read_text().splitlines()[:2], ["202001", "no-ar-pa"])

    def test_monthly_analysis_level_templates_use_explicit_settings(self):
        for level in ("HL", "ML", "PL"):
            with self.subTest(level=level), tempfile.TemporaryDirectory(prefix="monthly levels ") as tmp:
                root = Path(tmp)
                tools = root / "selected tools"
                tools.mkdir()
                (root / "env.sh").write_text("echo unexpected-env >&2; exit 99\n", encoding="utf-8")
                (tools / "utils.sh").write_text("""
MEANS_OUTPUT="$TEST_ROOT/wrong output"
gmean="$TEST_ROOT/wrong executable"
CARRA_PAR_AN_HL=999 CARRA_PAR_AN_ML=999 CARRA_PAR_AN_PL=999
substring() { echo "${1:$(($2 - 1)):$(($3 - $2 + 1))}"; }
maxday_month() { MAXDAY=01; }
grib_count() { echo 1; }
""", encoding="utf-8")
                executable = tools / "grib_mean.x"
                executable.write_text(
                    '#!/bin/bash\n'
                    'printf "%s\\n" "$@" >> "$TEST_ROOT/gmean-args"\n'
                    'while [ "$#" -gt 0 ]; do\n'
                    '  if [ "$1" = "-o" ]; then echo result > "$2"; break; fi\n'
                    '  shift\n'
                    'done\n',
                    encoding="utf-8",
                )
                executable.chmod(0o755)
                startup = root / "startup.sh"
                startup.write_text('module() { printf "%s\\n" "$*" >> "$MODULE_LOG"; }\n', encoding="utf-8")
                output = root / "selected output/no-ar-pa/2020/01"
                level_dir = output / level
                level_dir.mkdir(parents=True)
                for param in ("130", "131", "999"):
                    (level_dir / f"daily_mean_no-ar-pa_an_{level.lower()}_20200101_{param}.grib2").write_text(param)
                template = (BIN.parent / "share/ecf" / f"monthly_means_an_insta_{level}.ecf").read_text(
                    encoding="utf-8"
                )
                self.assertNotIn("%include <ecfprojhead.h>", template)
                invocation = "ORIGIN=" + template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
                substitutions = {
                    "ECFPROJ_STREAM": "no-ar-pa", "MEANS_SCR": str(BIN), "CARRA_PERIOD": "202001",
                    f"CARRA_PIPE_AN_{level}": "130,131", "MEANS_OUTPUT": str(root / "selected output"),
                    "MEANS_TOOLS_DIR": str(tools),
                }
                for name, value in substitutions.items():
                    for suffix in ("", ":__unset__"):
                        invocation = invocation.replace(f"%{name}{suffix}%", value)
                env = os.environ.copy()
                env.update({
                    "TEST_ROOT": tmp, "BASH_ENV": str(startup), "MODULE_LOG": str(root / "modules.log"),
                    "MEANS_OUTPUT": str(root / "wrong output"),
                    f"CARRA_PAR_AN_{level}": "999",
                })
                result = subprocess.run(
                    ["bash", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((root / "modules.log").read_text().splitlines(), ["load ecmwf-toolbox eclib"])
                self.assertIn("params=130/131", result.stdout)
                self.assertIn(f"mean_executable={executable}", result.stdout)
                self.assertFalse((root / "wrong output").exists())
                monthly = output / f"monthly_mean_no-ar-pa_an_{level.lower()}_202001.grib2"
                daily = output / f"daily_mean_no-ar-pa_an_{level.lower()}_20200101.grib2"
                self.assertEqual(monthly.read_text(), "result\nresult\n")
                self.assertEqual(daily.read_text(), "130131")
                args = (root / "gmean-args").read_text().splitlines()
                self.assertEqual(args.count("-i"), 2)
                self.assertFalse(any("_999" in arg for arg in args))

    def test_monthly_analysis_level_rejects_invalid_explicit_settings(self):
        cases = (
            [],
            ["--params", "130//131", "--output-dir", "/tmp/data", "--means-tools-dir", "/tmp/tools"],
            ["--params", "130", "--output-dir", "relative", "--means-tools-dir", "/tmp/tools"],
            ["--params", "130", "--output-dir", "/tmp/data", "--means-tools-dir"],
        )
        for level in ("HL", "ML", "PL"):
            for args in cases:
                with self.subTest(level=level, args=args), tempfile.TemporaryDirectory() as tmp:
                    startup = Path(tmp) / "startup.sh"
                    startup.write_text('module() { echo called > "$MODULE_MARKER"; }\n', encoding="utf-8")
                    env = os.environ.copy()
                    env.update({"BASH_ENV": str(startup), "MODULE_MARKER": str(Path(tmp) / "module-called")})
                    result = subprocess.run(
                        ["bash", str(BIN / f"monthly_means_an_insta_{level}.sh"), "202001", "no-ar-pa", *args],
                        cwd=tmp, env=env, capture_output=True, text=True,
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("ERROR:", result.stderr)
                    self.assertFalse((Path(tmp) / "module-called").exists())

    def test_monthly_forecast_templates_use_explicit_settings(self):
        cases = (
            ("monthly_mean_fc_sfc.ecf", None, "forecast"),
            ("monthly_minmax.ecf", "202", "minmax"),
            ("monthly_minmax.ecf", "__unset__", "minmax-default"),
            ("monthly_means_of_daily_sums.ecf", "47/146", "sums"),
            ("monthly_means_of_daily_sums.ecf", "228228", "precipitation"),
        )
        for template_name, params, kind in cases:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory(prefix="monthly forecast ") as tmp:
                root = Path(tmp)
                tools = root / "tools"
                tools.mkdir()
                (root / "env.sh").write_text("echo unexpected-env >&2; exit 99\n", encoding="utf-8")
                (tools / "utils.sh").write_text(ENV_SCRIPT + """
maxday_month() { MAXDAY=01; }
grib_filter() { echo filtered > "$WDIR/tmp_fc_sfc_daily_${date}.grib2"; }
grib_set() { cp "$3" "$4"; }
""", encoding="utf-8")
                executable = tools / "grib_mean.x"
                executable.write_text(
                    '#!/bin/bash\n'
                    'printf "%s\\n" "$@" >> "$TEST_ROOT/gmean-args"\n'
                    'while [ "$#" -gt 0 ]; do\n'
                    '  if [ "$1" = "-o" ]; then echo result > "$2"; break; fi\n'
                    '  shift\n'
                    'done\n',
                    encoding="utf-8",
                )
                executable.chmod(0o755)
                startup = root / "startup.sh"
                startup.write_text("""
module() { :; }
conda() { :; }
grib_get() { :; }
python() {
    case "$1" in
      */calc_monthly_minmax.py) echo "$4" >> "$TEST_ROOT/params"; echo result > "$3" ;;
      */set_tp_to_zero.py) echo corrected >> "$TEST_ROOT/correction"; cp "$2" "$3" ;;
      *) return 1 ;;
    esac
}
""", encoding="utf-8")
                output = root / "selected output/no-ar-pa/2020/01"
                sums = output / "SUMS"
                sums.mkdir(parents=True)
                (output / "daily_mean_no-ar-pa_fc_sfc_20200101.grib2").write_text("daily")
                (output / "daily_minmax_no-ar-pa_fc_sfc_20200101.grib2").write_text("daily")
                for param in ("47", "146", "228228"):
                    (sums / f"daily_sum_no-ar-pa_fc_sfc_20200101_{param}.grib2").write_text("daily")
                template = (BIN.parent / "share/ecf" / template_name).read_text(encoding="utf-8")
                self.assertNotIn("%include <ecfprojhead.h>", template)
                invocation = "ORIGIN=" + template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
                substitutions = {
                    "ECFPROJ_STREAM": "no-ar-pa", "MEANS_SCR": str(BIN),
                    "CARRA_PERIOD": "202001", "MEANS_OUTPUT": str(root / "selected output"),
                    "MEANS_TOOLS_DIR": str(tools), "CARRA_SELECTED_FC_SFC": params or "__unset__",
                    "CARRA_PIPE_FC_ACC": params or "__unset__",
                }
                for name, value in substitutions.items():
                    for suffix in ("", ":__unset__"):
                        invocation = invocation.replace(f"%{name}{suffix}%", value)
                env = os.environ.copy()
                env.update({
                    "TEST_ROOT": tmp, "BASH_ENV": str(startup),
                    "MEANS_OUTPUT": str(root / "wrong-output"),
                    "CARRA_SELECTED_FC_SFC": "201", "CARRA_PAR_FC_ACC": "999",
                })
                result = subprocess.run(
                    ["bash", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertFalse((root / "wrong-output").exists())
                if kind == "forecast":
                    self.assertTrue((output / "monthly_mean_no-ar-pa_fc_sfc_202001.grib2").is_file())
                    self.assertIn(str(output / "tmp_fc_sfc_daily_20200101.grib2"),
                                  (root / "gmean-args").read_text())
                elif kind.startswith("minmax"):
                    expected = ["201", "202"] if kind == "minmax-default" else ["202"]
                    self.assertEqual((root / "params").read_text().splitlines(), expected)
                    self.assertTrue((output / "monthly_minmax_no-ar-pa_fc_sfc_202001.grib2").is_file())
                else:
                    for param in params.split("/"):
                        self.assertTrue((sums / f"monthly_mean_accum_no-ar-pa_fc_sfc_202001_{param}.grib2").is_file())
                    self.assertEqual((root / "correction").exists(), kind == "precipitation")

    def test_monthly_forecast_rejects_invalid_explicit_settings(self):
        cases = (
            ("monthly_means_fc_sfc.sh", ["fc", "sfc"], []),
            ("monthly_minmax.sh", [], ["--params", "201/228029"]),
            ("monthly_means_of_daily_sums.sh", [], ["--params", "47//146"]),
        )
        with tempfile.TemporaryDirectory() as tmp:
            for script, positional, options in cases:
                with self.subTest(script=script):
                    result = subprocess.run(
                        ["bash", str(BIN / script), "202001", "no-ar-pa", *positional, *options,
                         "--output-dir", tmp, "--means-tools-dir", tmp],
                        cwd=tmp, capture_output=True, text=True,
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("ERROR:", result.stderr)

    def test_forecast_explicit_settings_from_ecflow_templates(self):
        cases = (
            ("daily_mean_fc_sfc.ecf", "CARRA_PIPE_FC_SFC_IN", "260648"),
            ("daily_minmax_fc_sfc.ecf", "CARRA_PIPE_FC_SFC_MM", "201/202"),
            ("daily_sum_fc_sfc.ecf", "CARRA_PIPE_FC_ACC", "47/146"),
            ("daily_sum_fc_sfc_batch1.ecf", "CARRA_PIPE_FC_ACC", "47/146"),
        )
        for template_name, param_name, params in cases:
            with self.subTest(template=template_name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                tools = root / "tools"
                tools.mkdir()
                (root / "env.sh").write_text("exit 99\n", encoding="utf-8")
                (tools / "grib_mean.x").write_text("#!/bin/bash\n", encoding="utf-8")
                (tools / "grib_mean.x").chmod(0o755)
                (tools / "utils.sh").write_text(ENV_SCRIPT + """
export CARRA_MARS_EXPVER=prod CARRA_PAR_FC_ACC=999 CARRA_PAR_FC_SFC_IN=999
mars() { cat >> "$MARS_LOG"; exit 0; }
""", encoding="utf-8")
                startup = root / "startup.sh"
                startup.write_text("module() { :; }\n", encoding="utf-8")
                template = (BIN.parent / "share/ecf" / template_name).read_text(encoding="utf-8")
                self.assertNotIn("%include <ecfprojhead.h>", template)
                invocation = "ORIGIN=" + template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
                substitutions = {
                    "ECFPROJ_STREAM": "no-ar-pa", "MEANS_SCR": str(BIN),
                    "CARRA_PERIOD": "202001", "MEANS_OUTPUT": str(root / "output"),
                    "MEANS_TOOLS_DIR": str(tools), "CARRA_MARS_EXPVER": "0002",
                    param_name: params, "CARRA_PAR_FC_ACC_batch1": "47 146",
                }
                for name, value in substitutions.items():
                    for suffix in ("", ":__unset__", ":prod"):
                        invocation = invocation.replace(f"%{name}{suffix}%", value)
                env = os.environ.copy()
                env.update({
                    "TEST_ROOT": tmp, "MARS_LOG": str(root / "mars.log"),
                    "BASH_ENV": str(startup), "CARRA_MARS_EXPVER": "prod",
                    "MEANS_OUTPUT": str(root / "wrong-output"),
                })
                result = subprocess.run(
                    ["bash", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                request = (root / "mars.log").read_text(encoding="utf-8")
                self.assertIn(f"param={params}", request)
                self.assertIn("expver=0002", request)
                self.assertNotIn("expver=prod", request)
                self.assertTrue((root / "output/no-ar-pa/2020/01").is_dir())
                self.assertFalse((root / "wrong-output").exists())

    def test_forecast_invalid_explicit_settings_fail_before_mars(self):
        cases = (
            ("daily_mean_fc_sfc.sh", "260648", "bad,version"),
            ("daily_minmax_fc_sfc.sh", "201/999", "0002"),
            ("daily_sum_fc_accum_sfc.sh", "47//146", "0002"),
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for script, params, expver in cases:
                with self.subTest(script=script):
                    result = subprocess.run(
                        ["bash", str(BIN / script), "202001", "no-ar-pa",
                         "--params", params, "--expver", expver,
                         "--output-dir", str(root), "--means-tools-dir", str(root)],
                        cwd=root, capture_output=True, text=True,
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("ERROR:", result.stderr)
                    self.assertFalse((root / "mars.log").exists())

    def test_daily_minmax_retrieves_only_explicit_parameters(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tools = root / "tools"
            tools.mkdir()
            (root / "env.sh").write_text("exit 99\n", encoding="utf-8")
            (tools / "utils.sh").write_text(ENV_SCRIPT + """
mars() {
    request=$(cat)
    printf '%s\\n' "$request" >> "$MARS_LOG"
    target=$(printf '%s\\n' "$request" | sed -n 's/.*target="\\([^"]*\\)".*/\\1/p')
    if [ -n "$target" ]; then echo data > "$target"; fi
}
""", encoding="utf-8")
            startup = root / "startup.sh"
            startup.write_text("module() { :; }\n", encoding="utf-8")
            env = os.environ.copy()
            env.update({
                "TEST_ROOT": tmp, "MARS_LOG": str(root / "mars.log"),
                "BASH_ENV": str(startup), "CARRA_SELECTED_FC_SFC": "201",
            })
            result = subprocess.run(
                ["bash", str(BIN / "daily_minmax_fc_sfc.sh"), "202001", "no-ar-pa", "01", "01",
                 "--params", "202", "--expver", "0002", "--output-dir", str(root / "output"),
                 "--means-tools-dir", str(tools)],
                cwd=root, env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            requests = (root / "mars.log").read_text(encoding="utf-8")
            self.assertIn("param=202", requests)
            self.assertNotIn("param=201", requests)
            self.assertNotIn("param=228029", requests)
            self.assertTrue((root / "output/no-ar-pa/2020/01/daily_minmax_no-ar-pa_fc_sfc_20200101.grib2").is_file())

    def test_daily_analysis_archive_merges_parameter_files(self):
        for missing in (False, True):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                tools = root / "tools"
                tools.mkdir()
                (tools / "utils.sh").write_text("""
substring() { echo "${1:$(($2 - 1)):$(($3 - $2 + 1))}"; }
maxday_month() { MAXDAY=01; }
grib_ls() { if [ "$2" = param ]; then cat "$3"; else echo 0; fi; }
grib_count() { echo 1; }
grib_filter() {
    if [ "$1" = -o ]; then cp "$4" "$2"
    else
        cp "$2" "$TEST_ROOT/merged-captured"
        target=$(sed -n 's/.*write "\\(.*\\)";/\\1/p' "$1")
        echo extracted > "$target"
    fi
}
mars() { cat >> "$MARS_LOG"; }
""", encoding="utf-8")
                startup = root / "startup.sh"
                startup.write_text("module() { :; }\n", encoding="utf-8")
                data = root / "data/no-ar-pa/2020/01"
                (data / "HL").mkdir(parents=True)
                (data / "daily_mean_no-ar-pa_an_hl_20200101.grib2").write_text("stale\n")
                (data / "HL/daily_mean_no-ar-pa_an_hl_20200101_130.grib2").write_text("130\n")
                if not missing:
                    (data / "HL/daily_mean_no-ar-pa_an_hl_20200101_131.grib2").write_text("131\n")
                template = (BIN.parent / "share/ecf/archive_daily_mean_an.ecf").read_text(encoding="utf-8")
                invocation = "ORIGIN=" + template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
                substitutions = {
                    "ECFPROJ_STREAM": "no-ar-pa", "MEANS_SCR": str(BIN), "CARRA_PERIOD": "202001",
                    "MEANS_OUTPUT:__unset__": str(root / "data"), "MEANS_TOOLS_DIR:__unset__": str(tools),
                    "DBASE:marser": "marsscratch", "CARRA_MARS_EXPVER:prod": "0002",
                    "CARRA_SELECTED_LEVELS": "hl", "CARRA_PIPE_AN_HL:__unset__": "130/131",
                    "CARRA_PIPE_AN_ML:__unset__": "130", "CARRA_PIPE_AN_PL:__unset__": "130",
                    "CARRA_PIPE_AN_SFC:__unset__": "167",
                }
                for name, value in substitutions.items():
                    invocation = invocation.replace(f"%{name}%", value)
                invocation = invocation.replace(
                    'cd "${MEANS_SCR}/../../archive_submitters/daily_mean_an"', 'cd "$TEST_ROOT"',
                ).replace(
                    "./archive_daily_mean_an.sh", f'bash "{ARCHIVE / "daily_mean_an/archive_daily_mean_an.sh"}"',
                )
                env = os.environ.copy()
                env.update({
                    "TEST_ROOT": tmp, "BASH_ENV": str(startup), "MARS_LOG": str(root / "mars.log"),
                })
                result = subprocess.run(
                    ["bash", "-u", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 1 if missing else 0, result.stderr)
                if missing:
                    self.assertIn("Missing daily mean parameter file", result.stderr)
                    self.assertFalse((root / "mars.log").exists())
                else:
                    self.assertEqual((root / "merged-captured").read_text(), "130\n131\n")
                    self.assertIn("PARAM      = 130/131,", (root / "mars.log").read_text())

    def test_daily_analysis_archive_explicit_settings_and_mars_failure(self):
        from submit_ecf import build_argument_parser, resolve_settings

        for fail_mars in (0, 1, 2):
            with self.subTest(fail_mars=fail_mars), tempfile.TemporaryDirectory(prefix="archive explicit ") as tmp:
                root = Path(tmp)
                selection = root / "selection.yaml"
                selection.write_text(
                    "period: '200701'\nprocessing: [daily-means-analysis]\n"
                    "parameter_overrides:\n  an-sfc: '31'\nexpver: '0002'\ndbase: marsscratch\n"
                    f"means_output: '{root / 'yaml-data'}'\n",
                    encoding="utf-8",
                )
                config = resolve_settings(build_argument_parser().parse_args([
                    "--from-yaml", str(selection), "--params-sfc", "167,260649",
                    "--ecfproj-lib", str(BIN.parent), "--streams", "no-ar-pa",
                    *(["--means-output", str(root / "selected-data")] if fail_mars else []),
                    "--means-tools-dir", str(root / "tools"),
                ]))
                tools = root / "tools"
                tools.mkdir()
                (root / "daily_mean_an").mkdir()
                (root / "daily_mean_an/env.sh").write_text("exit 99\n")
                (tools / "utils.sh").write_text("""
DBASE=marser
CARRA_MARS_EXPVER=prod
CARRA_SELECTED_LEVELS=hl
MEANS_OUTPUT_FAC2=/wrong/data
substring() { echo "${1:$(($2 - 1)):$(($3 - $2 + 1))}"; }
maxday_month() { MAXDAY=01; }
grib_ls() { if [ "$2" = param ]; then printf '31\\n167\\n260649\\n'; else echo 0; fi; }
grib_count() { echo 1; }
grib_filter() {
    if [ "$1" = -o ]; then cp "$4" "$2"
    else
        target=$(sed -n 's/.*write "\\(.*\\)";/\\1/p' "$1")
        echo extracted > "$target"
    fi
}
mars() {
    cat >> "$MARS_LOG"
    if [ "$FAIL_MARS" = 2 ]; then echo "ERROR: archive rejected"; return 0; fi
    [ "$FAIL_MARS" = 0 ]
}
""", encoding="utf-8")
                startup = root / "startup.sh"
                startup.write_text(
                    'module() { printf "%s\\n" "$*" >> "$MODULE_LOG"; }\n', encoding="utf-8",
                )
                data = Path(config["means_output"]) / "no-ar-pa/2007/01"
                data.mkdir(parents=True)
                (data / "daily_mean_no-ar-pa_an_sfc_20070101.grib2").touch()
                (data / "daily_mean_no-ar-pa_an_hl_20070101.grib2").touch()
                template = (BIN.parent / "share/ecf/archive_selected.ecf").read_text()
                invocation = 'if [ "%SELECTED_DAILY_MEANS_AN%" = true ]; then' + template.split(
                    'if [ "%SELECTED_DAILY_MEANS_AN%" = true ]; then', 1
                )[1].split('if [ "%SELECTED_DAILY_MINMAX%"', 1)[0]
                substitutions = {
                    "SELECTED_DAILY_MEANS_AN": "true", "MEANS_OUTPUT": config["means_output"],
                    "MEANS_TOOLS_DIR": config["means_tools_dir"], "DBASE": config["dbase"],
                    "CARRA_MARS_EXPVER": config["expver"],
                    "CARRA_SELECTED_LEVELS": " ".join(config["levels"]),
                }
                for level in ("SFC", "HL", "ML", "PL"):
                    substitutions["CARRA_PIPE_AN_" + level] = config["params"]["AN_" + level]
                for name, value in substitutions.items():
                    for suffix in ("", ":__unset__", ":prod", ":marser"):
                        invocation = invocation.replace(f"%{name}{suffix}%", value)
                invocation = invocation.replace(
                    "./archive_daily_mean_an.sh",
                    f'bash "{ARCHIVE / "daily_mean_an/archive_daily_mean_an.sh"}"',
                )
                env = os.environ.copy()
                env.update({
                    "BASH_ENV": str(startup), "MODULE_LOG": str(root / "modules.log"),
                    "MARS_LOG": str(root / "mars.log"), "FAIL_MARS": str(int(fail_mars)),
                    "CARRA_PERIOD": config["periods"][0], "ORIGIN": config["streams"][0],
                })
                result = subprocess.run(
                    ["bash", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 1 if fail_mars else 0, result.stderr)
                requests = (root / "mars.log").read_text()
                self.assertIn("EXPVER     = 0002,", requests)
                self.assertIn("DATABASE   = marsscratch,", requests)
                self.assertIn("LEVTYPE    = sfc,", requests)
                self.assertIn("PARAM      = 167,", requests)
                self.assertIn(str(data / "archive_daily_an"), requests)
                self.assertNotIn("PARAM      = 31,", requests)
                self.assertNotIn("LEVTYPE    = hl,", requests)
                self.assertIn("level=sfc params=167/260649", result.stdout)
                self.assertEqual((root / "modules.log").read_text().splitlines(), ["load ecmwf-toolbox eclib"])
                if fail_mars == 1:
                    self.assertIn("MARS failed archiving 167", result.stderr)
                elif fail_mars == 2:
                    self.assertIn("MARS reported an error archiving 167", result.stderr)
                else:
                    self.assertIn("PARAM      = 263006,", requests)

    def test_monthly_sfc_explicit_settings_and_threshold(self):
        from submit_ecf import build_argument_parser, resolve_settings

        for minimum, date_failure in ((2, False), (3, False), (2, True)):
            with self.subTest(minimum=minimum, date_failure=date_failure), tempfile.TemporaryDirectory(
                prefix="monthly explicit "
            ) as tmp:
                root = Path(tmp)
                selection = root / "selection.yaml"
                selection.write_text(
                    "period: '200702'\nprocessing: [monthly-means-analysis]\n"
                    "parameter_overrides:\n  an-sfc: '167'\nmin_monthly_days: 27\n",
                    encoding="utf-8",
                )
                config = resolve_settings(build_argument_parser().parse_args([
                    "--from-yaml", str(selection), "--ecfproj-lib", str(BIN.parent),
                    "--streams", "no-ar-pa", "--means-output", str(root / "selected-data"),
                    "--means-tools-dir", str(root / "tools"), "--min-monthly-days", str(minimum),
                ]))
                (root / "env.sh").write_text("echo 'Unexpected env.sh' >&2; exit 99\n")
                tools = root / "tools"
                tools.mkdir()
                executable = tools / "grib_mean.x"
                executable.write_text(
                    '#!/bin/bash\nprintf "%s\\n" "$@" > "$TEST_ROOT/gmean-args"\n'
                    'while [ "$#" -gt 0 ]; do\n'
                    '  if [ "$1" = "-o" ]; then echo result > "$2"; break; fi\n'
                    '  shift\n'
                    'done\n', encoding="utf-8",
                )
                executable.chmod(0o755)
                (tools / "utils.sh").write_text(
                    'MEANS_OUTPUT=/wrong/output\nMAXDAY_MMEANS=99\ngmean=/wrong/executable\n'
                    'substring() { echo "${1:$(($2 - 1)):$(($3 - $2 + 1))}"; }\n'
                    'maxday_month() { MAXDAY=28; }\n'
                    'grib_set() { [ "$FAIL_DATE" = 0 ] && cp "$3" "$4"; }\n',
                    encoding="utf-8",
                )
                startup = root / "startup.sh"
                startup.write_text(
                    'module() { printf "%s\\n" "$*" >> "$MODULE_LOG"; }\n', encoding="utf-8",
                )
                output_dir = root / "selected-data/no-ar-pa/2007/02"
                output_dir.mkdir(parents=True)
                for day in (1, 2):
                    (output_dir / f"daily_mean_no-ar-pa_an_sfc_200702{day:02d}.grib2").touch()
                output = output_dir / "monthly_mean_no-ar-pa_an_sfc_200702.grib2"
                output.write_text("stale", encoding="utf-8")
                template = (BIN.parent / "share/ecf/monthly_means_an_insta_SFC.ecf").read_text()
                invocation = "ORIGIN=" + template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
                substitutions = {
                    "ECFPROJ_STREAM": config["streams"][0], "MEANS_SCR": str(BIN),
                    "CARRA_PERIOD": config["periods"][0], "MEANS_OUTPUT": config["means_output"],
                    "MEANS_TOOLS_DIR": config["means_tools_dir"],
                    "MAXDAY_MMEANS": str(config["min_monthly_days"]),
                    "CARRA_MONTHLY_AN_SFC_PARAMS": "__unset__",
                }
                for name, value in substitutions.items():
                    invocation = invocation.replace(f"%{name}%", value).replace(f"%{name}:__unset__%", value)
                invocation = invocation.replace(
                    '"${MEANS_SCR}/monthly_means_an_insta_SFC.sh"',
                    'bash "${MEANS_SCR}/monthly_means_an_insta_SFC.sh"',
                ).replace("%include <ecfprojhead.h>", "echo 'Unexpected legacy header' >&2; exit 99")
                env = os.environ.copy()
                env.update({
                    "TEST_ROOT": tmp, "BASH_ENV": str(startup), "FAIL_DATE": str(int(date_failure)),
                    "MODULE_LOG": str(root / "modules.log"),
                })
                result = subprocess.run(
                    ["bash", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
                )
                success = minimum == 2 and not date_failure
                self.assertEqual(result.returncode, 0 if success else 1, result.stderr)
                self.assertEqual(output.exists(), success)
                self.assertIn(f"min_days={minimum}", result.stdout)
                self.assertIn(f"output={root / 'selected-data'}", result.stdout)
                self.assertIn(f"mean_executable={executable}", result.stdout)
                self.assertEqual((root / "modules.log").read_text().splitlines(), ["load ecmwf-toolbox eclib"])
                args_path = root / "gmean-args"
                self.assertEqual(args_path.exists(), minimum == 2)
                if args_path.exists():
                    args = args_path.read_text().splitlines()
                    self.assertEqual(args.count("-i"), 2)
                    self.assertEqual(args[args.index("-n") + 1], "2")
                if minimum == 3:
                    self.assertIn("below minimum of 3", result.stderr)
                if date_failure:
                    self.assertIn("Failed to set monthly mean date", result.stderr)

    def test_monthly_sfc_selects_requested_parameters(self):
        for missing in ("none", "output", "input"):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                tools = root / "tools"
                tools.mkdir()
                (tools / "utils.sh").write_text("""
substring() { echo "${1:$(($2 - 1)):$(($3 - $2 + 1))}"; }
maxday_month() { MAXDAY=01; }
grib_set() { cp "$3" "$4"; }
grib_get() { cat "$3"; }
grib_filter() {
    cp "$3" "$TEST_ROOT/rules"
    grep -E '^(167|260649)$' "$4" > "$2"
}
""", encoding="utf-8")
                executable = tools / "grib_mean.x"
                executable.write_text(
                    '#!/bin/bash\n'
                    'while [ "$#" -gt 0 ]; do\n'
                    '  if [ "$1" = "-o" ]; then output=$2; break; fi\n'
                    '  shift\n'
                    'done\n'
                    'printf "31\\n167\\n" > "$output"\n'
                    'if [ "$MISSING" != output ]; then echo 260649 >> "$output"; fi\n',
                    encoding="utf-8",
                )
                executable.chmod(0o755)
                startup = root / "startup.sh"
                startup.write_text("module() { :; }\n", encoding="utf-8")
                output_dir = root / "data/no-ar-pa/2020/01"
                output_dir.mkdir(parents=True)
                daily = output_dir / "daily_mean_no-ar-pa_an_sfc_20200101.grib2"
                daily.write_text("167\n" + ("" if missing == "input" else "260649\n"), encoding="utf-8")
                env = os.environ.copy()
                env.update({"TEST_ROOT": tmp, "BASH_ENV": str(startup), "MISSING": missing})
                result = subprocess.run(
                    ["bash", str(BIN / "monthly_means_an_insta_SFC.sh"), "202001", "no-ar-pa",
                     "--output-dir", str(root / "data"), "--means-tools-dir", str(tools),
                     "--min-days", "1", "--params", "167/260649"],
                    cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0 if missing == "none" else 1, result.stderr)
                output = output_dir / "monthly_mean_no-ar-pa_an_sfc_202001.grib2"
                if missing != "none":
                    self.assertFalse(output.exists())
                    self.assertIn("Requested parameter 260649 is missing", result.stderr)
                    if missing == "input":
                        self.assertIn(str(daily), result.stderr)
                else:
                    self.assertEqual(output.read_text(), "167\n260649\n")
                    self.assertEqual(
                        (root / "rules").read_text(),
                        "if (param == 167 || param == 260649) { write; }\n",
                    )

    def test_sfc_explicit_settings_reach_mars_from_template(self):
        from submit_ecf import build_argument_parser, resolve_settings

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            selection = root / "selection.yaml"
            selection.write_text(
                "period: '200701'\nprocessing: [daily-means-analysis]\n"
                "parameter_overrides:\n  an-sfc: '31'\nexpver: '0002'\n",
                encoding="utf-8",
            )
            config = resolve_settings(build_argument_parser().parse_args([
                "--from-yaml", str(selection), "--params-sfc", "167",
                "--ecfproj-lib", str(BIN.parent), "--streams", "no-ar-pa",
                "--means-output", str(root / "selected-data"),
                "--means-tools-dir", str(root / "tools"),
            ]))
            (root / "env.sh").write_text("echo 'Unexpected env.sh' >&2; exit 99\n")
            tools = root / "tools"
            tools.mkdir()
            executable = tools / "grib_mean.x"
            executable.touch()
            executable.chmod(0o755)
            (tools / "utils.sh").write_text(ENV_SCRIPT + """
export CARRA_PAR_AN_SFC=31 CARRA_MARS_EXPVER=prod
export CARRA_PIPE_AN_SFC=34 CARRA_PIPE_EXPVER=prod
mars() {
    request=$(cat)
    printf '%s\\n' "$request" >> "$MARS_LOG"
    case "$request" in *retrieve*) return 1 ;; esac
}
""", encoding="utf-8")
            startup = root / "startup.sh"
            startup.write_text(
                'module() { printf "%s\\n" "$*" >> "$MODULE_LOG"; }\n',
                encoding="utf-8",
            )
            template = (BIN.parent / "share/ecf/daily_mean_an_insta_sfc.ecf").read_text()
            invocation = template.split("ORIGIN=", 1)[1].split("%include <tail.h>", 1)[0]
            invocation = "ORIGIN=" + invocation
            substitutions = {
                "ECFPROJ_STREAM": config["streams"][0],
                "MEANS_SCR": str(BIN),
                "CARRA_PIPE_AN_SFC": config["params"]["AN_SFC"],
                "CARRA_MARS_EXPVER": config["expver"],
                "CARRA_PERIOD": config["periods"][0],
                "MEANS_OUTPUT": config["means_output"],
                "MEANS_TOOLS_DIR": config["means_tools_dir"],
            }
            for name, value in substitutions.items():
                invocation = invocation.replace(f"%{name}%", value)
                invocation = invocation.replace(f"%{name}:__unset__%", value)
                invocation = invocation.replace(f"%{name}:prod%", value)
            invocation = invocation.replace(
                '"${MEANS_SCR}/daily_mean_an_insta_sfc.sh"',
                'bash "${MEANS_SCR}/daily_mean_an_insta_sfc.sh"',
            )
            invocation = invocation.replace(
                "%include <ecfprojhead.h>", "echo 'Unexpected legacy header' >&2; exit 99"
            )
            env = os.environ.copy()
            env.update({
                "TEST_ROOT": tmp, "MARS_LOG": str(root / "mars.log"),
                "CARRA_PERIOD": config["periods"][0], "ECFPROJ_STREAMS": "no-ar-pa",
                "BASH_ENV": str(startup), "MODULE_LOG": str(root / "modules.log"),
            })
            result = subprocess.run(
                ["bash", "-c", invocation], cwd=root, env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("MARS retrieval failed", result.stderr)
            requests = (root / "mars.log").read_text()
            self.assertEqual(requests.count("param=167"), 2)
            self.assertEqual(requests.count("expver=0002"), 2)
            self.assertNotIn("expver=prod", requests)
            self.assertIn("params=167 expver=0002", result.stdout)
            self.assertIn("dates=20070101/TO/20070131", result.stdout)
            self.assertIn(f"output={root / 'selected-data'}", result.stdout)
            self.assertIn(f"mean_executable={executable}", result.stdout)
            self.assertEqual((root / "modules.log").read_text().splitlines(), ["load ecmwf-toolbox eclib"])

    def test_sfc_legacy_days_and_invalid_explicit_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log = root / "mars.log"
            (root / "env.sh").write_text(ENV_SCRIPT + """
export CARRA_PAR_AN_SFC=167 CARRA_MARS_EXPVER=0002
export CARRA_PIPE_AN_SFC=__unset__ CARRA_PIPE_EXPVER=__unset__
mars() { cat >> "$MARS_LOG"; return 1; }
""", encoding="utf-8")
            env = os.environ.copy()
            env.update({"TEST_ROOT": tmp, "MARS_LOG": str(log)})
            result = subprocess.run(
                ["bash", str(BIN / "daily_mean_an_insta_sfc.sh"), "200701", "no-ar-pa", "02", "03"],
                cwd=root, env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("MARS staging failed", result.stderr)
            self.assertIn("param=167", log.read_text())
            self.assertIn("date=20070102/TO/20070103", log.read_text())
            log.unlink()
            for args in (
                ["--params", "167"],
                ["--expver", "0002"],
                ["--params", "167//31", "--expver", "0002"],
                ["--params", "167", "--expver", "bad,value"],
                ["--params"],
            ):
                with self.subTest(args=args):
                    result = subprocess.run(
                        ["bash", str(BIN / "daily_mean_an_insta_sfc.sh"), "200701", "no-ar-pa", *args],
                        cwd=root, env=env, capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 1)
                    self.assertIn("ERROR:", result.stderr)
                    self.assertFalse(log.exists(), "Invalid inputs must not contact MARS")

    def test_selective_submitter_period_options(self):
        cases = (
            (["--period", "202002"], "202002", "202002", "1", "202002"),
            (["--period-start", "201912", "--period-end", "202002",
              "--max-period-batches", "2"], "201912", "202002", "2", "201912_202002"),
        )
        for args, start, end, maximum, name in cases:
            with self.subTest(args=args), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                stub = root / "ecfproj_start"
                stub.write_text(
                    '#!/bin/bash\n'
                    'printf "%s\\n" "$SELECTED_PERIOD_END" "$MAX_PERIOD_BATCHES" "$@" '
                    '> "$TEST_ROOT/submission"\n'
                )
                stub.chmod(0o755)
                env = os.environ.copy()
                env["TEST_ROOT"] = tmp
                result = subprocess.run(
                    ["bash", str(BIN / "submit_ecf_selected.sh"), *args, "--monthly-means-an"],
                    cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((root / "submission").read_text().splitlines(), [
                    end, maximum, "-s", start, "-c", "means", "-e", f"carra2_selected_{name}",
                ])

        invalid = (
            ["--period-start", "202001"],
            ["--period-end", "202001"],
            ["--period", "202001", "--period-start", "202001", "--period-end", "202002"],
            ["--period-start", "202002", "--period-end", "202001"],
            ["--period-start", "202013", "--period-end", "202101"],
            ["--period", "000001"],
            ["--period", "202001", "--max-period-batches", "0"],
            ["--period", "202001", "--max-period-batches"],
        )
        for args in invalid:
            with self.subTest(args=args):
                result = subprocess.run(
                    ["bash", str(BIN / "submit_ecf_selected.sh"), *args, "--monthly-means-an"],
                    capture_output=True, text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Error:", result.stderr)

    def test_selective_submitter_database_option(self):
        helper = BIN.parent.parent / "config" / "apply_mars_overrides.sh"
        cases = (
            ([], None, None, False, "marser"),
            ([], "marsscratch", None, False, "marsscratch"),
            (["--dbase", "marsscratch"], "marser", "marser", True, "marsscratch"),
        )
        for args, database, pipeline_database, reload_config, expected in cases:
            with self.subTest(args=args, database=database), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                stub = root / "ecfproj_start"
                stub.write_text(
                    '#!/bin/bash\n'
                    'if [ "$RELOAD_CONFIG" = 1 ]; then DBASE=marser; fi\n'
                    '. "$OVERRIDES"\n'
                    'printf "%s\\n" "$DBASE" > "$TEST_ROOT/database"\n'
                )
                stub.chmod(0o755)
                env = os.environ.copy()
                env.pop("DBASE", None)
                env.pop("CARRA_PIPE_DBASE", None)
                if database is not None:
                    env["DBASE"] = database
                if pipeline_database is not None:
                    env["CARRA_PIPE_DBASE"] = pipeline_database
                env.update({
                    "TEST_ROOT": tmp,
                    "OVERRIDES": str(helper),
                    "RELOAD_CONFIG": str(int(reload_config)),
                })
                result = subprocess.run(
                    ["bash", str(BIN / "submit_ecf_selected.sh"), "-p", "202001",
                     "--monthly-means-an", *args],
                    cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((root / "database").read_text().strip(), expected)

        for args in (["--dbase"], ["--dbase", "--force"], ["--dbase", "bad,value"]):
            with self.subTest(args=args):
                result = subprocess.run(
                    ["bash", str(BIN / "submit_ecf_selected.sh"), "-p", "202001",
                     "--monthly-means-an", *args],
                    capture_output=True, text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("--dbase", result.stderr)

    def test_monthly_analysis_failure_skips_incomplete_merge(self):
        cases = (
            ("monthly_means_an_insta_HL.sh", ("hl",)),
            ("monthly_means_an_insta_ML.sh", ("ml",)),
            ("monthly_means_an_insta_PL.sh", ("pl",)),
            ("monthly_means_an_insta.sh", ("hl", "ml", "pl")),
        )
        for script, levels in cases:
            for fail in (False, True):
                with self.subTest(script=script, fail=fail), tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    (root / "env.sh").write_text(ENV_SCRIPT + """
export CARRA_PAR_AN_HL=130/131 CARRA_PAR_AN_ML=130/131 CARRA_PAR_AN_PL=130/131
maxday_month() { MAXDAY=01; }
mock_gmean() {
    while [ "$#" -gt 0 ]; do
        if [ "$1" = "-o" ]; then output=$2; break; fi
        shift
    done
    echo result > "$output"
    if [ -n "$FAIL_MATCH" ] && [[ "$output" == *"$FAIL_MATCH"* ]]; then return 1; fi
}
""")
                    output_dir = root / "data" / "no-ar-pa" / "2020" / "01"
                    for level in levels:
                        level_dir = output_dir / level.upper()
                        level_dir.mkdir(parents=True)
                        for param in ("130", "131"):
                            (level_dir / f"daily_mean_no-ar-pa_an_{level}_20200101_{param}.grib2").write_text(param)
                    if len(levels) == 3:
                        (output_dir / "daily_mean_no-ar-pa_an_sfc_20200101.grib2").write_text("sfc")
                    failed_level = levels[0]
                    merged = output_dir / f"monthly_mean_no-ar-pa_an_{failed_level}_202001.grib2"
                    merged.write_text("stale")
                    env = {key: value for key, value in os.environ.items() if not key.startswith("CARRA_PIPE_")}
                    env.update({
                        "TEST_ROOT": tmp,
                        "FAIL_MATCH": f"_130_{failed_level}_202001.grib2" if fail else "",
                    })
                    args = ["bash", str(BIN / script), "202001", "no-ar-pa"]
                    if len(levels) == 1:
                        tools = root / "tools"
                        tools.mkdir()
                        (tools / "utils.sh").write_text((root / "env.sh").read_text(), encoding="utf-8")
                        executable = tools / "grib_mean.x"
                        executable.write_text(
                            '#!/bin/bash\n'
                            'while [ "$#" -gt 0 ]; do\n'
                            '  if [ "$1" = "-o" ]; then output=$2; break; fi\n'
                            '  shift\n'
                            'done\n'
                            'echo result > "$output"\n'
                            'if [ -n "$FAIL_MATCH" ] && [[ "$output" == *"$FAIL_MATCH"* ]]; then exit 1; fi\n',
                            encoding="utf-8",
                        )
                        executable.chmod(0o755)
                        startup = root / "startup.sh"
                        startup.write_text("module() { :; }\n", encoding="utf-8")
                        env["BASH_ENV"] = str(startup)
                        args.extend((
                            "--params", "130/131", "--output-dir", str(root / "data"),
                            "--means-tools-dir", str(tools),
                        ))
                    result = subprocess.run(
                        args,
                        cwd=root, env=env, check=True, capture_output=True, text=True,
                    )
                    level_dir = output_dir / failed_level.upper()
                    first = level_dir / f"monthly_mean_no-ar-pa_an_130_{failed_level}_202001.grib2"
                    second = level_dir / f"monthly_mean_no-ar-pa_an_131_{failed_level}_202001.grib2"
                    self.assertEqual(first.exists(), not fail)
                    self.assertTrue(second.is_file())
                    self.assertEqual(merged.exists(), not fail)
                    if fail:
                        self.assertIn("WARNING: Failed to calculate monthly mean", result.stdout)
                        self.assertIn("WARNING: Skipping incomplete monthly mean merge", result.stdout)
                    else:
                        self.assertEqual(merged.read_text(), "result\nresult\n")
                    self.assertTrue((output_dir / f"daily_mean_no-ar-pa_an_{failed_level}_20200101.grib2").is_file())
                    for level in levels[1:]:
                        self.assertTrue((output_dir / f"monthly_mean_no-ar-pa_an_{level}_202001.grib2").is_file())

    def test_monthly_surface_and_accumulated_failure_cleanup(self):
        cases = (
            ("monthly_means_fc_sfc.sh", "fc_sfc", False),
            ("monthly_means_of_daily_sums.sh", "fc_sfc", True),
        )
        for script, data_type, accumulated in cases:
            with self.subTest(script=script), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "env.sh").write_text(ENV_SCRIPT + """
export CARRA_PAR_FC_ACC=130/131
maxday_month() { MAXDAY=01; }
grib_filter() { : > "$WDIR/tmp_fc_sfc_daily_${date}.grib2"; }
mock_gmean() {
    while [ "$#" -gt 0 ]; do
        if [ "$1" = "-o" ]; then output=$2; break; fi
        shift
    done
    echo result > "$output"
    if [[ "$output" == *"$FAIL_MATCH"* ]]; then return 1; fi
}
""")
                output_dir = root / "data" / "no-ar-pa" / "2020" / "01"
                output_dir.mkdir(parents=True)
                if accumulated:
                    data_dir = output_dir / "SUMS"
                    data_dir.mkdir()
                    for param in ("130", "131"):
                        (data_dir / f"daily_sum_no-ar-pa_fc_sfc_20200101_{param}.grib2").write_text(param)
                    failed = data_dir / "monthly_mean_accum_no-ar-pa_fc_sfc_202001_130.grib2"
                    successful = data_dir / "monthly_mean_accum_no-ar-pa_fc_sfc_202001_131.grib2"
                    fail_match = "_130.grib2"
                else:
                    (output_dir / f"daily_mean_no-ar-pa_{data_type}_20200101.grib2").write_text("daily")
                    failed = output_dir / f"monthly_mean_no-ar-pa_{data_type}_202001.grib2"
                    fail_match = failed.name
                env = {key: value for key, value in os.environ.items() if not key.startswith("CARRA_PIPE_")}
                env.update({"TEST_ROOT": tmp, "FAIL_MATCH": fail_match})
                tools = root / "tools"
                tools.mkdir()
                (tools / "utils.sh").write_text((root / "env.sh").read_text(), encoding="utf-8")
                executable = tools / "grib_mean.x"
                executable.write_text(
                    '#!/bin/bash\n'
                    'while [ "$#" -gt 0 ]; do\n'
                    '  if [ "$1" = "-o" ]; then output=$2; break; fi\n'
                    '  shift\n'
                    'done\n'
                    'echo result > "$output"\n'
                    'if [[ "$output" == *"$FAIL_MATCH"* ]]; then exit 1; fi\n',
                    encoding="utf-8",
                )
                executable.chmod(0o755)
                startup = root / "startup.sh"
                startup.write_text('module() { :; }\ngrib_set() { cp "$3" "$4"; }\n', encoding="utf-8")
                env["BASH_ENV"] = str(startup)
                args = ["bash", str(BIN / script), "202001", "no-ar-pa"]
                if script == "monthly_means_fc_sfc.sh":
                    args.extend(("fc", "sfc"))
                else:
                    args.extend(("--params", "130/131"))
                args.extend(("--output-dir", str(root / "data"), "--means-tools-dir", str(tools)))
                result = subprocess.run(args, cwd=root, env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 1 if not accumulated else 0, result.stderr)
                self.assertIn("WARNING: Failed to calculate monthly mean", result.stdout)
                self.assertFalse(failed.exists())
                if accumulated:
                    self.assertTrue(successful.is_file())

    def test_monthly_analysis_surface_available_days_and_failures(self):
        cases = (
            (28, "27", False, 0),
            (27, "27", False, 0),
            (26, "27", False, 1),
            (28, "", False, 1),
            (28, "27", True, 1),
        )
        for days, minimum, fail, status in cases:
            with self.subTest(days=days, minimum=minimum, fail=fail), tempfile.TemporaryDirectory(
                prefix="monthly means "
            ) as tmp:
                root = Path(tmp)
                (root / "env.sh").write_text(ENV_SCRIPT + """
maxday_month() { MAXDAY=28; }
grib_set() { cp "$3" "$4"; }
mock_gmean() {
    printf '%s\\n' "$@" > "$TEST_ROOT/gmean-args"
    while [ "$#" -gt 0 ]; do
        if [ "$1" = "-o" ]; then echo result > "$2"; break; fi
        shift
    done
    [ "$FAIL_GMEAN" != 1 ]
}
""")
                output_dir = root / "data" / "no-ar-pa" / "2007" / "02"
                output_dir.mkdir(parents=True)
                for day in range(1, days + 1):
                    (output_dir / f"daily_mean_no-ar-pa_an_sfc_200702{day:02d}.grib2").touch()
                output = output_dir / "monthly_mean_no-ar-pa_an_sfc_200702.grib2"
                if minimum:
                    output.write_text("stale")
                env = os.environ.copy()
                env.update({"TEST_ROOT": tmp, "MAXDAY_MMEANS": minimum, "FAIL_GMEAN": str(int(fail))})
                result = subprocess.run(
                    ["bash", str(BIN / "monthly_means_an_insta_SFC.sh"), "200702", "no-ar-pa"],
                    cwd=root, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual(output.exists(), status == 0)
                args_path = root / "gmean-args"
                self.assertEqual(args_path.exists(), minimum == "27" and days >= 27)
                if args_path.exists():
                    args = args_path.read_text().splitlines()
                    self.assertEqual(args.count("-i"), days)
                    self.assertEqual(args[args.index("-n") + 1], str(days))
                    self.assertEqual(args[args.index("-i") + 1], str(
                        output_dir / "daily_mean_no-ar-pa_an_sfc_20070201.grib2"
                    ))
                if days == 26:
                    self.assertIn("26 days are available out of 28", result.stderr)
                if not minimum:
                    self.assertIn("MAXDAY_MMEANS must be a positive integer", result.stderr)
                if fail:
                    self.assertIn("Failed to calculate monthly mean", result.stderr)

    def test_failed_daily_mean_removes_partial_output_and_continues(self):
        cases = (
            ("daily_mean_an_insta_hl.sh", "HL", "an", "hl", "_130"),
            ("daily_mean_an_insta_ml.sh", "ML", "an", "ml", "_130"),
            ("daily_mean_an_insta_pl.sh", "PL", "an", "pl", "_130"),
            ("daily_mean_fc_sfc.sh", "", "fc", "sfc", ""),
        )
        for script, subdir, data_type, level, suffix in cases:
            with self.subTest(script=script), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "env.sh").write_text(ENV_SCRIPT + """
export CARRA_PAR_AN_ML=130 CARRA_PAR_AN_PL=130 CARRA_PAR_FC_SFC_IN=130
mock_gmean() {
    while [ "$#" -gt 0 ]; do
        if [ "$1" = "-o" ]; then output=$2; break; fi
        shift
    done
    echo partial > "$output"
    case "$output" in *20200101*) return 1;; esac
}
""")
                env = os.environ.copy()
                env.update({"TEST_ROOT": tmp, "MARS_LOG": str(root / "mars.log")})
                args = ["bash", str(BIN / script), "202001", "no-ar-pa", "01", "02"]
                if script == "daily_mean_fc_sfc.sh":
                    tools = root / "tools"
                    tools.mkdir()
                    (tools / "utils.sh").write_text(
                        (root / "env.sh").read_text() + "\npython3() { return 0; }\n",
                        encoding="utf-8",
                    )
                    executable = tools / "grib_mean.x"
                    executable.write_text(
                        '#!/bin/bash\n'
                        'while [ "$#" -gt 0 ]; do\n'
                        '  if [ "$1" = "-o" ]; then output=$2; break; fi\n'
                        '  shift\n'
                        'done\n'
                        'echo partial > "$output"\n'
                        'case "$output" in *20200101*) exit 1;; esac\n',
                        encoding="utf-8",
                    )
                    executable.chmod(0o755)
                    startup = root / "startup.sh"
                    startup.write_text("module() { :; }\n", encoding="utf-8")
                    env["BASH_ENV"] = str(startup)
                    args.extend((
                        "--params", "130", "--expver", "prod",
                        "--output-dir", str(root / "data"), "--means-tools-dir", str(tools),
                    ))
                result = subprocess.run(
                    args,
                    cwd=root, env=env, check=True, capture_output=True, text=True,
                )
                output_dir = root / "data" / "no-ar-pa" / "2020" / "01" / subdir
                first = output_dir / f"daily_mean_no-ar-pa_{data_type}_{level}_20200101{suffix}.grib2"
                second = output_dir / f"daily_mean_no-ar-pa_{data_type}_{level}_20200102{suffix}.grib2"
                self.assertIn("WARNING: Failed to calculate daily mean", result.stdout)
                self.assertFalse(first.exists())
                self.assertTrue(second.is_file())

    def test_selective_suite_keeps_levels_parameters_and_expver(self):
        class Node:
            def __init__(self, name):
                self.name = name
                self.variables = {}
                self.children = []
                self.limits = {}
                self.inlimits = []

            def add_variable(self, name, value):
                self.variables[name] = value

            def add_limit(self, name, value):
                self.limits[name] = value

            def add_inlimit(self, limit):
                self.inlimits.append(limit)

            def add_task(self, name):
                child = Node(name)
                self.children.append(child)
                return child

            def add_family(self, family):
                child = Node(family) if isinstance(family, str) else family
                self.children.append(child)
                return child

            def add_trigger(self, trigger):
                self.trigger = trigger

        class Defs:
            def add_suite(self, name):
                self.suite = Node(name)
                return self.suite

        shell_script = (BIN / "submit_ecf_selected.sh").read_text()
        generator = shell_script.split('cat > "$temp_suite" << \'EOF\'\n', 1)[1].split("\nEOF", 1)[0]
        env = {
            "ECFPROJ_LIB": str(BIN.parent),
            "ECFPROJ_CONFIG": "means",
            "ECFPROJ_WORK": "/tmp/work",
            "EXP": "test",
            "HOSTNAME": "test",
            "USER": "test",
            "ECF_HOST": "test",
            "ECF_PORT": "3141",
            "FORCE": "False",
            "CARRA_PERIOD": "202001",
            "MEANS_SCR": str(BIN),
            "MEANS_TOOLS_DIR": "/tmp/tools",
            "MEANS_OUTPUT": "/tmp/output",
            "CARRA_PAR_FC_ACC": "47",
            "ECFPROJ_STREAMS": "no-ar-pa",
            "NBATCH": "4",
            "SELECTED_DAILY_MEANS_AN": "true",
            "SELECTED_MONTHLY_MEANS_AN": "true",
            "SELECTED_AN_LEVELS": "hl",
            "CARRA_MARS_EXPVER": "0001",
            "DBASE": "marsscratch",
        }
        for name in ("AN_HL", "AN_ML", "AN_PL", "AN_SFC", "AN_SOL", "FC_SFC", "FC_SFC_MM", "FC_SFC_IN"):
            env[f"CARRA_PAR_{name}"] = "54/130" if name == "AN_HL" else "1"
        namespace = {"__name__": "suite_test"}
        ecflow = SimpleNamespace(Defs=Defs, Family=Node, InLimit=lambda *args: args)
        with patch.dict(os.environ, env, clear=True), \
             patch.dict("sys.modules", {"ecflow": ecflow}):
            exec(compile(generator, "selected_suite", "exec"), namespace)
        suite = namespace["suite"]
        self.assertEqual(suite.variables["CARRA_MARS_EXPVER"], "0001")
        self.assertEqual(suite.variables["DBASE"], "marsscratch")
        self.assertEqual(suite.variables["CARRA_PIPE_AN_HL"], "54/130")
        self.assertEqual(suite.limits["period_batches"], 1)
        self.assertEqual(suite.children[0].variables["CARRA_PERIOD"], "202001")
        self.assertEqual(suite.children[0].inlimits, [("period_batches", "", 1, True, False)])
        tasks = [node.name for node in suite.children[0].children[0].children]
        self.assertEqual(tasks, ["daily_mean_an_insta_hl", "monthly_means_an_insta_HL", "archive_selected"])

        full_generator = (BIN / "create_suite.py").read_text()
        for generator in (generator, full_generator):
            for database, expected in ((None, "marser"), ("marsscratch", "marsscratch")):
                suite_env = dict(env)
                if database is None:
                    suite_env.pop("DBASE")
                else:
                    suite_env["DBASE"] = database
                namespace = {"__name__": "suite_test"}
                with self.subTest(database=database, full=generator == full_generator), \
                     patch.dict(os.environ, suite_env, clear=True), \
                     patch.dict("sys.modules", {"ecflow": ecflow}):
                    exec(compile(generator, "suite", "exec"), namespace)
                    self.assertEqual(namespace["suite"].variables["DBASE"], expected)

        range_env = dict(env, CARRA_PERIOD="201912", SELECTED_PERIOD_END="202002",
                         MAX_PERIOD_BATCHES="2", ECFPROJ_STREAMS="no-ar-pa,no-ar-ce")
        namespace = {"__name__": "suite_test"}
        with patch.dict(os.environ, range_env, clear=True), \
             patch.dict("sys.modules", {"ecflow": ecflow}):
            exec(compile((BIN / "submit_ecf_selected.sh").read_text().split(
                'cat > "$temp_suite" << \'EOF\'\n', 1)[1].split("\nEOF", 1)[0],
                "selected_suite", "exec"), namespace)
        suite = namespace["suite"]
        self.assertEqual(suite.limits["period_batches"], 2)
        self.assertEqual([family.name for family in suite.children], ["201912", "202001", "202002"])
        for family in suite.children:
            self.assertEqual(family.variables["CARRA_PERIOD"], family.name)
            self.assertEqual(family.inlimits, [("period_batches", "", 1, True, False)])
            self.assertEqual([stream.name for stream in family.children], ["pan_arctic", "east"])
            for stream in family.children:
                self.assertEqual([task.name for task in stream.children], [
                    "daily_mean_an_insta_hl", "monthly_means_an_insta_HL", "archive_selected",
                ])

    def test_direct_archive_database_default_and_overrides(self):
        cases = (
            (None, None, None, "marser"),
            ("marsscratch", None, None, "marsscratch"),
            ("marsscratch", "marser", "marsscratch", "marsscratch"),
        )
        for database, config_database, ecflow_database, expected in cases:
            with self.subTest(database=database, ecflow_database=ecflow_database), \
                 tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                config = ENV_SCRIPT
                if config_database is not None:
                    config += f"\nexport DBASE={config_database}\n"
                (root / "env.sh").write_text(config)
                (root / "load_eccodes.sh").write_text("")
                (root / "grb_head_chng_monthly_minmax_fc_rules").write_text("")
                env = os.environ.copy()
                env.pop("DBASE", None)
                env.pop("CARRA_PIPE_DBASE", None)
                if database is not None:
                    env["DBASE"] = database
                if ecflow_database is not None:
                    env["CARRA_PIPE_DBASE"] = ecflow_database
                env.update({"TEST_ROOT": tmp, "MARS_LOG": str(root / "mars.log")})
                subprocess.run(
                    ["bash", str(ARCHIVE / "monthly_minmax_fc" / "archive_monthly_minmax_fc.sh"),
                     "202001", "no-ar-pa"],
                    cwd=root, env=env, check=True, capture_output=True, text=True,
                )
                self.assertIn(f"database={expected},", (root / "mars.log").read_text())

    def test_selected_job_overrides_reloaded_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "env.sh").write_text(ENV_SCRIPT + '\nexport CARRA_MARS_EXPVER=prod\n')
            env = os.environ.copy()
            env.update({
                "TEST_ROOT": tmp,
                "MARS_LOG": str(root / "mars.log"),
                "CARRA_PIPE_AN_HL": "54/130",
                "CARRA_PIPE_EXPVER": "0001",
            })
            subprocess.run(
                ["bash", str(BIN / "daily_mean_an_insta_hl.sh"),
                 "202001", "no-ar-pa", "01", "01"],
                cwd=root, env=env, check=True, capture_output=True, text=True,
            )
            requests = (root / "mars.log").read_text()
            self.assertIn("param=54/130", requests)
            self.assertIn("param=54,", requests)
            self.assertIn("param=130,", requests)
            self.assertNotIn("expver=prod", requests)
            self.assertEqual(requests.count("expver=0001,"), 3)

    def test_daily_staging_and_retrieval_and_archival(self):
        for expver, expected in ((None, "prod"), ("0001", "0001")):
            with self.subTest(expver=expver), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "env.sh").write_text(ENV_SCRIPT)
                (root / "load_eccodes.sh").write_text("")
                (root / "grb_head_chng_monthly_minmax_fc_rules").write_text("")
                env = os.environ.copy()
                env.pop("CARRA_MARS_EXPVER", None)
                if expver is not None:
                    env["CARRA_MARS_EXPVER"] = expver
                env["TEST_ROOT"] = tmp
                env["MARS_LOG"] = str(root / "mars.log")

                subprocess.run(
                    ["bash", str(BIN / "daily_mean_an_insta_hl.sh"),
                     "202001", "no-ar-pa", "01", "01"],
                    cwd=root, env=env, check=True, capture_output=True, text=True,
                )
                requests = (root / "mars.log").read_text()
                self.assertIn("stage,", requests)
                self.assertIn("retrieve,", requests)
                self.assertEqual(requests.count(f"expver={expected},"), 2)

                subprocess.run(
                    ["bash", str(ARCHIVE / "monthly_minmax_fc" / "archive_monthly_minmax_fc.sh"),
                     "202001", "no-ar-pa"],
                    cwd=root, env=env, check=True, capture_output=True, text=True,
                )
                requests = (root / "mars.log").read_text()
                self.assertIn(f"EXPVER     = {expected},", requests)


if __name__ == "__main__":
    unittest.main()
