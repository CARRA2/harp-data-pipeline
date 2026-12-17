import importlib.util
import io
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch


SCRIPT = Path(__file__).with_name("grib_limit_checker.py")
spec = importlib.util.spec_from_file_location("grib_limit_checker", SCRIPT)
checker = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"eccodes": ModuleType("eccodes")}):
    spec.loader.exec_module(checker)


class LimitConfigTests(unittest.TestCase):
    def load(self, contents):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "limits.yaml"
            path.write_text(contents)
            return checker.load_limits(path)

    def test_configured_limits(self):
        self.assertEqual(
            checker.load_limits(SCRIPT.with_name("daily_mean_limits.yaml")),
            {167: (100, None), 10: (0, 200)},
        )
        self.assertEqual(self.load("{}\n"), {})

    def test_invalid_limits_are_rejected(self):
        cases = (
            "167: {min: 100}\n167: {max: 200}\n",
            "167: {min: 100, min: 200}\n",
            "167: {min: 201, max: 200}\n",
            "167: {min: true}\n",
            "167: {minimum: 100}\n",
            "167: {}\n",
        )
        for contents in cases:
            with self.subTest(contents=contents), self.assertRaises(ValueError):
                self.load(contents)


class LimitCheckTests(unittest.TestCase):
    def test_checks_only_configured_parameters_and_strict_bounds(self):
        messages = [
            {"paramId": 167, "min": 99},
            {"paramId": 167, "min": 100},
            {"paramId": 10, "min": -1, "max": 201},
            {"paramId": 10, "min": 0, "max": 200},
            {"paramId": 130},
        ]
        release = Mock()
        eccodes = SimpleNamespace(
            codes_grib_new_from_file=Mock(side_effect=messages + [None]),
            codes_get_long=lambda message, key: message[key],
            codes_get_double=lambda message, key: message[key],
            codes_release=release,
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.grib2"
            path.touch()
            output = io.StringIO()
            with patch.object(checker, "eccodes", eccodes), redirect_stdout(output):
                valid = checker.check_file(path, {167: (100, None), 10: (0, 200)})
        self.assertFalse(valid)
        self.assertEqual(len(output.getvalue().splitlines()), 3)
        self.assertEqual(release.call_count, len(messages))
        eccodes.codes_grib_new_from_file.side_effect = [messages[1], messages[3], messages[4], None]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.grib2"
            path.touch()
            with patch.object(checker, "eccodes", eccodes):
                self.assertTrue(checker.check_file(path, {167: (100, None), 10: (0, 200)}))

    def test_main_returns_nonzero_status_for_limit_violation(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.grib2"
            path.touch()
            for valid, expected_status in ((True, 0), (False, 3)):
                with self.subTest(valid=valid):
                    with patch.object(sys, "argv", ["grib_limit_checker.py", str(path)]):
                        with patch.object(checker, "check_file", return_value=valid):
                            self.assertEqual(checker.main(), expected_status)


if __name__ == "__main__":
    unittest.main()
