import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import sys

import archive_to_mars
import fetch_from_marsscr


class ExpverTests(unittest.TestCase):
    def test_cli_passes_expver_to_request_generator(self):
        for module in (fetch_from_marsscr, archive_to_mars):
            for options, expected in (([], None), (["--expver", "0001"], "0001")):
                with self.subTest(module=module.__name__, options=options), \
                     tempfile.TemporaryDirectory() as tmp, \
                     patch.object(sys, "argv", ["script", "202001", tmp, "config.yaml", *options]), \
                     patch.object(module, "process_mars_statements", return_value=[]) as process:
                    if module is archive_to_mars:
                        with patch.object(module, "create_slurm_script"):
                            module.main()
                    else:
                        module.main()
                    process.assert_called_once_with(
                        "2020-01-01", "2020-01-31", str(Path(tmp) / "202001"),
                        "config.yaml", expected
                    )

    def test_retrieval_and_archive_expver(self):
        for expver, expected in ((None, "prod"), ("0001", "0001")):
            with self.subTest(expver=expver), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "scr").mkdir()
                config = {
                    "type": "an",
                    "stream": "dame",
                    "levtype": "sfc",
                    "param": "130",
                    "expver": "prod",
                }
                with patch.object(fetch_from_marsscr, "load_configs", return_value=[config]), \
                     patch.object(fetch_from_marsscr.os, "system"):
                    retrievals = fetch_from_marsscr.process_mars_statements(
                        "2020-01-01", "2020-01-31", tmp, expver=expver
                    )
                self.assertIn(f"expver={expected}", Path(retrievals[0]).read_text())
                self.assertEqual(config["expver"], "prod")

                data_dir = root / "an_dame_sfc"
                (data_dir / "an_dame_sfc_130.grib2").touch()
                archive_config = {**config, "data_path": "an_dame_sfc"}
                with patch.object(archive_to_mars, "load_configs", return_value=[archive_config]), \
                     patch.object(archive_to_mars, "get_sorted_levels", return_value="1"), \
                     patch.object(archive_to_mars, "get_grib_count", return_value="1"):
                    archives = archive_to_mars.process_mars_statements(
                        "2020-01-01", "2020-01-31", tmp, expver=expver
                    )
                self.assertIn(f"expver={expected}", Path(archives[0]).read_text())
                self.assertEqual(archive_config["expver"], "prod")


if __name__ == "__main__":
    unittest.main()
