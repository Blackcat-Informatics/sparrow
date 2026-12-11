# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
"""feed() keeps the pending budget per consume root: a root over its budget waits, and a
second root with room keeps feeding. Run: python3 -I deploy/tests/shipper-per-root-budget.py"""

import importlib.machinery
import importlib.util
import pathlib
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "libexec" / "sparrow-ship"


def load_shipper():
    loader = importlib.machinery.SourceFileLoader("sparrow_ship", str(SCRIPT))
    spec = importlib.util.spec_from_loader("sparrow_ship", loader)
    assert spec is not None, "the shipper script must load as a module"
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class PerRootBudget(unittest.TestCase):
    def setUp(self):
        self.ship = load_shipper()
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.intake = self.dir / "intake"
        self.state = self.dir / "state"
        for name in ("big", "small"):
            (self.intake / name).mkdir(parents=True)
            (self.state / "queue" / name).mkdir(parents=True)
        # "big" already holds 300 bytes waiting in its consume root; its budget is 200.
        (self.intake / "big" / "held.json").write_bytes(b"x" * 300)
        # Each queued item is named "<order>-<prefix>-<name>", as enqueue() writes it.
        (self.state / "queue" / "big" / "01-00000-a.json").write_bytes(b"y" * 100)
        (self.state / "queue" / "small" / "01-00000-b.json").write_bytes(b"z" * 50)
        self.queues = {
            "big": self.state / "queue" / "big",
            "small": self.state / "queue" / "small",
        }
        self.config = {"max_pending_bytes": 200}

    def test_root_over_budget_does_not_stop_another_root(self):
        fed = self.ship.feed(self.config, self.intake, self.queues)
        self.assertEqual(fed["big"], 0, "the root at its budget must not be fed")
        self.assertEqual(fed["small"], 1, "a root with room must keep feeding")
        self.assertTrue((self.intake / "small" / "b.json").is_file())
        self.assertTrue((self.state / "queue" / "big" / "01-00000-a.json").is_file())


if __name__ == "__main__":
    unittest.main()
