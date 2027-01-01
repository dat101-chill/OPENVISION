import os
from pathlib import Path
import tempfile
import unittest
from host_slot import HostSlot, SlotQuarantined

@unittest.skipUnless(os.name=="nt","Windows host slot")
class TestHostSlot(unittest.TestCase):
    def test_clean_release_and_reacquire(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"slot"
            with HostSlot(path) as slot:
                slot.mark_spawn_attempt()
                slot.mark_verified_exit()
            self.assertEqual(path.stat().st_size,0)
            with HostSlot(path): pass
            self.assertEqual(path.stat().st_size,0)

    def test_unverified_spawn_retains_dirty_marker(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"slot"
            with HostSlot(path) as slot:
                slot.mark_spawn_attempt()
            self.assertGreater(path.stat().st_size,0)
            with self.assertRaises(SlotQuarantined):
                with HostSlot(path): self.fail("dirty marker accepted")
            self.assertGreater(path.stat().st_size,0)
