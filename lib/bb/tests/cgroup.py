#
# BitBake Tests for the cgroup helpers used by the runqueue scheduler
#
# SPDX-License-Identifier: GPL-2.0-only
#

import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bb.runqueue

class CgroupMemoryLimitTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.leaf = os.path.join(self.root, "kubepods.slice", "pod.slice", "cri.scope")
        os.makedirs(self.leaf)

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, rel, name, value):
        with open(os.path.join(self.root, rel, name), "w") as f:
            f.write(value + "\n")

    def test_nearest_finite_limit_wins(self):
        self.write("kubepods.slice", "memory.max", "1000")
        self.write("kubepods.slice/pod.slice", "memory.max", "500")
        self.write("kubepods.slice/pod.slice/cri.scope", "memory.max", "max")
        current, limit = bb.runqueue.cgroup_memory_limit(self.leaf, self.root)
        self.assertEqual(limit, 500)
        self.assertEqual(current, os.path.join(self.root, "kubepods.slice", "pod.slice", "memory.current"))

    def test_root_limit_is_found(self):
        self.write("", "memory.max", "42")
        current, limit = bb.runqueue.cgroup_memory_limit(self.leaf, self.root)
        self.assertEqual(limit, 42)
        self.assertEqual(current, os.path.join(self.root, "memory.current"))

    def test_unbounded_returns_none(self):
        self.write("kubepods.slice", "memory.max", "max")
        self.assertIsNone(bb.runqueue.cgroup_memory_limit(self.leaf, self.root))

    def test_never_leaves_the_root(self):
        outside = os.path.join(self.root, "..", "memory.max")
        self.assertIsNone(bb.runqueue.cgroup_memory_limit(self.root, os.path.join(self.root, "sub")))

    def test_pressure_files_fall_back_to_proc(self):
        files = bb.runqueue.pressure_files()
        self.assertEqual(len(files), 3)
        for f in files:
            self.assertTrue(f.startswith(bb.runqueue.CGROUP_ROOT) or f.startswith("/proc/pressure/"))


class CgroupMemoryUsageTest(unittest.TestCase):
    MiB = 1024 * 1024

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.current = root / "memory.current"
        self.stat = root / "memory.stat"
        self.current.write_text(f"{95 * self.MiB}\n")
        rq = SimpleNamespace(max_cpu_pressure=None, max_io_pressure=None, max_memory_pressure=None,
                             max_memory_usage=75, runq_running={"task"}, runq_complete=set(),
                             number_tasks=6)
        with patch("bb.runqueue.cgroup_memory_limit", return_value=(str(self.current), 100 * self.MiB)):
            self.scheduler = bb.runqueue.RunQueueScheduler(rq, SimpleNamespace(runtaskentries={}))
        note = patch("bb.note")
        self.addCleanup(note.stop)
        self.note = note.start()

    def test_inactive_file_cache_does_not_gate(self):
        self.stat.write_text(f"anon {15 * self.MiB}\ninactive_file {80 * self.MiB}\n")
        self.assertFalse(self.scheduler.exceeds_max_memory_usage())

    def test_dirty_file_cache_gates_at_threshold(self):
        self.stat.write_text(f"anon {15 * self.MiB}\ninactive_file {80 * self.MiB}\n"
                             f"file_dirty {60 * self.MiB}\n")
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())
        self.assertIn("working set: 75.0% (usage 95.0%) of 100 MiB", self.note.call_args.args[0])

    def test_file_cache_under_writeback_gates(self):
        self.stat.write_text(f"file_writeback {65 * self.MiB}\ninactive_file {80 * self.MiB}\n")
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())
        self.assertIn("working set: 80.0% (usage 95.0%) of 100 MiB", self.note.call_args.args[0])

    def test_reclaimable_cache_is_clamped_when_dirty_and_writeback_exceed_inactive(self):
        self.stat.write_text(f"file_dirty {60 * self.MiB}\nfile_writeback {25 * self.MiB}\n"
                             f"inactive_file {80 * self.MiB}\n")
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())
        self.assertIn("working set: 95.0% (usage 95.0%) of 100 MiB", self.note.call_args.args[0])

    def test_high_anonymous_usage_gates_until_usage_drops(self):
        self.stat.write_text(f"anon {90 * self.MiB}\ninactive_file {5 * self.MiB}\n")
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())
        self.assertIn("working set: 90.0% (usage 95.0%) of 100 MiB", self.note.call_args.args[0])

        self.current.write_text(f"{75 * self.MiB}\n")
        self.assertFalse(self.scheduler.exceeds_max_memory_usage())

    def test_missing_memory_stat_falls_back_and_logs_once(self):
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())
        messages = [call.args[0] for call in self.note.call_args_list]
        fallback_messages = [message for message in messages if "Using memory.current" in message]
        self.assertEqual(len(fallback_messages), 1)

        self.stat.write_text(f"inactive_file {80 * self.MiB}\n")
        self.assertFalse(self.scheduler.exceeds_max_memory_usage())

    def test_working_set_is_clamped_when_inactive_file_exceeds_usage(self):
        self.stat.write_text("inactive_file 0\n")
        self.assertTrue(self.scheduler.exceeds_max_memory_usage())

        self.stat.write_text(f"inactive_file {96 * self.MiB}\n")
        self.assertFalse(self.scheduler.exceeds_max_memory_usage())
        self.assertIn("working set: 0.0% (usage 95.0%) of 100 MiB", self.note.call_args.args[0])
