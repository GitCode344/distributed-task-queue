import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SOURCE = Path(__file__).resolve().with_name("persist-release.py")

CANDIDATE = "distributed-task-queue:deploy-" + "a" * 64
PREVIOUS = "distributed-task-queue:rollback-" + "b" * 64

BASELINE = (
    "DATABASE_URL=test-database\n"
    "REDIS_URL=test-redis\n"
    "# Existing configuration\n"
)


class ReleasePersistenceTests(unittest.TestCase):

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

        self.root = Path(self.directory.name)
        scripts = self.root / "scripts"
        scripts.mkdir()

        self.script = scripts / "persist-release.py"
        shutil.copy2(SOURCE, self.script)

        self.env = self.root / ".env"
        self.env.write_text(BASELINE)

    def execute(self, *args):
        return subprocess.run(
            [sys.executable, str(self.script), *args],
            capture_output=True,
            text=True,
        )

    def persist(self, image):
        result = self.execute(image)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_candidate_persistence(self):
        self.persist(CANDIDATE)
        self.assertEqual(
            self.env.read_text(),
            BASELINE + f"TASKQUEUE_IMAGE={CANDIDATE}\n",
        )

    def test_rollback_persistence(self):
        self.persist(CANDIDATE)
        self.persist(PREVIOUS)
        self.assertEqual(
            self.env.read_text(),
            BASELINE + f"TASKQUEUE_IMAGE={PREVIOUS}\n",
        )

    def test_idempotency(self):
        self.persist(CANDIDATE)
        before = self.env.read_bytes()
        self.persist(CANDIDATE)
        self.assertEqual(self.env.read_bytes(), before)

    def test_duplicate_configuration(self):
        with self.env.open("a") as handle:
            handle.write(f"TASKQUEUE_IMAGE={CANDIDATE}\n")
            handle.write(f"export TASKQUEUE_IMAGE={CANDIDATE}\n")

        self.persist(PREVIOUS)

        self.assertEqual(
            self.env.read_text(),
            BASELINE + f"TASKQUEUE_IMAGE={PREVIOUS}\n",
        )

    def test_missing_argument(self):
        before = self.env.read_bytes()
        self.assertNotEqual(self.execute().returncode, 0)
        self.assertEqual(self.env.read_bytes(), before)

    def test_invalid_image(self):
        before = self.env.read_bytes()
        self.assertNotEqual(
            self.execute("invalid-image").returncode, 0
        )
        self.assertEqual(self.env.read_bytes(), before)

    def test_unversioned_image(self):
        before = self.env.read_bytes()
        self.assertNotEqual(
            self.execute("distributed-task-queue:runtime").returncode,
            0,
        )
        self.assertEqual(self.env.read_bytes(), before)

    def test_invalid_image_digest(self):
        before = self.env.read_bytes()
        self.assertNotEqual(
            self.execute("distributed-task-queue:deploy-123").returncode,
            0,
        )
        self.assertEqual(self.env.read_bytes(), before)

    def test_extra_argument(self):
        before = self.env.read_bytes()
        self.assertNotEqual(
            self.execute(CANDIDATE, PREVIOUS).returncode, 0
        )
        self.assertEqual(self.env.read_bytes(), before)

    def test_secure_permissions(self):
        self.persist(CANDIDATE)
        self.assertEqual(
            stat.S_IMODE(self.env.stat().st_mode), 0o600
        )

    def test_missing_environment_file(self):
        self.env.unlink()
        self.persist(CANDIDATE)
        self.assertEqual(
            self.env.read_text(),
            f"TASKQUEUE_IMAGE={CANDIDATE}\n",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
