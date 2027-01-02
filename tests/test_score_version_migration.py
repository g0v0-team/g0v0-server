from functools import partialmethod
from importlib import import_module
from unittest import TestCase
from unittest.mock import Mock, patch

from pydantic_settings import BaseSettings

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    migration = import_module("migrations.versions.2026-12-31_705ba752e68e_fix_db_migrate_stable_classic_mods_to_")


class TestScoreVersionMigration(TestCase):
    def test_offline_migration_rejects_before_sql_or_database_access(self):
        for operation in (migration.upgrade, migration.downgrade):
            with (
                self.subTest(operation=operation.__name__),
                patch("alembic.context.is_offline_mode", create=True, return_value=True),
                patch.object(migration, "op", Mock()) as op,
                patch.object(migration, "_affected_maps", side_effect=TypeError("no result")) as affected,
            ):
                with self.assertRaisesRegex(RuntimeError, "Online"):  # noqa: PT027
                    operation()
                assert not op.mock_calls
                affected.assert_not_called()
