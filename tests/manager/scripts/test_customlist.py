from __future__ import annotations

import json
from io import StringIO
from unittest.mock import MagicMock, patch

from palace.manager.scripts.customlist import (
    CustomListEntriesSweepScript,
    CustomListRepopulateScript,
)
from palace.manager.sqlalchemy.model.customlist import CustomList
from tests.fixtures.database import DatabaseTransactionFixture
from tests.fixtures.services import ServicesFixture


class TestCustomListEntriesSweepScript:
    @patch("palace.manager.scripts.customlist.update_custom_list_entries_sweep")
    def test_do_run_queues_task(
        self,
        mock_task: MagicMock,
        db: DatabaseTransactionFixture,
        services_fixture: ServicesFixture,
    ):
        """do_run dispatches the sweep task asynchronously and nothing else."""
        CustomListEntriesSweepScript(db.session).do_run()
        mock_task.delay.assert_called_once_with()


class TestCustomListRepopulateScript:
    @staticmethod
    def _auto_update_list(
        db: DatabaseTransactionFixture,
        name: str,
        status: str = CustomList.UPDATED,
    ) -> CustomList:
        custom_list, _ = db.customlist(name=name, num_entries=0)
        custom_list.auto_update_enabled = True
        custom_list.auto_update_query = json.dumps({"query": {}})
        custom_list.auto_update_status = status
        return custom_list

    def test_marks_auto_updating_lists(
        self,
        db: DatabaseTransactionFixture,
        services_fixture: ServicesFixture,
    ):
        updated = self._auto_update_list(db, "Updated")
        manual, _ = db.customlist(name="Manual", num_entries=0)

        output = StringIO()
        CustomListRepopulateScript(db.session).do_run(
            db.session, cmd_args=[], output=output
        )

        assert updated.auto_update_status == CustomList.REPOPULATE
        # A list that does not update itself is left alone.
        assert manual.auto_update_status == CustomList.INIT
        assert f"Marking list {updated.id}" in output.getvalue()
        assert "Marked 1 list(s)." in output.getvalue()

    def test_leaves_lists_that_already_rebuild(
        self,
        db: DatabaseTransactionFixture,
        services_fixture: ServicesFixture,
    ):
        # Neither of these reads only the recent part of the catalogue on its
        # next run, so neither needs marking.
        init = self._auto_update_list(db, "Init", status=CustomList.INIT)
        repopulate = self._auto_update_list(
            db, "Repopulate", status=CustomList.REPOPULATE
        )

        output = StringIO()
        CustomListRepopulateScript(db.session).do_run(
            db.session, cmd_args=[], output=output
        )

        assert init.auto_update_status == CustomList.INIT
        assert repopulate.auto_update_status == CustomList.REPOPULATE
        assert "Marked 0 list(s)." in output.getvalue()
        assert "its status is already init" in output.getvalue()
        assert "its status is already repopulate" in output.getvalue()

    def test_list_id_limits_what_is_marked(
        self,
        db: DatabaseTransactionFixture,
        services_fixture: ServicesFixture,
    ):
        wanted = self._auto_update_list(db, "Wanted")
        other = self._auto_update_list(db, "Other")

        output = StringIO()
        CustomListRepopulateScript(db.session).do_run(
            db.session, cmd_args=[f"--list-id={wanted.id}"], output=output
        )

        assert wanted.auto_update_status == CustomList.REPOPULATE
        assert other.auto_update_status == CustomList.UPDATED

    def test_dry_run_changes_nothing(
        self,
        db: DatabaseTransactionFixture,
        services_fixture: ServicesFixture,
    ):
        custom_list = self._auto_update_list(db, "Updated")

        output = StringIO()
        CustomListRepopulateScript(db.session).do_run(
            db.session, cmd_args=["--dry-run"], output=output
        )

        assert custom_list.auto_update_status == CustomList.UPDATED
        assert "Would mark 1 list(s). Nothing was changed." in output.getvalue()

    def test_no_auto_updating_lists(
        self,
        db: DatabaseTransactionFixture,
        services_fixture: ServicesFixture,
    ):
        db.customlist(name="Manual", num_entries=0)

        output = StringIO()
        CustomListRepopulateScript(db.session).do_run(
            db.session, cmd_args=[], output=output
        )

        assert output.getvalue() == "No auto-updating custom lists found.\n"
