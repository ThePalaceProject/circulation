from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from typing import Any, TextIO

from sqlalchemy.orm import Session

from palace.util.exceptions import PalaceValueError

from palace.manager.celery.tasks.custom_lists import update_custom_list_entries_sweep
from palace.manager.scripts.base import Script
from palace.manager.sqlalchemy.model.customlist import CustomList
from palace.manager.sqlalchemy.model.datasource import DataSource
from palace.manager.sqlalchemy.util import get_one_or_create


class CustomListEntriesSweepScript(Script):
    """Manually kick off the full custom-list maintenance pipeline.

    Enqueues ``update_custom_list_entries_sweep``, which fans out entry
    updates for every auto-updating custom list and then recalculates lane
    sizes once all updates are complete.

    This is equivalent to waiting for the hourly beat-schedule run but fires
    immediately.  The script returns as soon as the task is queued; actual
    execution happens asynchronously on the Celery workers.
    """

    def do_run(self, *args: Any, **kwargs: Any) -> None:
        update_custom_list_entries_sweep.delay()
        self.log.info(
            'The "update_custom_list_entries_sweep" task has been queued for '
            "execution. See the Celery logs for details about task execution."
        )


class CustomListManagementScript(Script):
    """Maintain a CustomList whose membership is determined by a
    MembershipManager.
    """

    def __init__(
        self,
        manager_class: type[Any],
        data_source_name: str,
        list_identifier: str,
        list_name: str,
        primary_language: str | None,
        description: str | None,
        **manager_kwargs: Any,
    ) -> None:
        data_source = DataSource.lookup(self._db, data_source_name)
        if data_source is None:
            raise PalaceValueError(f"Unknown data source: {data_source_name}")
        self.custom_list, is_new = get_one_or_create(
            self._db,
            CustomList,
            data_source_id=data_source.id,
            foreign_identifier=list_identifier,
        )
        self.custom_list.primary_language = primary_language
        self.custom_list.description = description
        self.membership_manager = manager_class(self.custom_list, **manager_kwargs)

    def run(self) -> None:
        self.membership_manager.update()
        self._db.commit()


class CustomListRepopulateScript(Script):
    """Mark auto-updating custom lists to be rebuilt from scratch.

    An auto-updating list is normally refreshed incrementally: each run only
    looks at titles whose license pools became available since the last run.
    A title that was in the catalogue but invisible to search when its run came
    round is therefore never picked up afterwards, because its availability
    time does not move when it becomes visible. Turning periodicals on is one
    way to end up in that position: every issue imported while they were off is
    missing from the lists that should hold it.

    Marking a list ``REPOPULATE`` makes the next entry-update run clear it and
    build it again from the whole catalogue, which recovers those titles.

    This script only marks the lists. The rebuild happens on the next
    entry-update sweep, which is either the hourly scheduled one or
    ``bin/custom_list_entries_sweep``.
    """

    name = "Mark auto-updating custom lists to be rebuilt."

    @classmethod
    def arg_parser(cls, _db: Session) -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser()
        parser.add_argument(
            "--list-id",
            type=int,
            action="append",
            dest="list_ids",
            metavar="ID",
            help="Only mark the list with this id. May be given more than once. "
            "The default is every auto-updating list.",
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Say which lists would be marked, but do not change anything.",
        )
        return parser

    def do_run(
        self,
        _db: Session | None = None,
        cmd_args: Sequence[str | None] | None = None,
        output: TextIO = sys.stdout,
    ) -> None:
        _db = _db or self._db
        args = self.parse_command_line(_db, cmd_args=cmd_args)

        query = _db.query(CustomList).filter(CustomList.auto_update_enabled == True)
        if args.list_ids:
            query = query.filter(CustomList.id.in_(args.list_ids))
        custom_lists = query.order_by(CustomList.id).all()

        if not custom_lists:
            output.write("No auto-updating custom lists found.\n")
            return

        marked = 0
        for custom_list in custom_lists:
            if custom_list.auto_update_status != CustomList.UPDATED:
                # INIT has never been populated and REPOPULATE is already
                # waiting to be rebuilt. Either way the next run reads the
                # whole catalogue, so there is nothing to change.
                output.write(
                    f"Leaving list {custom_list.id} ({custom_list.name!r}) alone: "
                    f"its status is already {custom_list.auto_update_status}.\n"
                )
                continue
            output.write(f"Marking list {custom_list.id} ({custom_list.name!r}).\n")
            if not args.dry_run:
                custom_list.auto_update_status = CustomList.REPOPULATE
            marked += 1

        if args.dry_run:
            output.write(f"Would mark {marked} list(s). Nothing was changed.\n")
            return

        _db.commit()
        output.write(
            f"Marked {marked} list(s). They will be rebuilt on the next "
            "entry-update sweep.\n"
        )
