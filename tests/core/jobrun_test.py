import datetime
import json
from unittest import mock
from unittest.mock import MagicMock

import pytest
import pytz

from testifycompat import assert_equal
from testifycompat import assert_in
from testifycompat import setup
from testifycompat import TestCase
from tests.assertions import assert_call
from tests.assertions import assert_length
from tests.assertions import assert_raises
from tests.testingutils import autospec_method
from tron import actioncommand
from tron import node
from tron.core import action
from tron.core import actiongraph
from tron.core import actionrun
from tron.core import job
from tron.core import jobrun
from tron.serialize import filehandler


def build_mock_job():
    action_graph = mock.create_autospec(actiongraph.ActionGraph)
    action_graph.action_map = {
        "foo": mock.Mock(
            triggered_by=[],
            trigger_timeout=datetime.timedelta(days=1),
        ),
    }
    runner = mock.create_autospec(actioncommand.SubprocessActionRunnerFactory)
    mock_job = mock.create_autospec(
        job.Job,
        action_graph=action_graph,
        output_path=mock.Mock(),
        context=mock.Mock(),
        action_runner=runner,
    )
    mock_job.max_runtime = None
    return mock_job


class TestJobRun:

    now = datetime.datetime(2012, 3, 14, 15, 9, 20, tzinfo=None)
    now_with_tz = datetime.datetime(2012, 3, 14, 15, 9, 20, tzinfo=pytz.utc)

    @setup
    def setup_jobrun(self):
        self.job = build_mock_job()
        self.action_graph = self.job.action_graph
        self.run_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        mock_node = mock.create_autospec(node.Node)
        self.job_run = jobrun.JobRun(
            "jobname",
            7,
            self.run_time,
            mock_node,
            action_runs=MagicMock(
                action_runs_with_cleanup=[],
                get_startable_action_runs=lambda: [],
            ),
        )
        autospec_method(self.job_run.watch)
        autospec_method(self.job_run.notify)
        self.action_run = mock.create_autospec(
            actionrun.ActionRun,
            is_skipped=False,
        )

    def test__init__(self):
        assert_equal(self.job_run.job_name, "jobname")
        assert_equal(self.job_run.run_time, self.run_time)
        assert str(self.job_run.output_path).endswith(str(self.job_run.run_num))

    def test_max_runtime_exceeded(self):
        active_run = mock.create_autospec(actionrun.ActionRun, is_active=True, killed_for_max_runtime=False)
        done_run = mock.create_autospec(actionrun.ActionRun, is_active=False, killed_for_max_runtime=False)
        self.job_run.action_runs.action_runs_with_cleanup = [active_run, done_run]
        self.job_run.max_runtime = datetime.timedelta(hours=1)
        with mock.patch.object(self.job_run, "stop", autospec=True) as mock_stop, mock.patch(
            "tron.core.jobrun.log", autospec=True
        ) as mock_log:
            self.job_run.max_runtime_exceeded()

        assert active_run.killed_for_max_runtime
        assert not done_run.killed_for_max_runtime
        mock_stop.assert_called_once_with()
        mock_log.warning.assert_called_once_with(f"{self.job_run} exceeded max_runtime of 1:00:00, stopping")

    def test_for_job(self):
        run_num = 6
        mock_node = mock.create_autospec(node.Node)
        run = jobrun.JobRun.for_job(
            self.job,
            run_num,
            self.run_time,
            mock_node,
            False,
        )

        assert_equal(run.action_runs.action_graph, self.action_graph)
        assert_equal(run.job_name, self.job.get_name.return_value)
        assert_equal(run.run_num, run_num)
        assert_equal(run.node, mock_node)
        assert not run.manual

    def test_for_job_manual(self):
        run_num = 6
        mock_node = mock.create_autospec(node.Node)
        run = jobrun.JobRun.for_job(
            self.job,
            run_num,
            self.run_time,
            mock_node,
            True,
        )
        assert_equal(run.action_runs.action_graph, self.action_graph)
        assert run.manual

    def test_state_data(self):
        state_data = self.job_run.state_data
        assert_equal(state_data["run_num"], 7)
        assert not state_data["manual"]
        assert_equal(state_data["run_time"], self.run_time)

    def test_set_action_runs(self):
        self.job_run._action_runs = None
        count = 2
        action_runs = [mock.create_autospec(actionrun.ActionRun) for _ in range(count)]
        run_collection = mock.create_autospec(
            actionrun.ActionRunCollection,
            action_runs_with_cleanup=action_runs,
        )
        self.job_run._set_action_runs(run_collection)
        assert_equal(self.job_run.watch.call_count, count)

        expected = [mock.call(run) for run in action_runs]
        assert_equal(self.job_run.watch.mock_calls, expected)
        assert_equal(self.job_run.action_runs, run_collection)
        assert self.job_run.action_runs_proxy

    def test_set_action_runs_none(self):
        self.job_run._action_runs = None
        run_collection = mock.create_autospec(actionrun.ActionRunCollection)
        self.job_run._set_action_runs(run_collection)
        assert not self.job_run.watch.mock_calls
        assert_equal(self.job_run.action_runs, run_collection)

    def test_set_action_runs_duplicate(self):
        run_collection = mock.create_autospec(actionrun.ActionRunCollection)
        assert_raises(
            ValueError,
            self.job_run._set_action_runs,
            run_collection,
        )

    @mock.patch("tron.core.jobrun.timeutils.current_time", autospec=True)
    def test_seconds_until_run_time(self, mock_current_time):
        mock_current_time.return_value = self.now
        seconds = self.job_run.seconds_until_run_time()
        assert_equal(seconds, 6)

    @mock.patch("tron.core.jobrun.timeutils.current_time", autospec=True)
    def test_seconds_until_run_time_with_tz(self, mock_current_time):
        mock_current_time.return_value = self.now_with_tz
        self.job_run.run_time = self.run_time.replace(tzinfo=pytz.utc)
        seconds = self.job_run.seconds_until_run_time()
        assert_equal(seconds, 6)

    def test_start(self):
        autospec_method(self.job_run._do_start)
        assert self.job_run.start()
        self.job_run._do_start.assert_called_with()

    def test_start_failed(self):
        autospec_method(self.job_run._do_start, return_value=False)
        assert not self.job_run.start()

    def test_do_start(self):
        startable_runs = [mock.create_autospec(actionrun.ActionRun) for _ in range(3)]
        self.job_run.action_runs.get_startable_action_runs = lambda: startable_runs

        assert self.job_run._do_start()
        self.job_run.action_runs.ready.assert_called_with()
        for startable_run in startable_runs:
            startable_run.start.assert_called_with()

    def test_do_start_all_failed(self):
        autospec_method(self.job_run._start_action_runs, return_value=[None])
        assert not self.job_run._do_start()

    def test_do_start_some_failed(self):
        returns = [True, None]
        autospec_method(self.job_run._start_action_runs, return_value=returns)
        assert self.job_run._do_start()

    def test_do_start_no_runs(self):
        assert not self.job_run._do_start()

    def test_start_action_runs(self):
        startable_runs = [mock.create_autospec(actionrun.ActionRun) for _ in range(3)]
        self.job_run.action_runs.get_startable_action_runs = lambda: startable_runs

        started_runs = self.job_run._start_action_runs()
        assert_equal(started_runs, startable_runs)

    def test_start_action_runs_failed(self):
        startable_runs = [mock.create_autospec(actionrun.ActionRun) for _ in range(3)]
        startable_runs[0].start.return_value = False
        self.job_run.action_runs.get_startable_action_runs = lambda: startable_runs

        started_runs = self.job_run._start_action_runs()
        assert_equal(started_runs, startable_runs[1:])

    @pytest.fixture
    def jobrun_json(self):
        runs = [
            {
                "job_run_id": "compute-infra-test-service.test_load_foo1.5910",
                "action_name": "example_action",
                "state": "succeeded",
                "original_command": "date; sleep 150; date",
                "start_time": "2023-10-01T12:00:00",
                "end_time": "2023-10-01T12:30:00",
                "node_name": "paasta",
                "exit_status": 0,
                "attempts": [],
                "retries_remaining": 2,
                "retries_delay": 60,
                "action_runner": '{"status_path": "/tmp/tron", "exec_path": "/opt/venvs/tron/bin"}',
                "executor": "kubernetes",
                "trigger_timeout_timestamp": 1731584100,
                "trigger_downstreams": False,
                "triggered_by": [],
                "on_upstream_rerun": None,
            }
        ]
        cleanup = {
            "job_run_id": "compute-infra-test-service.test_load_foo1.5910",
            "action_name": "cleanup_action",
            "state": "succeeded",
            "original_command": "date; sleep 150; date",
            "start_time": "2023-10-01T12:00:00",
            "end_time": "2023-10-01T12:30:00",
            "node_name": "paasta",
            "exit_status": 0,
            "attempts": [],
            "retries_remaining": 2,
            "retries_delay": 60,
            "action_runner": '{"status_path": "/tmp/tron", "exec_path": "/opt/venvs/tron/bin"}',
            "executor": "kubernetes",
            "trigger_timeout_timestamp": 1731584100,
            "trigger_downstreams": False,
            "triggered_by": [],
            "on_upstream_rerun": None,
        }
        serialized_cleanup = json.dumps(cleanup)
        serialized_runs = [json.dumps(run) for run in runs]
        return json.dumps(
            {
                "job_name": "example_job",
                "run_num": 1,
                "run_time": "2023-10-01T12:00:00",
                "time_zone": None,
                "node_name": "example_node",
                "runs": serialized_runs,
                "cleanup_run": serialized_cleanup,
                "manual": False,
            }
        )

    def test_from_json(self, jobrun_json):
        result = jobrun.JobRun.from_json(jobrun_json)
        expected = {
            "job_name": "example_job",
            "run_num": 1,
            "run_time": datetime.datetime(2023, 10, 1, 12, 0, 0),
            "node_name": "example_node",
            "runs": [
                {
                    "job_run_id": "compute-infra-test-service.test_load_foo1.5910",
                    "action_name": "example_action",
                    "state": "succeeded",
                    "original_command": "date; sleep 150; date",
                    "start_time": datetime.datetime(2023, 10, 1, 12, 0, 0),
                    "end_time": datetime.datetime(2023, 10, 1, 12, 30, 0),
                    "node_name": "paasta",
                    "exit_status": 0,
                    "attempts": [],
                    "retries_remaining": 2,
                    "retries_delay": datetime.timedelta(seconds=60),
                    "action_runner": {"status_path": "/tmp/tron", "exec_path": "/opt/venvs/tron/bin"},
                    "executor": "kubernetes",
                    "trigger_timeout_timestamp": 1731584100,
                    "trigger_downstreams": False,
                    "triggered_by": [],
                    "on_upstream_rerun": None,
                }
            ],
            "cleanup_run": {
                "job_run_id": "compute-infra-test-service.test_load_foo1.5910",
                "action_name": "cleanup_action",
                "state": "succeeded",
                "original_command": "date; sleep 150; date",
                "start_time": datetime.datetime(2023, 10, 1, 12, 0, 0),
                "end_time": datetime.datetime(2023, 10, 1, 12, 30, 0),
                "node_name": "paasta",
                "exit_status": 0,
                "attempts": [],
                "retries_remaining": 2,
                "retries_delay": datetime.timedelta(seconds=60),
                "action_runner": {"status_path": "/tmp/tron", "exec_path": "/opt/venvs/tron/bin"},
                "executor": "kubernetes",
                "trigger_timeout_timestamp": 1731584100,
                "trigger_downstreams": False,
                "triggered_by": [],
                "on_upstream_rerun": None,
            },
            "manual": False,
            "time_zone": None,
            "max_runtime": None,
            "max_runtime_deadline": None,
        }
        assert result == expected

    def test_start_action_runs_all_failed(self):
        startable_runs = [mock.create_autospec(actionrun.ActionRun) for _ in range(2)]
        for startable_run in startable_runs:
            startable_run.start.return_value = False
        self.job_run.action_runs.get_startable_action_runs = lambda: startable_runs

        started_runs = self.job_run._start_action_runs()
        assert_equal(started_runs, [])

    def test_handler_trigger_ready_still_scheduled(self):
        autospec_method(self.job_run._start_action_runs)
        self.job_run.is_scheduled = True
        self.job_run.handler(self.action_run, actionrun.ActionRun.NOTIFY_TRIGGER_READY)
        assert not self.job_run._start_action_runs.mock_calls

    def test_handler_trigger_ready_started(self):
        autospec_method(self.job_run._start_action_runs)
        self.job_run.is_scheduled = False
        self.job_run.is_queued = False
        self.job_run.handler(self.action_run, actionrun.ActionRun.NOTIFY_TRIGGER_READY)
        assert self.job_run._start_action_runs.call_count == 1

    def test_handler_not_end_state_event(self):
        autospec_method(self.job_run.finalize)
        autospec_method(self.job_run._start_action_runs)
        self.action_run.is_done = False
        self.job_run.handler(self.action_run, mock.Mock())
        assert not self.job_run.finalize.mock_calls
        assert not self.job_run._start_action_runs.mock_calls

    def test_handler_with_startable(self):
        startable_run = mock.create_autospec(actionrun.ActionRun)
        self.job_run.action_runs.get_startable_action_runs = lambda: [
            startable_run,
        ]
        autospec_method(self.job_run.finalize)
        self.action_run.is_broken = False

        self.job_run.handler(self.action_run, mock.Mock())
        self.job_run.notify.assert_called_with(
            self.job_run.NOTIFY_STATE_CHANGED,
        )
        startable_run.start.assert_called_with()
        assert not self.job_run.finalize.mock_calls

    def test_handler_runs_not_done(self):
        self.job_run.action_runs.is_done = False
        autospec_method(self.job_run._start_action_runs, return_value=[])
        autospec_method(self.job_run.finalize)
        self.job_run.handler(self.action_run, mock.Mock())
        assert not self.job_run.finalize.mock_calls

    def test_handler_finished_without_cleanup(self):
        self.job_run.action_runs.is_active = False
        self.job_run.action_runs.is_scheduled = False
        self.job_run.action_runs.cleanup_action_run = None
        autospec_method(self.job_run.finalize)
        self.job_run.handler(self.action_run, mock.Mock())
        self.job_run.finalize.assert_called_with()

    def test_handler_finished_with_cleanup_done(self):
        self.job_run.action_runs.is_active = False
        self.job_run.action_runs.is_scheduled = False
        self.job_run.action_runs.cleanup_action_run = mock.Mock(is_done=True)
        autospec_method(self.job_run.finalize)
        self.job_run.handler(self.action_run, mock.Mock())
        self.job_run.finalize.assert_called_with()

    def test_handler_finished_with_cleanup(self):
        self.job_run.action_runs.is_active = False
        self.job_run.action_runs.is_scheduled = False
        self.job_run.action_runs.cleanup_action_run = mock.Mock(is_done=False)
        autospec_method(self.job_run.finalize)
        self.job_run.handler(self.action_run, mock.Mock())
        assert not self.job_run.finalize.mock_calls
        self.job_run.action_runs.cleanup_action_run.start.assert_called_with()

    def test_handler_action_run_cancelled(self):
        self.action_run.is_broken = True
        autospec_method(self.job_run._start_action_runs)
        self.job_run.handler(self.action_run, mock.Mock())
        assert not self.job_run._start_action_runs.mock_calls

    def test_handler_action_run_skipped(self):
        self.action_run.is_broken = False
        self.action_run.is_skipped = True
        self.job_run.action_runs.is_scheduled = True
        autospec_method(self.job_run._start_action_runs)
        self.job_run.handler(self.action_run, mock.Mock())
        assert not self.job_run._start_action_runs.mock_calls

    def test_state(self):
        assert_equal(self.job_run.state, actionrun.ActionRun.SUCCEEDED)

    def test_state_with_no_action_runs(self):
        self.job_run._action_runs = None
        assert_equal(self.job_run.state, actionrun.ActionRun.UNKNOWN)

    def test_finalize(self):
        self.job_run.action_runs.is_failed = False
        self.job_run.finalize()
        self.job_run.notify.assert_called_with(self.job_run.NOTIFY_DONE)

    def test_finalize_cancels_max_runtime_timer(self):
        self.job_run.action_runs.is_failed = False
        mock_timer = mock.Mock()
        mock_timer.active.return_value = True
        self.job_run.max_runtime_timer = mock_timer
        self.job_run.finalize()
        mock_timer.cancel.assert_called_once_with()

    def test_finalize_skips_inactive_timer(self):
        self.job_run.action_runs.is_failed = False
        mock_timer = mock.Mock()
        mock_timer.active.return_value = False
        self.job_run.max_runtime_timer = mock_timer
        self.job_run.finalize()
        mock_timer.cancel.assert_not_called()

    def test_finalize_clears_deadline(self):
        self.job_run.action_runs.is_failed = False
        self.job_run.max_runtime_deadline = 12345.0
        self.job_run.finalize()
        assert self.job_run.max_runtime_deadline is None
        assert self.job_run.max_runtime_timer is None
        self.job_run.notify.assert_called_with(self.job_run.NOTIFY_DONE)

    def test_finalize_failure(self):
        self.job_run.finalize()
        self.job_run.notify.assert_called_with(self.job_run.NOTIFY_DONE)

    def test_cleanup(self):
        autospec_method(self.job_run.clear_observers)
        self.job_run.output_path = mock.create_autospec(filehandler.OutputPath)
        self.job_run.cleanup()

        self.job_run.notify.assert_called_with(jobrun.JobRun.NOTIFY_REMOVED)
        self.job_run.clear_observers.assert_called_with()
        self.job_run.output_path.delete.assert_called_with()
        assert not self.job_run.node
        assert not self.job_run.action_graph
        assert not self.job_run.action_runs

    def test_cleanup_cancels_max_runtime_timer(self):
        autospec_method(self.job_run.clear_observers)
        self.job_run.output_path = mock.create_autospec(filehandler.OutputPath)
        mock_timer = mock.Mock()
        mock_timer.active.return_value = True
        self.job_run.max_runtime_timer = mock_timer
        self.job_run.cleanup()
        mock_timer.cancel.assert_called_once_with()

    def test_cleanup_skips_inactive_timer(self):
        autospec_method(self.job_run.clear_observers)
        self.job_run.output_path = mock.create_autospec(filehandler.OutputPath)
        mock_timer = mock.Mock()
        mock_timer.active.return_value = False
        self.job_run.max_runtime_timer = mock_timer
        self.job_run.cleanup()
        mock_timer.cancel.assert_not_called()

    def test__getattr__(self):
        assert self.job_run.cancel
        assert self.job_run.state == "succeeded"
        assert self.job_run.is_succeeded

    def test__getattr__miss(self):
        assert_raises(AttributeError, lambda: self.job_run.bogus)


class TestJobRunFromState(TestCase):
    @setup
    def setup_jobrun(self):
        self.action_graph = mock.create_autospec(actiongraph.ActionGraph, action_map={})
        self.run_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        self.path = ["base", "path"]
        self.output_path = mock.create_autospec(filehandler.OutputPath)
        self.node_pool = mock.create_autospec(node.NodePool)
        self.action_run_state_data = [
            {
                "job_run_id": "thejobname.22",
                "action_name": "blingaction",
                "state": "succeeded",
                "run_time": "sometime",
                "start_time": "sometime",
                "end_time": "sometime",
                "command": "doit",
                "node_name": "thenode",
            }
        ]
        self.state_data = {
            "job_name": "thejobname",
            "run_num": 22,
            "run_time": self.run_time,
            "node_name": "thebox",
            "end_time": "the_end",
            "start_time": "start_time",
            "runs": self.action_run_state_data,
            "cleanup_run": None,
            "manual": True,
        }
        self.context = mock.Mock()

    def test_from_state(self):
        run = jobrun.JobRun.from_state(
            self.state_data,
            self.action_graph,
            self.output_path,
            self.context,
            self.node_pool,
        )
        assert_length(run.action_runs.run_map, 1)
        assert_equal(run.job_name, self.state_data["job_name"])
        assert_equal(run.run_time, self.run_time)
        assert run.manual
        assert_equal(run.output_path, self.output_path)
        assert run.context.next
        assert run.action_graph

    def test_from_state_node_no_longer_exists(self):
        run = jobrun.JobRun.from_state(
            self.state_data,
            self.action_graph,
            self.output_path,
            self.context,
            self.node_pool,
        )
        assert_length(run.action_runs.run_map, 1)
        assert_equal(run.job_name, "thejobname")
        assert_equal(run.run_time, self.run_time)
        assert_equal(run.node, self.node_pool)


class MockJobRun(MagicMock):

    manual = False

    node = "anode"

    @property
    def is_scheduled(self):
        return self.state == actionrun.ActionRun.SCHEDULED

    @property
    def is_queued(self):
        return self.state == actionrun.ActionRun.QUEUED

    @property
    def is_running(self):
        return self.state == actionrun.ActionRun.RUNNING

    @property
    def is_starting(self):
        return self.state == actionrun.ActionRun.STARTING

    @property
    def is_waiting(self):
        return self.state == actionrun.ActionRun.WAITING

    def __repr__(self):
        return str(self.__dict__)


class TestJobRunCollection(TestCase):
    def _mock_run(self, **kwargs):
        return MockJobRun(**kwargs)

    @setup
    def setup_runs(self):
        self.run_collection = jobrun.JobRunCollection(6)
        self.job_runs = [
            self._mock_run(state=actionrun.ActionRun.QUEUED, run_num=5),
            self._mock_run(state=actionrun.ActionRun.WAITING, run_num=4),
            self._mock_run(state=actionrun.ActionRun.RUNNING, run_num=3),
        ] + [
            self._mock_run(
                state=actionrun.ActionRun.SUCCEEDED,
                run_num=i,
            )
            for i in range(2, 0, -1)
        ]
        self.run_collection.runs.extend(self.job_runs)
        self.mock_node = mock.create_autospec(node.Node)

    def test__init__(self):
        assert_equal(self.run_collection.run_limit, 6)

    def test_from_config(self):
        job_config = mock.Mock(run_limit=20)
        runs = jobrun.JobRunCollection.from_config(job_config)
        assert_equal(runs.run_limit, 20)

    def test_job_runs_from_state(self):
        state_data = [
            dict(
                run_num=i,
                job_name="thename",
                run_time="sometime",
                start_time="start_time",
                end_time="sometime",
                cleanup_run=None,
                runs=[],
            )
            for i in range(3, -1, -1)
        ]
        action_graph = mock.create_autospec(actiongraph.ActionGraph)
        output_path = mock.create_autospec(filehandler.OutputPath)
        context = mock.Mock()
        node_pool = mock.create_autospec(node.NodePool)
        runs = jobrun.job_runs_from_state(
            state_data,
            action_graph,
            output_path,
            context,
            node_pool,
        )
        assert len(runs) == 4
        assert all([type(job) == jobrun.JobRun for job in runs])

    def test_build_new_run(self):
        autospec_method(self.run_collection.remove_old_runs)
        run_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        mock_job = build_mock_job()
        job_run = self.run_collection.build_new_run(
            mock_job,
            run_time,
            self.mock_node,
        )
        assert_in(job_run, self.run_collection.runs)
        self.run_collection.remove_old_runs.assert_called_with()
        assert job_run.run_num == 6
        assert job_run.job_name == mock_job.get_name.return_value

    def test_build_new_run_manual(self):
        autospec_method(self.run_collection.remove_old_runs)
        run_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        mock_job = build_mock_job()
        job_run = self.run_collection.build_new_run(
            mock_job,
            run_time,
            self.mock_node,
            True,
        )
        assert_in(job_run, self.run_collection.runs)
        self.run_collection.remove_old_runs.assert_called_with()
        assert job_run.run_num == 6
        assert job_run.manual

    def test_cancel_pending(self):
        pending_runs = [mock.Mock() for _ in range(2)]
        autospec_method(
            self.run_collection.get_pending,
            return_value=pending_runs,
        )
        self.run_collection.cancel_pending()
        for pending_run in pending_runs:
            pending_run.cancel.assert_called_with()

    def test_cancel_pending_no_pending(self):
        autospec_method(self.run_collection.get_pending, return_value=[])
        self.run_collection.cancel_pending()

    def test_remove_pending(self):
        self.run_collection.remove_pending()
        assert_length(self.run_collection.runs, 4)
        assert_equal(self.run_collection.runs[0], self.job_runs[1])
        assert_call(self.job_runs[0].cleanup, 0)

    def test_get_run_by_state(self):
        state = actionrun.ActionRun.SUCCEEDED
        run = self.run_collection.get_run_by_state(state)
        assert_equal(run, self.job_runs[3])

    def test_get_run_by_state_no_match(self):
        state = actionrun.ActionRun.UNKNOWN
        run = self.run_collection.get_run_by_state(state)
        assert_equal(run, None)

    def test_get_run_by_num(self):
        run = self.run_collection.get_run_by_num(1)
        assert_equal(run.run_num, 1)

    def test_get_run_by_num_no_match(self):
        run = self.run_collection.get_run_by_num(7)
        assert_equal(run, None)

    def test_get_run_by_index(self):
        run = self.run_collection.get_run_by_index(-1)
        assert_equal(run, self.job_runs[0])
        run = self.run_collection.get_run_by_index(-2)
        assert_equal(run, self.job_runs[1])
        run = self.run_collection.get_run_by_index(0)
        assert_equal(run, self.job_runs[-1])
        run = self.run_collection.get_run_by_index(1)
        assert_equal(run, self.job_runs[-2])

    def test_get_run_by_index_invalid_index(self):
        run = self.run_collection.get_run_by_index(-6)
        assert_equal(run, None)
        run = self.run_collection.get_run_by_index(5)
        assert_equal(run, None)

    def test_get_newest(self):
        run = self.run_collection.get_newest()
        assert_equal(run, self.job_runs[0])

    def test_get_newest_exclude_manual(self):
        run = self._mock_run(
            state=actionrun.ActionRun.RUNNING,
            run_num=5,
            manual=True,
        )
        self.job_runs.insert(0, run)
        newest_run = self.run_collection.get_newest(include_manual=False)
        assert_equal(newest_run, self.job_runs[1])

    def test_get_newest_no_runs(self):
        run_collection = jobrun.JobRunCollection(5)
        assert_equal(run_collection.get_newest(), None)

    def test_pending(self):
        run_num = self.run_collection.next_run_num()
        scheduled_run = self._mock_run(
            run_num=run_num,
            state=actionrun.ActionRun.SCHEDULED,
        )
        self.run_collection.runs.appendleft(scheduled_run)
        pending = list(self.run_collection.get_pending())
        assert_length(pending, 2)
        assert_equal(pending, [scheduled_run, self.job_runs[0]])

    def test_get_active(self):
        starting_run = self._mock_run(
            run_num=self.run_collection.next_run_num(),
            state=actionrun.ActionRun.STARTING,
        )
        self.run_collection.runs.appendleft(starting_run)
        active = list(self.run_collection.get_active())
        assert_length(active, 3)
        assert_equal(active, [starting_run, self.job_runs[1], self.job_runs[2]])

    def test_get_active_with_node(self):
        starting_run = self._mock_run(
            run_num=self.run_collection.next_run_num(),
            state=actionrun.ActionRun.STARTING,
        )
        starting_run.node = "differentnode"
        self.run_collection.runs.appendleft(starting_run)
        active = list(self.run_collection.get_active("anode"))
        assert_length(active, 2)
        assert_equal(active, [self.job_runs[1], self.job_runs[2]])

    def test_get_active_none(self):
        active = list(self.run_collection.get_active("bogus"))
        assert_length(active, 0)

    def test_get_first_queued(self):
        run_num = self.run_collection.next_run_num()
        second_queued = self._mock_run(
            run_num=run_num,
            state=actionrun.ActionRun.QUEUED,
        )
        self.run_collection.runs.appendleft(second_queued)

        first_queued = self.run_collection.get_first_queued()
        assert_equal(first_queued, self.job_runs[0])

    def test_get_first_queued_no_match(self):
        self.job_runs[0].state = actionrun.ActionRun.CANCELLED
        first_queued = self.run_collection.get_first_queued()
        assert not first_queued

    def test_get_next_run_num(self):
        assert_equal(self.run_collection.next_run_num(), 6)

    def test_get_next_run_num_first(self):
        run_collection = jobrun.JobRunCollection(5)
        assert_equal(run_collection.next_run_num(), 0)

    def test_remove_old_runs(self):
        self.run_collection.run_limit = 1
        self.run_collection.remove_old_runs()

        assert_length(self.run_collection.runs, 1)
        assert_call(self.job_runs[-1].cleanup, 0)
        for job_run in self.run_collection.runs:
            assert_length(job_run.cancel.calls, 0)

    def test_remove_old_runs_none(self):
        self.run_collection.remove_old_runs()
        for job_run in self.job_runs:
            assert_length(job_run.cancel.calls, 0)

    def test_remove_old_runs_no_runs(self):
        run_collection = jobrun.JobRunCollection(4)
        run_collection.remove_old_runs()

    def test_state_data(self):
        assert_length(self.run_collection.state_data, len(self.job_runs))

    def test_last_success(self):
        assert_equal(self.run_collection.last_success, self.job_runs[3])

    def test__str__(self):
        expected = "JobRunCollection[5(queued), 4(waiting), 3(running), 2(succeeded), 1(succeeded)]"
        assert_equal(str(self.run_collection), expected)

    def test_get_action_runs(self):
        action_name = "action_name"
        self.run_collection.runs = job_runs = [mock.Mock(), mock.Mock()]
        runs = self.run_collection.get_action_runs(action_name)
        expected = [job_run.get_action_run.return_value for job_run in job_runs]
        assert_equal(runs, expected)
        for job_run in job_runs:
            job_run.get_action_run.assert_called_with(action_name)

    def test_get_run_nums(self):
        assert self.run_collection.get_run_nums() == [5, 4, 3, 2, 1]


class TestJobRunStateTransitions:
    """Integration test for the state of a job run when actions change state in various ways."""

    @pytest.fixture
    def mock_event_bus(self):
        with mock.patch(
            "tron.core.actionrun.EventBus",
            autospec=True,
        ) as mock_event_bus:
            mock_event_bus.has_event.return_value = True
            yield mock_event_bus

    @pytest.fixture
    def job_run(self, tmpdir, mock_event_bus):
        action_foo = action.Action("foo", action.ActionCommandConfig("command"), None)
        action_after_foo = action.Action("after_foo", action.ActionCommandConfig("command"), None)
        action_bar = action.Action("bar", action.ActionCommandConfig("command"), None, triggered_by={"trigger"})
        action_graph = actiongraph.ActionGraph(
            action_map={
                "foo": action_foo,
                "after_foo": action_after_foo,
                "bar": action_bar,
            },
            required_actions={"foo": set(), "after_foo": {"foo"}, "bar": set()},
            required_triggers={"foo": set(), "after_foo": set(), "bar": {"trigger"}},
        )
        mock_job = mock.Mock(
            output_path=filehandler.OutputPath(tmpdir),
            action_graph=action_graph,
            action_runner=actioncommand.NoActionRunnerFactory(),
        )
        job_run = jobrun.JobRun.for_job(
            mock_job,
            run_num=1,
            run_time=datetime.datetime.now(),
            node=mock.Mock(),
            manual=False,
        )
        return job_run

    def test_success_path(self, job_run):
        # Check expected states as actions run normally and succeed.
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        # Run is initially SCHEDULED
        assert job_run.state == actionrun.ActionRun.SCHEDULED

        # After starting, both actions without dependencies start.
        # Run is STARTING
        job_run.start()
        assert foo.is_starting
        assert bar.is_starting
        assert job_run.state == actionrun.ActionRun.STARTING

        # Commands start successfully, run is RUNNING.
        foo.action_command.started()
        bar.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # Still RUNNING after one of two running actions succeeds
        bar.action_command.exited(0)
        assert job_run.state == actionrun.ActionRun.RUNNING

        # after_foo starts after its dependency succeeds
        foo.action_command.exited(0)
        assert after_foo.is_starting
        after_foo.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # SUCCEEDED after all actions succeed
        after_foo.action_command.exited(0)
        assert job_run.state == actionrun.ActionRun.SUCCEEDED

    def test_one_action_fails(self, job_run):
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        # bar action fails, job is RUNNING because foo is still running
        job_run.start()
        foo.action_command.started()
        bar.action_command.started()
        bar.action_command.exited(1)
        assert job_run.state == actionrun.ActionRun.RUNNING

        # after_foo still starts after its dependency succeeds
        foo.action_command.exited(0)
        assert after_foo.is_starting
        after_foo.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # After running actions finish, run enters FAILED terminal state
        after_foo.action_command.exited(0)
        assert job_run.state == actionrun.ActionRun.FAILED

        # If we skip the failed action, run becomes SUCCEEDED
        bar.skip()
        assert job_run.state == actionrun.ActionRun.SUCCEEDED

    def test_one_action_unknown(self, job_run):
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        assert job_run.state == actionrun.ActionRun.SCHEDULED

        # bar action becomes unknown, job is RUNNING because foo is still running
        job_run.start()
        foo.action_command.started()
        bar.action_command.started()
        bar.action_command.exited(None)
        assert job_run.state == actionrun.ActionRun.RUNNING

        # after_foo still starts after its dependency succeeds
        foo.action_command.exited(0)
        assert after_foo.is_starting
        after_foo.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # UNKNOWN after running actions finish
        after_foo.action_command.exited(0)
        assert job_run.state == actionrun.ActionRun.UNKNOWN

    def test_both_unknown_and_failed(self, job_run):
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        # bar action becomes unknown, job is RUNNING because foo is still running
        job_run.start()
        foo.action_command.started()
        bar.action_command.started()
        bar.action_command.exited(None)
        assert job_run.state == actionrun.ActionRun.RUNNING

        # after_foo still starts after its dependency succeeds
        foo.action_command.exited(0)
        assert after_foo.is_starting
        after_foo.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # A different action fails
        # Overall run is FAILED
        after_foo.action_command.exited(1)
        assert job_run.state == actionrun.ActionRun.FAILED

    def test_required_action_fails(self, job_run):
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        assert job_run.state == actionrun.ActionRun.SCHEDULED

        # An action (foo) required by another action fails
        # Run is RUNNING while the other action, bar, is running
        job_run.start()
        foo.action_command.started()
        bar.action_command.started()
        foo.action_command.exited(1)
        assert job_run.state == actionrun.ActionRun.RUNNING

        # bar action succeeds
        # after_foo cannot run because its required action failed
        # So run is FAILED even though after_foo is waiting
        bar.action_command.exited(0)
        assert after_foo.is_waiting
        assert job_run.state == actionrun.ActionRun.FAILED

        # Pretend we reconfigured and after_foo doesn't depend on foo anymore
        # Run should not be WAITING
        # Ideally it would still be FAILED, but for now it's UNKNOWN in this case
        job_run.action_runs.action_graph.required_actions["after_foo"] = {}
        assert job_run.state == actionrun.ActionRun.UNKNOWN

    def test_required_action_unknown(self, job_run):
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        # An action (foo) required by another action becomes unknown
        # Run is RUNNING while the other action, bar, is running
        job_run.start()
        foo.action_command.started()
        bar.action_command.started()
        foo.action_command.exited(None)
        assert job_run.state == actionrun.ActionRun.RUNNING

        # Other action succeeds
        # after_foo cannot run because its required action is unknown
        # So run is UNKNOWN even though after_foo is waiting
        bar.action_command.exited(0)
        assert after_foo.is_waiting
        assert job_run.state == actionrun.ActionRun.UNKNOWN

        # Pretend we reconfigured and after_foo doesn't depend on foo anymore
        # Run should not be waiting
        job_run.action_runs.action_graph.required_actions["after_foo"] = {}
        assert job_run.state == actionrun.ActionRun.UNKNOWN

    def test_failure_while_waiting_for_trigger(self, job_run, mock_event_bus):
        mock_event_bus.has_event.return_value = False
        job_run.start()
        foo = job_run.get_action_run("foo")
        foo.action_command.started()
        foo.action_command.exited(1)

        # after_foo is blocked by the failure, but bar can still run once its trigger arrives.
        assert job_run.state == actionrun.ActionRun.WAITING

    @pytest.mark.parametrize(
        "cleanup_state, expected_state",
        [
            (actionrun.ActionRun.RUNNING, actionrun.ActionRun.RUNNING),
            (actionrun.ActionRun.SKIPPED, actionrun.ActionRun.SUCCEEDED),
            (actionrun.ActionRun.FAILED, actionrun.ActionRun.UNKNOWN),
            (actionrun.ActionRun.QUEUED, actionrun.ActionRun.UNKNOWN),
        ],
    )
    def test_state_after_regular_actions_succeed(self, job_run, cleanup_state, expected_state):
        for run in job_run.action_runs:
            run.machine.set_state(actionrun.ActionRun.SUCCEEDED)
        job_run.action_runs.run_map[action.CLEANUP_ACTION_NAME] = actionrun.ActionRun(
            job_run_id=job_run.id,
            name=action.CLEANUP_ACTION_NAME,
            node=job_run.node,
            command_config=action.ActionCommandConfig("cleanup"),
            cleanup=True,
            run_state=cleanup_state,
        )

        assert job_run.state == expected_state

    def test_with_trigger(self, job_run, mock_event_bus):
        foo = job_run.get_action_run("foo")
        after_foo = job_run.get_action_run("after_foo")
        bar = job_run.get_action_run("bar")

        # Start without trigger for bar
        mock_event_bus.has_event.return_value = False
        # Job should still start in scheduled state
        assert job_run.state == actionrun.ActionRun.SCHEDULED

        # Only foo is able to start
        job_run.start()
        assert foo.is_starting
        assert bar.is_waiting
        assert job_run.state == actionrun.ActionRun.STARTING

        foo.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # after_foo runs normally after foo succeeds
        foo.action_command.exited(0)
        assert after_foo.is_starting
        after_foo.action_command.started()
        assert job_run.state == actionrun.ActionRun.RUNNING

        # After after_foo succeeds, run is not done
        # WAITING because bar is still waiting for a trigger
        after_foo.action_command.exited(0)
        assert job_run.state == actionrun.ActionRun.WAITING

        # After trigger is available, job run finishes as normal
        mock_event_bus.has_event.return_value = True
        bar.trigger_notify()
        assert bar.is_starting
        bar.action_command.started()
        bar.action_command.exited(0)
        assert job_run.state == actionrun.ActionRun.SUCCEEDED

    def test_queued(self, job_run):
        assert job_run.state == actionrun.ActionRun.SCHEDULED
        job_run.queue()
        assert job_run.state == actionrun.ActionRun.QUEUED
        job_run.start()
        assert job_run.state == actionrun.ActionRun.STARTING

    def test_cancel_one(self, job_run):
        assert job_run.state == actionrun.ActionRun.SCHEDULED
        job_run.start()
        assert job_run.state == actionrun.ActionRun.STARTING
        job_run.get_action_run("after_foo").cancel()
        assert job_run.state == actionrun.ActionRun.CANCELLED

    def test_cancel_records_derived_end_time(self, job_run):
        cancellation_time = datetime.datetime(2026, 8, 24, 12, 34, 56)
        with mock.patch(
            "tron.core.actionrun.timeutils.current_time",
            autospec=True,
            return_value=cancellation_time,
        ):
            assert job_run.cancel()

        assert job_run.state == actionrun.ActionRun.CANCELLED
        assert job_run.end_time == cancellation_time
        assert all(run.end_time == cancellation_time for run in job_run.action_runs)

    def test_cancel_uses_latest_completed_or_cancelled_action_end_time(self, job_run):
        completed_time = datetime.datetime(2026, 8, 24, 12, 30)
        cancellation_time = datetime.datetime(2026, 8, 24, 12, 34, 56)
        completed_run = job_run.get_action_run("foo")
        completed_run.machine.state = actionrun.ActionRun.SUCCEEDED
        completed_run.end_time = completed_time

        with mock.patch(
            "tron.core.actionrun.timeutils.current_time",
            autospec=True,
            return_value=cancellation_time,
        ):
            job_run.cancel()

        assert job_run.state == actionrun.ActionRun.CANCELLED
        assert completed_run.end_time == completed_time
        assert job_run.end_time == cancellation_time
