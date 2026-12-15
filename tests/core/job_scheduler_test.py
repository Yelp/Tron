import datetime
from unittest import mock

from testifycompat import assert_equal
from testifycompat import setup
from testifycompat import TestCase
from tests import testingutils
from tests.assertions import assert_length
from tron import actioncommand
from tron.core import job
from tron.core.actionrun import ActionRun
from tron.core.job_scheduler import JobScheduler
from tron.core.job_scheduler import JobSchedulerFactory


class TestJobSchedulerGetRunsToSchedule(TestCase):
    @setup
    def setup_job(self):
        self.scheduler = mock.Mock()
        run_collection = mock.Mock(has_pending=False)
        node_pool = mock.Mock()
        self.job = job.Job(
            "jobname",
            self.scheduler,
            run_collection=run_collection,
            node_pool=node_pool,
        )
        self.job_scheduler = JobScheduler(self.job)
        self.job.runs.get_pending.return_value = False
        self.scheduler.queue_overlapping = True

    def test_get_runs_to_schedule_with_pending(self):
        self.scheduler.queue_overlapping = False
        self.job.runs.has_pending = True
        job_runs = self.job_scheduler.get_runs_to_schedule(None)
        assert_length(job_runs, 0)

    def test_get_runs_to_schedule_guess(self):
        job_runs = list(self.job_scheduler.get_runs_to_schedule(None))

        assert self.job.scheduler.next_run_time.call_args_list == [mock.call(None)]
        assert_length(job_runs, 1)
        # This should return a JobRun which has the job attached as an observer
        job_runs[0].attach.assert_any_call(True, self.job)

    def test_get_runs_to_schedule_given(self):
        now = datetime.datetime.now()
        job_runs = list(self.job_scheduler.get_runs_to_schedule(now))

        assert self.job.scheduler.next_run_time.call_count == 0
        assert_length(job_runs, 1)
        # This should return a JobRun which has the job attached as an observer
        job_runs[0].attach.assert_any_call(True, self.job)


class JobSchedulerManualStartTestCase(testingutils.MockTimeTestCase):

    now = datetime.datetime.now()

    @setup
    def setup_job(self):
        self.scheduler = mock.Mock()
        run_collection = mock.Mock()
        node_pool = mock.Mock()
        self.job = job.Job(
            "jobname",
            self.scheduler,
            run_collection=run_collection,
            node_pool=node_pool,
        )
        self.job_scheduler = JobScheduler(self.job)
        self.manual_run = mock.Mock()
        self.manual_run.max_runtime_deadline = None
        self.manual_run.max_runtime = None
        self.manual_run.start_time = None
        self.job.build_new_runs = mock.Mock(return_value=[self.manual_run])

    def test_manual_start(self):
        manual_runs = self.job_scheduler.manual_start()

        self.job.build_new_runs.assert_called_with(self.now, manual=True)
        assert_length(manual_runs, 1)
        self.manual_run.start.assert_called_once_with()

    def test_manual_start_default_with_timezone(self):
        self.job.time_zone = mock.Mock()
        with mock.patch(
            "tron.core.job_scheduler.timeutils.current_time",
            autospec=True,
        ) as mock_current:
            manual_runs = self.job_scheduler.manual_start()
            mock_current.assert_any_call(tz=self.job.time_zone)
            self.job.build_new_runs.assert_called_with(
                mock_current.return_value,
                manual=True,
            )
        assert_length(manual_runs, 1)
        self.manual_run.start.assert_called_once_with()

    def test_manual_start_with_run_time(self):
        run_time = datetime.datetime(2012, 3, 14, 15, 9, 26)
        manual_runs = self.job_scheduler.manual_start(run_time)

        self.job.build_new_runs.assert_called_with(run_time, manual=True)
        assert_length(manual_runs, 1)
        self.manual_run.start.assert_called_once_with()


class TestJobSchedulerSchedule(TestCase):
    @setup
    def setup_job(self):
        self.scheduler = mock.Mock(autospec=True)
        self.scheduler.next_run_time.return_value = 0
        mock_run = mock.Mock()
        mock_run.seconds_until_run_time.return_value = 0
        run_collection = mock.Mock(
            has_pending=False,
            autospec=True,
            return_value=[mock_run],
        )
        mock_build_new_run = mock.Mock()
        run_collection.build_new_run.return_value = mock_build_new_run
        mock_build_new_run.seconds_until_run_time.return_value = 0
        node_pool = mock.Mock()
        self.job = job.Job(
            name="jobname",
            scheduler=self.scheduler,
            run_collection=run_collection,
            node_pool=node_pool,
        )
        self.job_scheduler = JobScheduler(self.job)
        self.original_build_new_runs = self.job.build_new_runs
        self.job.build_new_runs = mock.Mock(return_value=[mock_run])

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_enable(self, reactor):
        self.job.enabled = False
        self.job_scheduler.enable()
        assert self.job.enabled
        assert_length(reactor.callLater.mock_calls, 1)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_enable_noop(self, reactor):
        self.job.enabled = True
        self.job_scheduler.enable()
        assert self.job.enabled
        assert_length(reactor.callLater.mock_calls, 0)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_schedule(self, reactor):
        self.job.build_new_runs = self.original_build_new_runs
        self.job_scheduler.schedule()
        assert reactor.callLater.call_count == 1

        # Args passed to callLater
        call_args = reactor.callLater.mock_calls[0][1]
        assert_equal(call_args[1], self.job_scheduler.run_job)
        secs = call_args[0]
        run = call_args[2]

        run.seconds_until_run_time.assert_called_with()
        # Assert that we use the seconds we get from the run to schedule
        assert_equal(run.seconds_until_run_time.return_value, secs)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_schedule_disabled_job(self, reactor):
        self.job.enabled = False
        self.job_scheduler.schedule()
        assert reactor.callLater.call_count == 0

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_handle_job_events_no_schedule_on_complete(self, reactor):
        self.job_scheduler.run_job = mock.Mock()
        self.job.scheduler.schedule_on_complete = False
        queued_job_run = mock.Mock()
        self.job.runs.get_first_queued = lambda: queued_job_run
        self.job_scheduler.handle_job_events(self.job, job.Job.NOTIFY_RUN_DONE)
        reactor.callLater.assert_any_call(
            0,
            self.job_scheduler.run_job,
            queued_job_run,
            run_queued=True,
        )

    def test_handle_job_events_schedule_on_complete(self):
        self.job_scheduler.schedule = mock.Mock()
        self.job.scheduler.schedule_on_complete = True
        self.job_scheduler.handle_job_events(self.job, job.Job.NOTIFY_RUN_DONE)
        self.job_scheduler.schedule.assert_called_with()

    def test_handler_unknown_event(self):
        self.job.runs.get_runs_by_state = mock.Mock()
        self.job_scheduler.handler(self.job, "some_other_event")
        self.job.runs.get_runs_by_state.assert_not_called()

    def test_handler_no_queued(self):
        self.job_scheduler.run_job = mock.Mock()

        def get_queued(state):
            if state == ActionRun.QUEUED:
                return []

        self.job.runs.get_runs_by_state = get_queued
        self.job_scheduler.handler(self.job, job.Job.NOTIFY_RUN_DONE)
        self.job_scheduler.run_job.assert_not_called()

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_run_queue_schedule(self, reactor):
        with mock.patch.object(
            self.job_scheduler,
            "schedule",
        ) as mock_schedule:
            self.job_scheduler.run_job = mock.Mock()
            self.job.scheduler.schedule_on_complete = False
            queued_job_run = mock.Mock()
            self.job.runs.get_first_queued = lambda: queued_job_run
            self.job_scheduler.run_queue_schedule()
            reactor.callLater.assert_called_once_with(
                0,
                self.job_scheduler.run_job,
                queued_job_run,
                run_queued=True,
            )
            mock_schedule.assert_called_once_with()


class TestJobSchedulerMaxRuntimeTimer(testingutils.MockTimeTestCase):
    """Tests for max_runtime timer scheduling and restoration."""

    now = datetime.datetime(2012, 3, 14, 15, 9, 20)

    @setup
    def setup_job(self):
        self.scheduler = mock.Mock()
        run_collection = mock.Mock(has_pending=False)
        node_pool = mock.Mock()
        self.job = job.Job(
            "jobname",
            self.scheduler,
            run_collection=run_collection,
            node_pool=node_pool,
        )
        self.job.max_runtime = datetime.timedelta(days=7)
        self.job_scheduler = JobScheduler(self.job)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_manual_start_schedules_termination(self, reactor):
        manual_run = mock.Mock()
        manual_run.max_runtime_deadline = None
        manual_run.max_runtime = None
        manual_run.start_time = None
        self.job.build_new_runs = mock.Mock(return_value=[manual_run])
        self.job_scheduler.manual_start()
        reactor.callLater.assert_called_with(
            7 * 24 * 3600,
            manual_run.max_runtime_exceeded,
        )
        assert manual_run.max_runtime_timer == reactor.callLater.return_value

    def _make_restored_run(self, max_runtime_deadline=None, max_runtime=None, start_time=None):
        run = mock.Mock()
        run._action_runs = []
        run.is_scheduled = False
        run.is_queued = False
        run.action_runs.cleanup_action_run = None
        run.action_runs.is_done = False
        run.max_runtime = max_runtime
        run.max_runtime_deadline = max_runtime_deadline
        run.start_time = start_time
        return run

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_with_existing_deadline(self, reactor):
        """A run with an existing deadline restores the timer from it."""
        now = self.now.timestamp()
        deadline = now + 5 * 24 * 3600.0
        run = self._make_restored_run(max_runtime_deadline=deadline)
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        reactor.callLater.assert_any_call(mock.ANY, run.max_runtime_exceeded)
        assert run.max_runtime_timer == reactor.callLater.return_value

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_no_deadline_creates_fresh(self, reactor):
        """A run with no deadline but job has max_runtime creates a fresh deadline."""
        run = self._make_restored_run(max_runtime_deadline=None)
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        reactor.callLater.assert_any_call(mock.ANY, run.max_runtime_exceeded)
        assert run.max_runtime_timer == reactor.callLater.return_value

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_with_start_time_approximates_deadline(self, reactor):
        """A run with start_time but no deadline approximates the original deadline."""
        start = self.now - datetime.timedelta(days=2)
        run = self._make_restored_run(
            max_runtime_deadline=None,
            start_time=start,
        )
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        expected_deadline = start.timestamp() + 7 * 24 * 3600
        now = self.now.timestamp()
        expected_remaining = expected_deadline - now
        reactor.callLater.assert_any_call(expected_remaining, run.max_runtime_exceeded)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_trigger_waiting_gets_fresh_window(self, reactor):
        """A trigger-waiting run (no start_time, no deadline) gets a fresh window from now."""
        run = self._make_restored_run(
            max_runtime_deadline=None,
            start_time=None,
        )
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        reactor.callLater.assert_any_call(7 * 24 * 3600.0, run.max_runtime_exceeded)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_no_max_runtime_no_timer(self, reactor):
        """A run with no deadline and no max_runtime source gets no timer."""
        run = self._make_restored_run()
        self.job.max_runtime = None
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        assert not any(call for call in reactor.callLater.call_args_list if call[0][1] == run.max_runtime_exceeded)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_skips_scheduled_runs(self, reactor):
        """Scheduled/queued runs don't get a timer."""
        run = self._make_restored_run()
        run.is_scheduled = True
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        assert not any(call for call in reactor.callLater.call_args_list if call[0][1] == run.max_runtime_exceeded)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_restore_state_skips_fully_finished(self, reactor):
        """Fully finished runs don't get a timer."""
        run = self._make_restored_run()
        run.action_runs.is_done = True
        self.job.get_job_runs_from_state = mock.Mock(return_value=[run])
        self.job.runs.get_scheduled = mock.Mock(return_value=[])

        self.job_scheduler.restore_state({}, mock.Mock())

        assert not any(call for call in reactor.callLater.call_args_list if call[0][1] == run.max_runtime_exceeded)

    @mock.patch("tron.core.job_scheduler.reactor", autospec=True)
    def test_deadline_reset_creates_timer_without_existing_deadline(self, reactor):
        """deadline_reset=True creates a timer even when no deadline exists."""
        run = self._make_restored_run()
        self.job_scheduler.schedule_termination(run, deadline_reset=True)

        reactor.callLater.assert_called_once()
        assert run.max_runtime_timer == reactor.callLater.return_value


class TestJobSchedulerOther(TestCase):
    """Test other JobScheduler functions"""

    def _make_job_scheduler(self, job_name, enabled=True):
        scheduler = mock.Mock()
        run_collection = mock.Mock()
        node_pool = mock.Mock()
        new_job = job.Job(
            job_name,
            scheduler,
            run_collection=run_collection,
            node_pool=node_pool,
            enabled=enabled,
        )
        return new_job, JobScheduler(new_job)

    @setup
    def setup_job(self):
        self.job, self.job_scheduler = self._make_job_scheduler(
            "jobname",
            True,
        )

    def test_disable(self):
        self.job.runs.cancel_pending = mock.Mock()

        self.job_scheduler.disable()

        assert not self.job.enabled
        assert self.job.runs.cancel_pending.call_count == 1

    def test_schedule_reconfigured_does_not_reuse_pending_run_time_when_changed(self):
        self.job_scheduler.previous_scheduler = mock.Mock()
        pending_run = mock.Mock(run_time=datetime.datetime(2026, 1, 1, 12, 0))
        self.job.runs.get_pending.return_value = [pending_run]
        self.job.runs.cancel_pending = mock.Mock()
        self.job.runs.remove_pending = mock.Mock()
        self.job_scheduler.create_and_schedule_runs = mock.Mock()

        self.job_scheduler.schedule_reconfigured()

        self.job.runs.cancel_pending.assert_not_called()
        self.job.runs.remove_pending.assert_called_once_with()
        self.job_scheduler.create_and_schedule_runs.assert_called_once_with(
            next_run_time=None,
        )

    def test_schedule_reconfigured_preserves_pending_run_time_when_unchanged(self):
        self.job_scheduler.previous_scheduler = self.job.scheduler
        pending_run = mock.Mock(run_time=datetime.datetime(2026, 1, 1, 12, 0))
        self.job.runs.get_pending.return_value = [pending_run]
        self.job.runs.cancel_pending = mock.Mock()
        self.job.runs.remove_pending = mock.Mock()
        self.job_scheduler.create_and_schedule_runs = mock.Mock()

        self.job_scheduler.schedule_reconfigured()

        self.job.runs.cancel_pending.assert_not_called()
        self.job.runs.remove_pending.assert_called_once_with()
        self.job_scheduler.create_and_schedule_runs.assert_called_once_with(
            next_run_time=pending_run.run_time,
        )

    def test_update_from_job_scheduler_tracks_previous_scheduler(self):
        old_scheduler = self.job.scheduler
        self.job.update_from_job = mock.Mock()
        _, new_job_scheduler = self._make_job_scheduler("jobname", True)

        self.job_scheduler.update_from_job_scheduler(new_job_scheduler)

        assert self.job_scheduler.previous_scheduler is old_scheduler

    def test_update_from_job_scheduler_disable(self):
        new_job, new_job_scheduler = self._make_job_scheduler("jobname", False)
        self.job.update_from_job = mock.Mock()
        self.job_scheduler.disable = mock.Mock()

        self.job_scheduler.update_from_job_scheduler(new_job_scheduler)

        assert self.job.update_from_job.call_args == mock.call(
            new_job_scheduler.get_job(),
        )
        assert self.job_scheduler.disable.call_count == 1

    def test_update_from_job_scheduler_enable(self):
        new_job, new_job_scheduler = self._make_job_scheduler("jobname", True)
        self.job.update_from_job = mock.Mock()
        self.job.enabled = False
        self.job.config_enabled = False
        self.job_scheduler.enable = mock.Mock()

        self.job_scheduler.update_from_job_scheduler(new_job_scheduler)

        assert self.job.update_from_job.call_args == mock.call(
            new_job_scheduler.get_job(),
        )
        assert self.job_scheduler.enable.call_count == 1

    def test_update_from_job_scheduler_no_config_change(self):
        new_job, new_job_scheduler = self._make_job_scheduler("jobname", True)
        self.job.enabled = False
        self.job.update_from_job = mock.Mock()
        self.job_scheduler.enable = mock.Mock()
        self.job_scheduler.disable = mock.Mock()

        self.job_scheduler.update_from_job_scheduler(new_job_scheduler)

        assert self.job.update_from_job.call_args == mock.call(
            new_job_scheduler.get_job(),
        )
        assert self.job_scheduler.enable.call_count == 0
        assert self.job_scheduler.disable.call_count == 0
        assert self.job.config_enabled == new_job.config_enabled
        assert not self.job.enabled


class TestJobSchedulerFactory(TestCase):
    @setup
    def setup_factory(self):
        self.context = mock.Mock()
        self.output_stream_dir = mock.Mock()
        self.time_zone = mock.Mock()
        self.max_runtime = datetime.timedelta(days=7)
        self.action_runner = mock.create_autospec(
            actioncommand.SubprocessActionRunnerFactory,
        )
        self.factory = JobSchedulerFactory(
            self.context,
            self.output_stream_dir,
            self.time_zone,
            self.action_runner,
            mock.Mock(),
            max_runtime=self.max_runtime,
        )

    def test_build(self):
        config = mock.Mock(max_runtime=None)
        with mock.patch(
            "tron.core.job_scheduler.Job",
            autospec=True,
        ) as mock_job:
            job_scheduler = self.factory.build(config)
            _, kwargs = mock_job.from_config.call_args
            assert_equal(kwargs["job_config"], config)
            assert_equal(
                job_scheduler.get_job(),
                mock_job.from_config.return_value,
            )
            assert_equal(kwargs["parent_context"], self.context)
            assert_equal(kwargs["output_path"].base, self.output_stream_dir)
            assert_equal(kwargs["action_runner"], self.action_runner)
            assert_equal(kwargs["max_runtime"], self.max_runtime)

    def test_build_prefers_job_max_runtime(self):
        job_max_runtime = datetime.timedelta(hours=2)
        config = mock.Mock(max_runtime=job_max_runtime)

        with mock.patch(
            "tron.core.job_scheduler.Job",
            autospec=True,
        ) as mock_job:
            self.factory.build(config)

        _, kwargs = mock_job.from_config.call_args
        assert_equal(kwargs["max_runtime"], job_max_runtime)
