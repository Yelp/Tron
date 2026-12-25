import gc
import shutil
import tempfile
import time
from unittest import mock

import pytest

from testifycompat import assert_equal
from testifycompat import run
from testifycompat import setup
from testifycompat import teardown
from testifycompat import TestCase
from tests.testingutils import autospec_method
from tron import actioncommand
from tron import mcp
from tron.config import config_parse
from tron.config import ConfigError
from tron.config import manager
from tron.core.job_collection import JobCollection
from tron.serialize.runstate import statemanager


class TestMasterControlProgram:

    TEST_CONFIG = "tests/data/test_config.yaml"

    @pytest.fixture(autouse=True)
    def setup_mcp(self):
        self.working_dir = tempfile.mkdtemp()
        self.config_path = tempfile.mkdtemp()
        self.boot_time = time.time()
        self.mcp = mcp.MasterControlProgram(self.working_dir, self.config_path, self.boot_time)
        self.mcp.state_watcher = mock.create_autospec(
            statemanager.StateChangeWatcher,
        )
        yield
        shutil.rmtree(self.config_path)
        shutil.rmtree(self.working_dir)

    def test_initial_setup_loads_once_and_reconfigure_loads_fresh_config(self):
        autospec_method(self.mcp.apply_config)
        autospec_method(self.mcp.restore_state)
        autospec_method(self.mcp.config.load, side_effect=self.mcp.config.load)
        self.mcp.config.name_mapping = {
            "MASTER": {"action_runner": {"runner_type": "subprocess", "remote_exec_path": "/custom/bin"}},
        }
        self.mcp.initial_setup()

        self.mcp.config.load.assert_called_once_with()
        self.mcp.apply_config.assert_called_once()
        self.mcp.restore_state.assert_called_once_with(
            actioncommand.SubprocessActionRunnerFactory(status_path="/tmp", exec_path="/custom/bin"),
        )

        self.mcp.config.name_mapping["MASTER"]["action_runner"] = {"runner_type": "none"}
        self.mcp.reconfigure()

        assert self.mcp.config.load.call_count == 2
        assert self.mcp.apply_config.call_args.args[0].get_master().action_runner.runner_type == "none"
        self.mcp.restore_state.assert_called_once()

    def test_initial_setup_propagates_invalid_config_before_restore(self):
        autospec_method(self.mcp.apply_config)
        autospec_method(self.mcp.restore_state)
        self.mcp.config.name_mapping = {}

        with pytest.raises(ConfigError, match="requires a MASTER namespace"):
            self.mcp.initial_setup()

        self.mcp.apply_config.assert_not_called()
        self.mcp.restore_state.assert_not_called()
        self.mcp.state_watcher.disabled.return_value.__exit__.assert_called_once()
        assert gc.isenabled()

    def test_initial_setup_pauses_gc(self):
        gc_enabled_during_setup = []
        with mock.patch.object(
            self.mcp,
            "_initial_setup",
            side_effect=lambda: gc_enabled_during_setup.append(gc.isenabled()),
        ):
            assert gc.isenabled()
            self.mcp.initial_setup()

        assert gc_enabled_during_setup == [False]
        assert gc.isenabled()

    def test_initial_setup_reenables_gc_on_failure(self):
        with mock.patch.object(self.mcp, "_initial_setup", side_effect=ValueError("restore failed")):
            with pytest.raises(ValueError):
                self.mcp.initial_setup()

        assert gc.isenabled()

    def test_cyclic_gc_paused_leaves_gc_disabled_if_it_already_was(self):
        gc.disable()
        try:
            with mcp.cyclic_gc_paused():
                assert not gc.isenabled()
            assert not gc.isenabled()
        finally:
            gc.enable()

    def test_reconfigure_default(self):
        autospec_method(self.mcp._load_config)
        self.mcp.state_watcher = mock.MagicMock()
        self.mcp.reconfigure()
        self.mcp._load_config.assert_called_with(reconfigure=True, namespace_to_reconfigure=None)

    def test_reconfigure_namespace(self):
        autospec_method(self.mcp._load_config)
        self.mcp.state_watcher = mock.MagicMock()
        self.mcp.reconfigure(namespace="foo")
        self.mcp._load_config.assert_called_with(reconfigure=True, namespace_to_reconfigure="foo")

    @pytest.mark.parametrize(
        "reconfigure,namespace",
        [
            (False, None),
            (True, None),
            (True, "foo"),
        ],
    )
    def test_load_config(self, reconfigure, namespace):
        autospec_method(self.mcp.apply_config)
        self.mcp.config = mock.create_autospec(manager.ConfigManager)
        self.mcp._load_config(reconfigure, namespace)
        self.mcp.state_watcher.disabled.assert_called_with()
        self.mcp.apply_config.assert_called_with(
            self.mcp.config.load.return_value,
            reconfigure=reconfigure,
            namespace_to_reconfigure=namespace,
        )

    @pytest.mark.parametrize(
        "reconfigure,namespace",
        [
            (False, None),
            (True, None),
            (True, "foo"),
            (True, "MASTER"),
        ],
    )
    @mock.patch("tron.mcp.KubernetesClusterRepository", autospec=True)
    @mock.patch("tron.mcp.MesosClusterRepository", autospec=True)
    @mock.patch("tron.mcp.node.NodePoolRepository", autospec=True)
    def test_apply_config(self, mock_repo, mock_cluster_repo, mock_k8s_cluster_repo, reconfigure, namespace):
        config_container = mock.create_autospec(config_parse.ConfigContainer)
        master_config = config_container.get_master.return_value
        autospec_method(self.mcp.jobs.update_from_config)
        autospec_method(self.mcp.build_job_scheduler_factory)
        self.mcp.apply_config(config_container, reconfigure, namespace)
        self.mcp.state_watcher.update_from_config.assert_called_with(
            master_config.state_persistence,
        )
        assert_equal(self.mcp.context.base, master_config.command_context)

        mock_repo.update_from_config.assert_called_with(
            master_config.nodes,
            master_config.node_pools,
            master_config.ssh_options,
        )
        mock_cluster_repo.configure.assert_called_with(
            master_config.mesos_options,
        )
        mock_k8s_cluster_repo.configure.assert_called_with(
            master_config.k8s_options,
        )
        self.mcp.build_job_scheduler_factory(master_config, mock.Mock())

        expected_namespace_to_update = None if namespace == "MASTER" else namespace
        self.mcp.jobs.update_from_config.assert_called_once_with(
            config_container.get_jobs(),
            self.mcp.build_job_scheduler_factory.return_value,
            reconfigure,
            expected_namespace_to_update,
        )
        self.mcp.state_watcher.watch_all.assert_called_once_with(
            self.mcp.jobs.update_from_config.return_value,
            mock.ANY,
        )

    def test_update_state_watcher_config_changed(self):
        self.mcp.state_watcher.update_from_config.return_value = True
        self.mcp.jobs = mock.create_autospec(JobCollection)
        self.mcp.jobs.__iter__.return_values = {
            "a": mock.Mock(),
            "b": mock.Mock(),
        }
        state_config = mock.Mock()
        self.mcp.update_state_watcher_config(state_config)
        self.mcp.state_watcher.update_from_config.assert_called_with(
            state_config,
        )
        assert_equal(
            self.mcp.state_watcher.save_job.mock_calls,
            [mock.call(j.job) for j in self.mcp.jobs],
        )

    def test_update_state_watcher_config_no_change(self):
        self.mcp.state_watcher.update_from_config.return_value = False
        self.mcp.jobs = {"a": mock.Mock(), "b": mock.Mock()}
        state_config = mock.Mock()
        self.mcp.update_state_watcher_config(state_config)
        assert not self.mcp.state_watcher.save_job.mock_calls


class TestMasterControlProgramRestoreState(TestCase):
    @setup
    def setup_mcp(self):
        self.working_dir = tempfile.mkdtemp()
        self.config_path = tempfile.mkdtemp()
        self.boot_time = time.time()
        self.mcp = mcp.MasterControlProgram(self.working_dir, self.config_path, self.boot_time)
        self.mcp.jobs = mock.create_autospec(JobCollection)
        self.mcp.state_watcher = mock.create_autospec(
            statemanager.StateChangeWatcher,
        )

    @teardown
    def teardown_mcp(self):
        shutil.rmtree(self.working_dir)
        shutil.rmtree(self.config_path)

    def test_restore_state(self):
        job_state_data = {"1": "things", "2": "things"}
        state_data = {
            "job_state": job_state_data,
        }
        self.mcp.state_watcher.restore.return_value = state_data
        action_runner = mock.Mock()
        self.mcp.restore_state(action_runner)
        self.mcp.jobs.restore_state.assert_called_with(job_state_data, action_runner)


if __name__ == "__main__":
    run()
