import pytest

from testifycompat import assert_equal
from testifycompat import setup
from testifycompat import TestCase
from tron.utils import state


class TestStateMachineSimple(TestCase):
    @setup
    def build_machine(self):
        self.state_green = "green"
        self.state_red = "red"

        self.machine = state.Machine(self.state_red, red=dict(true="green"))

    def test_transition_many(self):
        # Stay the same
        assert not self.machine.transition("missing")
        assert_equal(self.machine.state, self.state_red)

        # Traffic has arrived
        self.machine.transition("true")
        assert_equal(self.machine.state, self.state_green)

        # Still traffic
        self.machine.transition("true")
        assert_equal(self.machine.state, self.state_green)

    def test_check(self):
        assert not self.machine.check(False)
        assert_equal(self.machine.check("true"), self.state_green)
        assert_equal(self.machine.state, self.state_red)

    def test_clone_shares_immutable_metadata(self):
        clone = state.Machine.from_machine(self.machine)

        assert isinstance(clone.states, frozenset)
        assert clone.states is self.machine.states
        assert clone.states == {"red", "green"}
        assert isinstance(clone.transition_names, frozenset)
        assert clone.transition_names is self.machine.transition_names
        assert clone.transition_names == {"true"}

    def test_clone_terminal_lookup_is_local(self):
        clone = state.Machine.from_machine(self.machine)
        sibling = state.Machine.from_machine(self.machine)

        assert clone.transitions["red"] is self.machine.transitions["red"]
        assert clone.transition("true")
        assert not clone.transition("missing")
        assert clone.state == "green"
        assert clone.transitions.get("green") == {}
        assert "green" not in self.machine.transitions
        assert "green" not in sibling.transitions
        assert self.machine.state == sibling.state == "red"

    def test_clone_initial_and_reset(self):
        self.machine.transition("true")
        clone = state.Machine.from_machine(self.machine)
        assert clone.state == "red"

        restored = state.Machine.from_machine(self.machine, initial="green", state="red")
        assert restored.state == "red"
        restored.reset()
        assert restored.state == "green"
        assert self.machine.initial == clone.initial == "red"

    def test_clone_validates_initial_but_not_restored_state(self):
        with pytest.raises(RuntimeError, match="invalid machine: legacy"):
            state.Machine.from_machine(self.machine, initial="legacy")

        clone = state.Machine.from_machine(self.machine, state="legacy")
        assert clone.state == "legacy"
        clone.reset()
        assert clone.state == "red"


class TestStateMachineMultiOption(TestCase):
    @setup
    def build_machine(self):
        # Generalized rules of a conversation
        # If they are talking, we should listen
        # If they are listening, we should talk
        # If they are ignoring us we should get angry
        self.machine = state.Machine(
            "listening",
            listening=dict(listening="talking"),
            talking=dict(ignoring="angry", talking="listening"),
        )

    def test_transition_many(self):
        # Talking, we should listen
        self.machine.transition("talking")
        assert_equal(self.machine.state, "listening")

        # Now be polite
        self.machine.transition("listening")
        assert_equal(self.machine.state, "talking")

        self.machine.transition("listening")
        assert_equal(self.machine.state, "talking")

        # But they are tired of us...
        self.machine.transition("ignoring")
        assert_equal(self.machine.state, "angry")

    def test_transition_set(self):
        expected = {"listening", "talking", "ignoring"}
        assert_equal(set(self.machine.transition_names), expected)
