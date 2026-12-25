import logging
from collections import defaultdict
from collections.abc import Mapping

log = logging.getLogger(__name__)


class Machine:
    @staticmethod
    def from_machine(machine: "Machine", initial: str | None = None, state: str | None = None) -> "Machine":
        new_machine = Machine.__new__(Machine)
        # Transition definitions are fixed, but check() can add a terminal
        # state to the outer defaultdict. Keep those insertions local.
        new_machine.transitions = machine.transitions.copy()
        new_machine.transition_names = machine.transition_names
        new_machine.states = machine.states
        new_machine._initialize_state(machine.initial if initial is None else initial, state)
        return new_machine

    def __init__(self, initial: str, **transitions: Mapping[str, str]) -> None:
        super().__init__()
        self.transitions = defaultdict(dict, transitions)
        self.transition_names = frozenset(name for edges in transitions.values() for name in (edges or {}))
        self.states = frozenset(transitions).union(
            state for edges in transitions.values() for state in (edges or {}).values()
        )
        self._initialize_state(initial)

    def _initialize_state(self, initial: str, state: str | None = None) -> None:
        if initial not in self.states:
            raise RuntimeError(
                f"invalid machine: {initial} not in {set(self.states)}",
            )
        self.state = initial if state is None else state
        self.initial = initial

    def set_state(self, state):
        if state not in self.states:
            raise RuntimeError(f"invalid state: {state} not in {set(self.states)}")
        self.state = state

    def reset(self):
        self.state = self.initial

    def check(self, transition):
        """Check if the state can be transitioned via `transition`. Returns the
        destination state.
        """
        next_state = self.transitions[self.state].get(transition, None)
        return next_state

    def transition(self, transition):
        """Checks if machine can be transitioned from current state using
        provided transition name. Returns True if transition has taken place.
        Listeners for this change will also be notified before returning.
        """
        next_state = self.check(transition)
        if next_state is None:
            return False

        log.debug(f"transitioning from {self.state} to {next_state}")
        self.state = next_state
        return True

    def __repr__(self):
        return f"<Machine S={self.state} T=({self.transitions!r})>"
