"""Drive stages that yield a model call between coordinator-owned operations."""
from dataclasses import dataclass
from functools import partial


@dataclass(frozen=True)
class TaggerCall:
    """Run ordered intake's re-tag on the same pool as initial tagging."""

    call: partial

    def __call__(self):
        return self.call()


def _resume(steps, receive):
    # Deliver model failures at the yield so the stage can apply its usual policy.
    try:
        result = receive()
    except Exception as error:
        return steps.throw(error)
    return steps.send(result)


def run_inline(steps):
    """Drive the same stage for synchronous entry points."""
    call = partial(steps.send, None)
    while True:
        try:
            request = call()
        except StopIteration as done:
            return done.value
        call = partial(_resume, steps, request)


class PendingModelWork:
    def __init__(self, steps):
        self.steps = steps
        self.future = None

    def advance(self, submit):
        """Return (progressed, result). A suspended stage has no result yet."""
        if self.future is not None and not self.future.done():
            return False, None
        try:
            request = (self.steps.send(None) if self.future is None else
                       _resume(self.steps, self.future.result))
        except StopIteration as done:
            self.future = None
            return True, done.value
        self.future = submit(request)
        return True, None
