"""A two-phase repair loop with model calls and business execution left to callers."""
from copy import deepcopy

from .patches import apply_repair_response, describe_value, format_error
from .state import RepairRequest, RepairStep


_UNSET = object()


class RepairSession:
    def __init__(self, *, limit=2, result_key='decision', apply_response=None,
                 full_response_only=False, sticky_rewrite=True):
        if type(limit) is not int or limit < 0:
            raise ValueError('limit must be a nonnegative integer')
        self.limit = limit
        self.result_key = result_key
        self.apply_response = apply_response
        self.full_response_only = full_response_only
        self.sticky_rewrite = sticky_rewrite
        self.attempt = 0
        self.status = 'new'
        self.draft = None
        self.feedback = {}
        self.allowed_paths = []
        self.allowed_remove_paths = []
        self.previous_error = None
        self.previous_error_kind = None
        self.error = None
        self.failure_kind = None
        self.original_result = None
        self.previous_result = None
        self.rewrite_source = None
        self.mode = 'initial'
        self.history = []

    @property
    def request(self):
        if self.status != 'repair':
            return None
        return RepairRequest(
            self.attempt, self.mode,
            deepcopy(self.rewrite_source if self.mode == 'rewrite' else self.draft),
            deepcopy(self.feedback), list(self.allowed_paths), list(self.allowed_remove_paths),
            self.previous_error, self.original_result, self.previous_result, self.previous_error_kind,
        )

    def _step(self):
        return RepairStep(self.status, deepcopy(self.draft), self.request, self.error,
                          self.failure_kind, self.previous_error, self.previous_error_kind)

    def to_dict(self, *, encode_result=None):
        """Snapshot state. Supply a codec for application-owned response objects."""
        state = {key: deepcopy(value) for key, value in vars(self).items()
                 if key not in ('apply_response', 'original_result', 'previous_result')}
        for key in ('original_result', 'previous_result'):
            value = getattr(self, key)
            state[key] = encode_result(value) if value is not None and encode_result else deepcopy(value)
        state['version'] = 1
        state['requires_apply_response'] = self.apply_response is not None
        return state

    @classmethod
    def from_dict(cls, state, *, decode_result=None, apply_response=None):
        """Restore a snapshot without repeating a model call or business execution."""
        if state.get('version') != 1:
            raise ValueError('unsupported repair state version')
        if state.get('requires_apply_response') and apply_response is None:
            raise ValueError('restoring this repair state requires apply_response')
        session = cls(limit=state['limit'], result_key=state['result_key'],
                      apply_response=apply_response, full_response_only=state['full_response_only'],
                      sticky_rewrite=state['sticky_rewrite'])
        for key in vars(session):
            if key == 'apply_response':
                continue
            value = deepcopy(state[key])
            if key in ('original_result', 'previous_result') and value is not None and decode_result:
                value = decode_result(value)
            setattr(session, key, value)
        return session

    def advance(self, *, response=_UNSET, feedback=_UNSET, allowed_paths=None,
                allowed_remove_paths=(), rewrite=False):
        """Consume a response or external validation feedback, exactly one at a time."""
        if (response is _UNSET) == (feedback is _UNSET):
            raise ValueError('provide exactly one of response or feedback')
        if response is not _UNSET:
            return self._receive(response)
        return self._validate(feedback, allowed_paths, allowed_remove_paths, rewrite)

    def _receive(self, response):
        if self.status not in ('new', 'repair'):
            raise ValueError('a response requires a new session or pending repair request')
        if self.status == 'new':
            self.original_result = response
        self.previous_result = response
        self.previous_error = None
        self.previous_error_kind = None
        error = getattr(response, 'error', None)
        if error and not format_error(error):
            self.status, self.error, self.failure_kind = 'failed', error, 'transport'
            return self._step()
        if error:
            self.previous_error = error
            self.previous_error_kind = 'format'
        else:
            payload = getattr(response, 'payload', None)
            try:
                if not isinstance(payload, dict):
                    raise ValueError(f'根节点应为 JSON 对象，收到 {describe_value(payload)}。请重出完整 JSON 对象。')
                if self.full_response_only and 'patches' in payload:
                    raise ValueError('本轮应提交完整 JSON 对象，收到 patches 补丁响应。')
                if self.draft is None or self.mode == 'rewrite':
                    self.draft = deepcopy(payload)
                else:
                    applier = self.apply_response or apply_repair_response
                    keys = (self.result_key,) if isinstance(self.result_key, str) else self.result_key
                    key = next((key for key in keys if key in payload), keys[0])
                    self.draft = applier(deepcopy(self.draft), payload, self.allowed_paths,
                                         result_key=key, allowed_remove_paths=self.allowed_remove_paths)
            except ValueError as exc:
                self.previous_error = str(exc)
                self.previous_error_kind = ('bounds' if 'allowed_paths' in str(exc) or
                                            'allowed_remove_paths' in str(exc) or
                                            '未授权' in str(exc) else 'response')
        self.history.append({'attempt': self.attempt, 'mode': self.mode,
                             'previous_error': self.previous_error,
                             'previous_error_kind': self.previous_error_kind,
                             'draft': deepcopy(self.draft)})
        self.status = 'validate'
        if self.draft is None:
            return self._validate({}, None, (), False)
        return self._step()

    def _validate(self, feedback, allowed_paths, allowed_remove_paths, rewrite):
        if self.status != 'validate':
            raise ValueError('feedback requires a response awaiting external validation')
        self.feedback = deepcopy(feedback)
        if self.previous_error:
            if isinstance(self.feedback, dict):
                self.feedback[''] = self.previous_error
        if not self.feedback and not self.previous_error:
            self.status = 'complete'
            return self._step()
        if self.attempt >= self.limit:
            self.status, self.failure_kind = 'failed', 'budget'
            self.error = 'repair budget exhausted: ' + str(self.feedback)
            return self._step()
        if (not self.sticky_rewrite and not rewrite and not self.previous_error
                and not self.full_response_only):
            self.rewrite_source = None
        if (rewrite or self.full_response_only) and self.rewrite_source is None:
            self.rewrite_source = deepcopy(self.draft)
        self.mode = ('rewrite' if self.rewrite_source is not None else
                     'fields' if self.draft is not None else 'regenerate')
        paths = self.feedback if isinstance(self.feedback, dict) else [
            issue.get('path', '') for issue in self.feedback]
        self.allowed_paths = list(allowed_paths) if allowed_paths is not None else [
            path for path in paths if path.startswith('/') and path != '/$']
        self.allowed_remove_paths = list(allowed_remove_paths)
        if self.mode != 'fields':
            self.allowed_paths = []
            self.allowed_remove_paths = []
        self.attempt += 1
        self.status = 'repair'
        return self._step()
