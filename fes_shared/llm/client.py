"""Protocol-neutral result and HTTP client for JSON LLM providers."""
from __future__ import annotations

import base64
import errno
import json
import re
import time
import urllib.error
import urllib.request
from contextvars import ContextVar
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass
from http.client import HTTPException
from itertools import count
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from .audit import AuditWriteError, redact, redact_wire


_wire_capture = ContextVar('shared_llm_wire_capture', default=None)


class _CapturedResponse:
    def __init__(self, response, capture):
        self.response, self.capture = response, capture

    def __getattr__(self, name):
        return getattr(self.response, name)

    def __enter__(self):
        self.response.__enter__()
        return self

    def __exit__(self, *args):
        return self.response.__exit__(*args)

    def read(self, *args):
        try:
            data = self.response.read(*args)
        except HTTPException as exc:
            partial = getattr(exc, 'partial', None)
            if isinstance(partial, bytes):
                self.capture['chunks'].append(partial)
            raise
        self.capture['chunks'].append(data)
        return data

    def __iter__(self):
        for line in self.response:
            self.capture['chunks'].append(line)
            yield line



@dataclass
class ModelResult:
    payload: dict[str, Any] | None
    mode: str
    model: str
    prompt: str
    elapsed_ms: int
    usage: dict[str, Any] | None = None
    error: str | None = None
    params: dict[str, Any] | None = None
    raw: dict[str, Any] | None = None
    tool_calls: list[dict[str, Any]] | None = None
    requests: list[dict[str, Any]] | None = None
    conversation: dict[str, Any] | None = None


class TransportInterrupted(Exception):
    """A stream ended before a complete response and may be retried."""

    def __init__(self, error: str, data: dict[str, Any], usage: dict[str, Any] | None):
        super().__init__(error)
        self.data = data
        self.usage = usage


class ModelClient:
    """Send and decode the supported JSON/SSE provider protocols."""

    user_agent = 'superagent1-demo/1.0'
    _request_timeout = ContextVar('shared_llm_request_timeout', default=None)

    def __init__(self, route=None, *, mode='live', prompt_prefix='', timeout=None,
                  retry_attempts=1, tool_executor=None, transport=None, attempt_slot=None,
                  tool_concurrency=1, parallel_tool_names=(), parse_error=None, error_formatter=None,
                  observer=None, association=None):
        self.route = route or {}
        self.mode = mode
        self.prompt_prefix = prompt_prefix
        self.timeout = self._setting('timeout', timeout)
        self.retry_attempts = self._setting('retry_attempts', retry_attempts)
        self.tool_executor = tool_executor
        self.transport = transport
        self.attempt_slot = attempt_slot
        self.tool_concurrency = max(1, int(tool_concurrency))
        self.parallel_tool_names = frozenset(parallel_tool_names)
        self.parse_error = parse_error
        self.error_formatter = error_formatter or request_error
        self.observer = observer
        self.association = association or {}

    def _setting(self, name, fallback=None):
        if isinstance(self.route, dict):
            return self.route.get(name, fallback)
        return getattr(self.route, name, fallback)

    def request(self, system: str, context: dict[str, Any], tools=None, *,
                history_lookup=None, local_tool=None, stage=None, previous_result=None,
                prompt_prefix=None, route=None, transport=None, attempt_slot=None,
                allow_continuation_tools=False) -> ModelResult:
        """Run a complete request-local conversation and return normalized output.

        Business-specific prompt text, route settings, and tool execution are injected
        by the caller. This method owns protocol body construction, retries, tool turns,
        JSON extraction, usage aggregation, and conversation snapshots.

        Continuations disable tools by default. Opting in uses only ``tools``
        explicitly supplied for this request, never tools from a prior result.
        """
        from .conversation import assistant_items, begin_conversation, close_tool_pairs, visible_messages

        started = time.monotonic()
        route = dict(route.as_dict()) if hasattr(route, 'as_dict') else dict(route) if route is not None else self._route(stage)
        api = route.get('api', 'openai-responses')
        model = route.get('model', '')
        base_url = route.get('base_url', '')
        api_key = route.get('api_key', '')
        body_prefix = self.prompt_prefix if prompt_prefix is None else prompt_prefix
        user = body_prefix + '\n' + json.dumps(context, ensure_ascii=False)
        prompt = json.dumps({'system': system, 'context': context, 'user': user}, ensure_ascii=False)
        requests = []
        history = []
        conversation = None
        messages = []
        raw = None
        recorded_raw = None
        params = {'api': api, 'base_url': base_url, 'reasoning_effort': route.get('reasoning_effort')}
        request_id = uuid4().hex if self.observer is not None else None

        def emit(kind, **event):
            if request_id is None:
                return
            try:
                self.observer(redact({'kind': kind, 'request_id': request_id, **event}, api_key))
            except Exception:
                raise AuditWriteError(request_id, kind) from None

        if request_id:
            params['audit_request_id'] = request_id
            emit('request_started', stage=stage, model=model, api=api,
                 association=self.association,
                 previous_request_id=(previous_result.params or {}).get('audit_request_id')
                 if previous_result else None)

        def make_result(payload=None, error=None, response=None):
            emit('request_finished', error=error, usage=self._combined_usage(requests),
                 attempt_count=len(requests))
            turns = visible_messages(api, messages) if conversation is not None else []
            saved_conversation = None
            final_prompt = prompt
            if conversation is not None:
                snapshot_input = {**conversation, 'messages': turns}
                final_prompt = json.dumps({'system': conversation['system'], 'context': context,
                                           'user': user, 'conversation': snapshot_input}, ensure_ascii=False)
                if response is not None and response is not recorded_raw:
                    turns = [*turns, *assistant_items(api, response)]
                saved_conversation = {**conversation, 'messages': close_tool_pairs(api, turns)}
            return ModelResult(payload, self.mode, model, final_prompt,
                               int((time.monotonic() - started) * 1000), self._combined_usage(requests),
                               error, params, response, tool_calls=history or None,
                               requests=requests, conversation=saved_conversation)

        if self.mode != 'live':
            return make_result(error='request is live-only')
        if not (base_url and api_key and model):
            return make_result(error='missing LLM_BASE_URL/LLM_MODEL/LLM_API_KEY')
        try:
            conversation = begin_conversation(api, system, user, context, previous_result)
            system, messages = conversation['system'], conversation['messages']
            if previous_result is not None and not allow_continuation_tools:
                tools = None
            allowed = {tool['function']['name'] for tool in tools or []}
            url, body, headers = self._build_request(api, base_url, model, system, messages, tools, route)
            for turn in count(1):
                response, error, usage = self._request_retried(
                    url, api_key, body, headers, requests, turn,
                    transport=transport or self.transport,
                    attempt_slot=self.attempt_slot if attempt_slot is None else attempt_slot,
                    model=model, timeout=route.get('timeout'), retry_attempts=route.get('retry_attempts'),
                    audit_emit=emit if request_id else None, audit_request_id=request_id)
                raw = response
                if error:
                    return make_result(error=error, response=response)
                calls, text, incomplete = self._extract(api, response)
                if incomplete:
                    return make_result(error=incomplete, response=response)
                if calls:
                    if not allowed:
                        return make_result(error='unexpected tool calls', response=response)
                    if self.tool_executor is None:
                        return make_result(error='tool calls require an injected tool_executor', response=response)
                    results = []
                    entries = self._execute_tool_calls(calls, allowed, history_lookup, local_tool)
                    exhausted_error = None
                    for (call_id, name, arguments), entry in zip(calls, entries):
                        history.append(entry)
                        tool_requests = entry.get('requests')
                        if tool_requests and tool_requests[-1].get('exhausted'):
                            exhausted_error = exhausted_error or tool_requests[-1].get('error')
                        output = json.dumps(entry.get('result', entry), ensure_ascii=False)
                        tool_result = self._tool_result(api, call_id, output)
                        if api == 'anthropic-messages' and isinstance(entry.get('result'), dict) and 'error' in entry['result']:
                            tool_result['is_error'] = True
                        results.append(tool_result)
                    if exhausted_error:
                        return make_result(error=exhausted_error, response=response)
                    if api == 'anthropic-messages':
                        messages.append({'role': 'assistant', 'content': response.get('content', [])})
                        messages.append({'role': 'user', 'content': results})
                    elif api == 'openai-responses':
                        messages.extend(response.get('output', []))
                        messages.extend(results)
                    else:
                        messages.append({'role': 'assistant', **response['choices'][0]['message']})
                        messages.extend(results)
                    url, body, headers = self._build_request(api, base_url, model, system, messages, tools, route)
                    recorded_raw = response
                    continue
                if not isinstance(text, str) or not text.strip():
                    return make_result(error='empty model response', response=response)
                try:
                    payload, normalization = self._parse_output(text)
                    if not isinstance(payload, dict):
                        raise ValueError(f'root must be an object, received {type(payload).__name__}')
                except (ValueError, TypeError) as exc:
                    detail = self.parse_error(text, exc) if self.parse_error else str(exc)
                    return make_result(error=f'invalid model JSON: {detail}', response=response)
                if normalization:
                    params['output_normalization'] = normalization
                return make_result(payload=payload, response=response)
        except AuditWriteError:
            raise
        except Exception as exc:
            message = str(exc).replace(api_key, '[REDACTED]') if api_key else str(exc)
            return make_result(error=f'live request failed: {message}', response=raw)

    def _route(self, stage):
        if isinstance(self.route, dict):
            route = dict(self.route)
            staged = route.pop('stages', {}).get(stage, {}) if stage else {}
            return route | staged
        if hasattr(self.route, 'for_stage'):
            return dict(self.route.for_stage(stage))
        if hasattr(self.route, 'as_dict'):
            return self.route.as_dict()
        return {name: getattr(self.route, name) for name in (
            'api', 'model', 'base_url', 'api_key', 'reasoning_effort', 'max_output_tokens',
            'chat_output_token_field', 'timeout', 'retry_attempts') if hasattr(self.route, name)}

    @staticmethod
    def _combined_usage(requests):
        totals = {}
        def merge(target, values):
            for key, value in values.items():
                if isinstance(value, dict):
                    merge(target.setdefault(key, {}), value)
                elif type(value) is int:
                    target[key] = target.get(key, 0) + value
        for request in requests:
            if isinstance(request.get('usage'), dict):
                merge(totals, request['usage'])
        return totals or None

    def _build_request(self, api, base, model, system, messages, tools, route):
        if api == 'anthropic-messages':
            from .providers.anthropic_messages import api_base, headers
            url = api_base(base) + '/messages'
            body = {'model': model, 'system': system, 'messages': messages, 'stream': True,
                    'thinking': {'type': 'adaptive'}, 'output_config': {'effort': route.get('reasoning_effort')}}
            token_field = 'max_tokens'
            auth_headers = headers(route.get('api_key', ''))
        elif api == 'openai-chat':
            url = base.rstrip('/') + '/chat/completions'
            body = {'model': model, 'messages': [{'role': 'system', 'content': system}, *messages],
                    'response_format': {'type': 'json_object'}, 'reasoning_effort': route.get('reasoning_effort')}
            token_field = route.get('chat_output_token_field') or 'max_completion_tokens'
            auth_headers = None
        elif api == 'openai-responses':
            url = base.rstrip('/') + '/responses'
            body = {'model': model, 'instructions': system, 'input': messages,
                    'reasoning': {'effort': route.get('reasoning_effort')},
                    'text': {'format': {'type': 'json_object'}}, 'store': False, 'stream': True}
            token_field = 'max_output_tokens'
            auth_headers = None
        else:
            raise ValueError(f'unsupported LLM API {api}')
        if route.get('max_output_tokens') is not None:
            body[token_field] = route['max_output_tokens']
        if tools:
            if api == 'anthropic-messages':
                body['tools'] = [{'name': tool['function']['name'], 'description': tool['function'].get('description', ''),
                                  'input_schema': tool['function']['parameters']} for tool in tools]
                body['tool_choice'] = {'type': 'auto'}
            else:
                body['tools'] = ([{'type': 'function', 'strict': False, **tool['function']} for tool in tools]
                                 if api == 'openai-responses' else tools)
                body['tool_choice'] = 'auto'
        return url, body, auth_headers

    def _request_retried(self, url, key, body, headers, requests, turn, *, transport=None,
                          attempt_slot=None, model=None, timeout=None, retry_attempts=None,
                          audit_emit=None, audit_request_id=None):
        attempts = retry_attempts if type(retry_attempts) is int else self.retry_attempts
        attempts = attempts if type(attempts) is int else 1
        attempts = max(1, attempts)
        last = (None, None, None)
        for attempt in range(1, attempts + 1):
            started = time.monotonic()
            http_details = None
            capture = {'chunks': [], 'http_status': None}
            if audit_emit:
                endpoint = urlsplit(url)
                hostname = endpoint.hostname or ''
                if ':' in hostname and not hostname.startswith('['):
                    hostname = f'[{hostname}]'
                if endpoint.port is not None:
                    hostname += f':{endpoint.port}'
                audit_emit('attempt_started', turn=turn, attempt=attempt, model=model,
                           endpoint=f'{endpoint.scheme}://{hostname}{endpoint.path}', body=body)
            wire_token = _wire_capture.set(capture) if audit_emit else None
            try:
                with attempt_slot if attempt_slot is not None else nullcontext():
                    token = self._request_timeout.set(timeout)
                    try:
                        send = transport or self.request_once
                        last = send(url, key, body, headers=headers)
                    except urllib.error.HTTPError as exc:
                        # HTTPError owns a live response until its body is read and closed.
                        http_details = self._http_error_details(exc)
                        raise
                    finally:
                        self._request_timeout.reset(token)
                retryable = False
            except AuditWriteError:
                raise
            except Exception as exc:
                if isinstance(exc, urllib.error.HTTPError):
                    capture['http_status'] = exc.code
                retryable = (is_retryable_transport(exc) or isinstance(exc, TransportInterrupted)
                             or hasattr(exc, 'data') and hasattr(exc, 'usage'))
                data = getattr(exc, 'data', None)
                usage = getattr(exc, 'usage', None)
                detail = None
                if http_details is not None:
                    detail, data, usage = http_details
                error = self.error_formatter(exc, detail)
                if key:
                    error = error.replace(key, '[REDACTED]')
                last = (data, error, usage)
            finally:
                if wire_token is not None:
                    _wire_capture.reset(wire_token)
            data, error, usage = last
            entry = {'turn': turn, 'attempt': attempt, 'model': model, 'usage': usage, 'error': error,
                              'reported_model': data.get('model') if isinstance(data, dict) else None,
                              'elapsed_ms': int((time.monotonic() - started) * 1000),
                              'retryable': retryable, 'exhausted': retryable and attempt == attempts}
            if audit_emit:
                entry['audit_request_id'] = audit_request_id
                wire = redact_wire(b''.join(capture['chunks']), key)
                audit_emit('attempt_finished', **{k: v for k, v in entry.items() if k != 'audit_request_id'},
                           response=data, http_status=capture['http_status'],
                           wire_body_base64=base64.b64encode(wire).decode() if wire else None)
            requests.append(entry)
            if not retryable or attempt == attempts:
                return data, error, usage
        return last

    @staticmethod
    def _http_error_details(exc):
        try:
            body = exc.read() if _wire_capture.get() is not None else exc.read(64 * 1024)
            if (capture := _wire_capture.get()) is not None:
                capture['chunks'].append(body)
        except (OSError, HTTPException, ValueError) as error:
            if (capture := _wire_capture.get()) is not None and isinstance(getattr(error, 'partial', None), bytes):
                capture['chunks'].append(error.partial)
            return str(exc.reason), {}, None
        finally:
            try:
                exc.close()
            except (OSError, ValueError):
                pass
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError):
            data = None
        detail = body[:1500].decode(errors='replace') or str(exc.reason)
        data = data if isinstance(data, dict) else {}
        usage = data.get('usage')
        return detail, data, usage if isinstance(usage, dict) else None

    def _parse_output(self, text):
        payload, normalization = self._parse_model_object_with_normalization(text)
        if not isinstance(payload, dict):
            raise ValueError(f'model response must be a JSON object, received {type(payload).__name__}')
        return payload, normalization


    @staticmethod
    def parse_model_object(text):
        payload, normalization = ModelClient._parse_model_object_with_normalization(text)
        return payload, normalization == 'markdown_json_fence'

    @staticmethod
    def _parse_model_object_with_normalization(text):
        try:
            return json.loads(text), None
        except json.JSONDecodeError:
            dsml_suffix = '</｜｜DSML｜｜ parameter>\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>'
            if text.endswith(dsml_suffix):
                try:
                    return json.loads(text[:-len(dsml_suffix)]), 'dsml_json_closing_suffix'
                except json.JSONDecodeError:
                    pass
            match = re.fullmatch(r'\s*```(?:json)?[ \t]*\r?\n(.*?)\r?\n```\s*',
                                 text, re.IGNORECASE | re.DOTALL)
            if match is None:
                raise
            return json.loads(match.group(1)), 'markdown_json_fence'

    def _execute_tool_calls(self, calls, allowed, history_lookup, local_tool):
        entries = [None] * len(calls)
        index = 0
        while index < len(calls):
            batch_end = index
            while self.tool_concurrency > 1 and batch_end < len(calls):
                if calls[batch_end][1] not in self.parallel_tool_names:
                    break
                batch_end += 1
            if batch_end == index:
                _, name, arguments = calls[index]
                entries[index] = self.tool_executor(name, arguments, allowed, history_lookup, local_tool)
                index += 1
                continue
            batch = calls[index:batch_end]
            if len(batch) == 1:
                _, name, arguments = batch[0]
                entries[index] = self.tool_executor(name, arguments, allowed, history_lookup, None)
            else:
                with ThreadPoolExecutor(max_workers=min(self.tool_concurrency, len(batch))) as pool:
                    futures = [pool.submit(self.tool_executor, name, arguments, allowed, history_lookup, None)
                               for _, name, arguments in batch]
                    entries[index:batch_end] = [future.result() for future in futures]
            index = batch_end
        return entries

    @staticmethod
    def _tool_result(api, call_id, content):
        if api == 'anthropic-messages':
            return {'type': 'tool_result', 'tool_use_id': call_id, 'content': content}
        if api == 'openai-responses':
            return {'type': 'function_call_output', 'call_id': call_id, 'output': content}
        return {'role': 'tool', 'tool_call_id': call_id, 'content': content}

    @staticmethod
    def _extract(api, response):
        if api == 'anthropic-messages':
            reason = response.get('stop_reason')
            if reason not in ('end_turn', 'tool_use', 'stop_sequence'):
                return [], '', f'Anthropic response incomplete: {reason or response.get("error")}'
            content = response.get('content', [])
            calls = [(block['id'], block.get('name'), block.get('input')) for block in content
                     if block.get('type') == 'tool_use']
            if bool(calls) != (reason == 'tool_use'):
                return [], '', 'Anthropic tool blocks do not match stop_reason'
            return calls, ''.join(block.get('text', '') for block in content if block.get('type') == 'text'), None
        if api == 'openai-responses':
            if response.get('status') in ('failed', 'incomplete'):
                return [], '', f'response {response["status"]}: {response.get("incomplete_details") or response.get("error")}'
            output = response.get('output', [])
            calls = [(item['call_id'], item.get('name'), item.get('arguments')) for item in output
                     if item.get('type') == 'function_call']
            text = ''.join(block.get('text', '') for item in output if item.get('type') == 'message'
                           for block in item.get('content', []) if block.get('type') == 'output_text')
            return calls, text, None
        choice = response['choices'][0]
        if choice.get('finish_reason') in ('length', 'content_filter'):
            return [], '', f'chat incomplete: {choice["finish_reason"]}'
        message = choice['message']
        calls = [(item['id'], item['function'].get('name'), item['function'].get('arguments'))
                 for item in message.get('tool_calls') or []]
        return calls, message.get('content'), None

    def request_once(self, url: str, key: str, body: dict[str, Any], *,
                     headers: dict[str, str] | None = None):
        path = urlsplit(url).path.rstrip('/')
        if path.endswith('/messages'):
            from .providers import anthropic_messages
            provider = anthropic_messages
        elif path.endswith('/responses'):
            from .providers import openai_responses
            provider = openai_responses
        else:
            from .providers import openai_chat
            provider = openai_chat
        return provider.request_once(self, url, key, body, headers=headers)

    def open(self, url: str, key: str, body: dict[str, Any], *, headers: dict[str, str] | None = None):
        auth_headers = {'Authorization': 'Bearer ' + key} if headers is None else headers
        request = urllib.request.Request(url, data=json.dumps(body).encode(), headers={
            'Content-Type': 'application/json', 'User-Agent': self.user_agent, **auth_headers,
        })
        response = urllib.request.urlopen(request, timeout=self._request_timeout.get())
        if (capture := _wire_capture.get()) is not None:
            capture['http_status'] = getattr(response, 'status', None)
            return _CapturedResponse(response, capture)
        return response

    @staticmethod
    def sse_data(response):
        parts = []
        for line in response:
            line = line.rstrip(b'\r\n')
            if not line and parts:
                yield b'\n'.join(parts)
                parts = []
            elif line.startswith(b'data:'):
                parts.append(line[5:].removeprefix(b' '))
        if parts:
            yield b'\n'.join(parts)

    @classmethod
    def read_responses_stream(cls, response):
        partial = {'events': []}
        usage = None
        try:
            for fragment in cls.sse_data(response):
                if fragment.strip() == b'[DONE]':
                    break
                event = json.loads(fragment)
                event_type = event.get('type')
                data = event.get('response') or {}
                reported_usage = data.get('usage')
                if not isinstance(reported_usage, dict):
                    reported_usage = event.get('usage')
                if isinstance(reported_usage, dict):
                    usage = reported_usage
                if data.get('model'):
                    partial['model'] = data['model']
                if event_type == 'response.completed':
                    return event['response'], None, usage
                if event_type in ('error', 'response.failed', 'response.incomplete'):
                    upstream_error = data.get('error') or event.get('error') or event
                    terminal = {**event, 'model': partial['model']} if 'model' in partial else event
                    if is_upstream_stream_interruption(upstream_error):
                        raise TransportInterrupted(f'stream failed: {upstream_error}', terminal, usage)
                    detail = event.get('message') or data.get('error') or data.get('incomplete_details') or event_type
                    return terminal, f'stream failed: {detail}', usage
                if event_type in ('response.output_text.delta', 'response.created'):
                    partial['events'].append(event)
        except TransportInterrupted:
            raise
        except Exception as exc:
            error = request_error(exc)
            if isinstance(exc, json.JSONDecodeError):
                raise TransportInterrupted('stream ended without response.completed', partial, usage) from exc
            if is_retryable_transport(exc):
                raise TransportInterrupted(error, partial, usage) from exc
            return partial, error, usage
        raise TransportInterrupted('stream ended without response.completed', partial, usage)


def is_upstream_stream_interruption(error):
    return isinstance(error, dict) and error.get('code') == 'upstream_stream_incomplete'


def is_retryable_transport(exc: Exception) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in (408, 429, 500, 502, 503, 504)
    if isinstance(exc, urllib.error.URLError):
        exc = exc.reason
    return isinstance(exc, (TimeoutError, ConnectionError, HTTPException)) or (
        isinstance(exc, OSError) and exc.errno in (errno.ETIMEDOUT, errno.ENETUNREACH, errno.EHOSTUNREACH)
    )


def request_error(exc: Exception, detail: str | None = None) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        return f'HTTP {exc.code}: {detail or exc.reason}'
    return f'live request failed: {exc}'
