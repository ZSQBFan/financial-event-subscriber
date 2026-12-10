from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from dataclasses import dataclass
from itertools import count
from threading import BoundedSemaphore
from typing import Any, Callable

from . import anthropic_messages, tools as web_tools
from .config import (ANTHROPIC_MESSAGES, APIS, CHAT_OUTPUT_TOKEN_FIELDS, DEFAULT_API, DEFAULT_FAKE_MODEL,
                     DEFAULT_MODE, DEFAULT_REASONING_EFFORT, DEFAULT_TAXONOMY, MODEL_STAGES, MODES,
                     OBJECT_TAXONOMIES, STAGE_MODEL_FIELDS, TOOL_CONCURRENCY, configured_value,
                     model_api_key, positive_int, stage_model_env)
from .object_tagging import DIRECTORY_TOOLS, DirectoryView
from .output_repair import MISSING, describe_value, json_error, legacy_pointer, worker_fields
from .prompts import (PROMPT_VERSION as PROMPT_VERSION, load_prompt, repair_prompt,
                      tagger_prompt, worker_prompt)
from .tag_history import HISTORY_TOOL

# Only scheduler executor threads bind a permit. Tool pools use their own limits.
model_attempt_slot = ContextVar('model_attempt_slot', default=None)


_JSON_FENCE = re.compile(r'```(?:json)?[ \t]*\r?\n(.*?)\r?\n```', re.IGNORECASE | re.DOTALL)


def _parse_model_object(text: str) -> tuple[dict[str, Any], bool]:
    fenced = False
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        match = _JSON_FENCE.fullmatch(text.strip())
        if match is None:
            raise
        payload = json.loads(match[1])
        fenced = True
    if not isinstance(payload, dict):
        raise ValueError(f'根节点应为 JSON 对象，收到 {describe_value(payload)}')
    return payload, fenced

def _combined_usage(requests: list[dict[str, Any]]) -> dict[str, Any] | None:
    def combine(target, values):
        for key, value in values.items():
            if isinstance(value, dict):
                combine(target.setdefault(key, {}), value)
            elif type(value) is int:
                target[key] = target.get(key, 0) + value

    totals = {}
    for request in requests:
        if isinstance(request['usage'], dict):
            combine(totals, request['usage'])
    return totals or None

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

class ModelAdapter:
    def __init__(self, mode: str = DEFAULT_MODE, *, taxonomy: str = DEFAULT_TAXONOMY,
                 model: str | None = None, base_url: str | None = None, api: str | None = None,
                 reasoning_effort: str | None = None, tool_concurrency: int | None = None,
                 stage_overrides: dict[str, dict[str, str | int | None]] | None = None,
                 max_output_tokens: int | None = None, chat_output_token_field: str | None = None):
        if mode not in MODES:
            raise ValueError('mode must be fake or live')
        if taxonomy not in OBJECT_TAXONOMIES:
            raise ValueError('unknown tag taxonomy')
        self.mode = mode
        self.taxonomy = taxonomy
        self.tool_concurrency = max(1, int(configured_value(tool_concurrency, 'LLM_TOOL_CONCURRENCY', TOOL_CONCURRENCY)))
        self._web_slots = BoundedSemaphore(self.tool_concurrency)
        self.model = configured_value(model, 'LLM_MODEL', DEFAULT_FAKE_MODEL if mode == 'fake' else '')
        self._base_url = base_url
        self._api = api
        self._reasoning_effort = reasoning_effort
        self._max_output_tokens = configured_value(max_output_tokens, 'LLM_MAX_OUTPUT_TOKENS', None)
        self._chat_output_token_field = configured_value(chat_output_token_field, 'LLM_CHAT_OUTPUT_TOKEN_FIELD', None)
        self._prepared_routes = {}
        self._stage_overrides = {}
        for stage in MODEL_STAGES:
            options = (stage_overrides or {}).get(stage, {})
            overrides = {field: configured_value(options.get(field), stage_model_env(stage, field), None)
                         for field in STAGE_MODEL_FIELDS}
            self._stage_overrides[stage] = {field: value for field, value in overrides.items() if value is not None}

    def model_settings(self, stage: str | None = None) -> dict[str, Any]:
        defaults = dict(model=self.model, api=self.api, reasoning_effort=self.reasoning_effort,
                        max_output_tokens=self._max_output_tokens, chat_output_token_field=self._chat_output_token_field)
        settings = defaults | self._stage_overrides.get(stage, {})
        return {field: value for field, value in settings.items() if value is not None}

    def prepare_model_settings(self, stages=MODEL_STAGES) -> dict[str, dict[str, Any]]:
        """Resolve each live route before a run starts its model tasks."""
        base = self.base_url
        discovered = {}
        routes = {}
        for stage in stages:
            key = model_api_key(stage)
            settings = self._resolve_model_settings(stage, self.model_settings(stage), base, key, discovered)
            routes[stage] = (settings, base, key)
        self._prepared_routes.update(routes)
        return {stage: settings.copy() for stage, (settings, _, _) in routes.items()}

    @staticmethod
    def _resolve_model_settings(stage, settings, base, key, discovered):
        api, model = settings['api'], settings['model']
        if api not in APIS:
            raise ValueError(f'{stage or "global"}: unsupported LLM_API {api}; expected {", ".join(APIS)}')
        limit = settings.get('max_output_tokens')
        if limit is not None:
            try:
                settings['max_output_tokens'] = positive_int(str(limit))
            except ValueError:
                raise ValueError(f'{stage or "global"}: max_output_tokens must be a positive integer') from None
            settings['max_output_tokens_source'] = 'configured'
        elif api == ANTHROPIC_MESSAGES:
            route = (base, model, key)
            try:
                if not (base.strip() and key.strip() and model.strip()):
                    raise ValueError('missing model, base URL or API key')
                if route not in discovered:
                    discovered[route] = anthropic_messages.model_output_limit(base, model, key)
            except ValueError as exc:
                flag = f'--{stage}-max-output-tokens' if stage else '--max-output-tokens'
                raise ValueError(f'{stage or "global"} ({model}): {exc}; specify {flag} manually') from None
            settings['max_output_tokens'] = discovered[route]
            settings['max_output_tokens_source'] = 'gateway_model_metadata'
        if api == 'openai-chat' and limit is not None:
            field = settings.get('chat_output_token_field', CHAT_OUTPUT_TOKEN_FIELDS[0])
            if field not in CHAT_OUTPUT_TOKEN_FIELDS:
                raise ValueError(f'{stage or "global"}: chat_output_token_field must be one of {CHAT_OUTPUT_TOKEN_FIELDS}')
            settings['chat_output_token_field'] = field
        else:
            settings.pop('chat_output_token_field', None)
        return settings

    @property
    def base_url(self):
        return configured_value(self._base_url, 'LLM_BASE_URL', '')

    @property
    def api(self):
        return configured_value(self._api, 'LLM_API', DEFAULT_API)

    @property
    def reasoning_effort(self):
        return configured_value(self._reasoning_effort, 'LLM_REASONING_EFFORT', DEFAULT_REASONING_EFFORT)

    def request(self, system: str, context: dict[str, Any], tools: list[dict] | None = None,
                *, history_lookup: Callable | None = None,
                local_tool: Callable | None = None, stage: str | None = None) -> ModelResult:
        start = time.monotonic()
        prepared = self._prepared_routes.get(stage)
        if prepared is None:
            settings, base, key = self.model_settings(stage), self.base_url, model_api_key(stage)
        else:
            settings, base, key = prepared
        api, model = settings['api'], settings['model']
        user = load_prompt('user-input-prefix') + '\n' + json.dumps(context, ensure_ascii=False)
        prompt = json.dumps({'system': system, 'context': context, 'user': user}, ensure_ascii=False)
        params = {'api': api, 'base_url': base, 'reasoning_effort': settings['reasoning_effort'],
                   'prompt_sha256': hashlib.sha256(system.encode()).hexdigest(),
                   'tool_concurrency': self.tool_concurrency}
        tool_concurrency = self.tool_concurrency
        history: list[dict[str, Any]] = []
        requests: list[dict[str, Any]] = []

        def result(payload=None, error=None, raw=None):
            return ModelResult(payload, self.mode, model, prompt, int((time.monotonic()-start)*1000),
                               _combined_usage(requests), error, params, raw, tool_calls=history or None,
                               requests=requests)

        if not base or not key or not model:
            return result(error='missing LLM_BASE_URL/LLM_MODEL/LLM_API_KEY')
        if self.mode == 'fake':
            return result(error='request is live-only')
        try:
            if prepared is None:
                settings = self._resolve_model_settings(stage, settings, base, key, {})
        except ValueError as exc:
            return result(error=str(exc))
        responses = api == 'openai-responses'
        anthropic = api == ANTHROPIC_MESSAGES
        if anthropic:
            endpoint = '/messages'
            base = anthropic_messages.api_base(base)
            messages = [{'role': 'user', 'content': user}]
            body = {'model': model, 'system': system, 'messages': messages, 'stream': True,
                    'thinking': {'type': 'adaptive'}, 'output_config': {'effort': params['reasoning_effort']}}
            token_field = 'max_tokens'
        elif responses:
            endpoint = '/responses'
            messages = [{'role': 'user', 'content': user}]
            body = {'model': model, 'instructions': system, 'input': messages,
                    'reasoning': {'effort': params['reasoning_effort']},
                    'text': {'format': {'type': 'json_object'}}, 'store': False, 'stream': True}
            token_field = 'max_output_tokens'
        else:
            endpoint = '/chat/completions'
            messages = [{'role': 'system', 'content': system}, {'role': 'user', 'content': user}]
            body = {'model': model, 'messages': messages, 'response_format': {'type': 'json_object'},
                    'reasoning_effort': params['reasoning_effort']}
            token_field = settings.get('chat_output_token_field', CHAT_OUTPUT_TOKEN_FIELDS[0])
        if 'max_output_tokens' in settings:
            body[token_field] = settings['max_output_tokens']
            params.update(max_output_tokens=settings['max_output_tokens'],
                          max_output_tokens_source=settings['max_output_tokens_source'],
                          output_token_field=token_field)
        allowed = {tool['function']['name'] for tool in tools or []}
        if tools:
            if anthropic:
                body['tools'] = [{'name': f['name'], 'description': f['description'], 'input_schema': f['parameters']}
                                 for f in (tool['function'] for tool in tools)]
                body['tool_choice'] = {'type': 'auto'}
            else:
                body['tools'] = [{'type': 'function', 'strict': False, **t['function']} for t in tools] if responses else tools
                body['tool_choice'] = 'auto'
        deepseek_key = os.getenv('DEEPSEEK_API_KEY', '')
        data = None
        url = base.rstrip('/') + endpoint
        request_options = {'headers': anthropic_messages.headers(key)} if anthropic else {}
        try:
            for turn in count(1):
                data, error, _ = web_tools.request_with_retries(
                    lambda: self._request_once(url, key, body, **request_options),
                    requests, self._request_error, key, attempt_slot=model_attempt_slot.get(), turn=turn, model=model)
                if error:
                    return result(error=error, raw=data)
                if anthropic:
                    stop_reason = data.get('stop_reason')
                    if stop_reason not in ('end_turn', 'tool_use', 'stop_sequence'):
                        return result(error=f'Anthropic response incomplete: {stop_reason or data.get("error")}', raw=data)
                    content = data.get('content', [])
                    calls = [(block['id'], block.get('name'), block.get('input'))
                             for block in content if block.get('type') == 'tool_use']
                    if bool(calls) != (stop_reason == 'tool_use'):
                        return result(error='Anthropic tool blocks do not match stop_reason', raw=data)
                    if calls:
                        messages.append({'role': 'assistant', 'content': content})
                    text = ''.join(block.get('text', '') for block in content if block.get('type') == 'text')
                elif responses:
                    output = data.get('output', [])
                    if data.get('status') in ('failed', 'incomplete'):
                        return result(error=f'response {data["status"]}: {data.get("incomplete_details") or data.get("error")}', raw=data)
                    calls = [(item['call_id'], item.get('name'), item.get('arguments'))
                             for item in output if item.get('type') == 'function_call']
                    if calls:
                        messages.extend(output)
                    text = ''.join(c.get('text', '') for item in output if item.get('type') == 'message'
                                   for c in item.get('content', []) if c.get('type') == 'output_text')
                else:
                    choice = data['choices'][0]
                    if choice.get('finish_reason') in ('length', 'content_filter'):
                        return result(error=f'chat incomplete: {choice["finish_reason"]}', raw=data)
                    message = choice['message']
                    calls = [(item['id'], item['function'].get('name'), item['function'].get('arguments'))
                             for item in message.get('tool_calls') or []]
                    if calls:
                        messages.append({**message, 'role': 'assistant'})
                    text = message.get('content')
                if calls:
                    if not allowed:
                        return result(error='unexpected tool calls', raw=data)

                    tool_results = []

                    def append_tool_result(call_id, entry):
                        history.append(entry)
                        tool_requests = entry.get('requests')
                        if tool_requests and tool_requests[-1]['exhausted']:
                            return tool_requests[-1]['error']
                        encoded = json.dumps(entry['result'], ensure_ascii=False)
                        if anthropic:
                            tool_result = {'type': 'tool_result', 'tool_use_id': call_id, 'content': encoded}
                            if isinstance(entry['result'], dict) and 'error' in entry['result']:
                                tool_result['is_error'] = True
                            tool_results.append(tool_result)
                        elif responses:
                            messages.append({'type': 'function_call_output', 'call_id': call_id, 'output': encoded})
                        else:
                            messages.append({'role': 'tool', 'tool_call_id': call_id, 'content': encoded})
                        return None

                    index = 0
                    while index < len(calls):
                        batch_end = index
                        while tool_concurrency > 1 and batch_end < len(calls):
                            if calls[batch_end][1] not in ('web_search', 'web_fetch'):
                                break
                            batch_end += 1
                        if batch_end == index:
                            call_id, name, arguments = calls[index]
                            entry = self._run_tool(name, arguments, allowed, deepseek_key, history_lookup, local_tool)
                            error = append_tool_result(call_id, entry)
                            if error:
                                return result(error=error, raw=data)
                            index += 1
                            continue

                        batch = calls[index:batch_end]
                        if len(batch) == 1:
                            entries = [self._run_tool(name, arguments, allowed, deepseek_key, history_lookup)
                                       for _, name, arguments in batch]
                        else:
                            with ThreadPoolExecutor(max_workers=min(tool_concurrency, len(batch))) as pool:
                                futures = [pool.submit(self._run_tool, name, arguments, allowed,
                                                       deepseek_key, None)
                                           for _, name, arguments in batch]
                                entries = [future.result() for future in futures]
                        batch_error = None
                        for (call_id, _, _), entry in zip(batch, entries):
                            error = append_tool_result(call_id, entry)
                            batch_error = batch_error or error
                        if batch_error:
                            return result(error=batch_error, raw=data)
                        index = batch_end
                    if anthropic:
                        messages.append({'role': 'user', 'content': tool_results})
                    continue
                if not text or (isinstance(text, str) and not text.strip()):
                    return result(error='empty model response: 未收到非空输出，请按本轮格式提交 JSON 对象。', raw=data)
                try:
                    payload, fenced = _parse_model_object(text)
                except (ValueError, TypeError) as exc:
                    return result(error=f'invalid model JSON: {json_error(text, exc)}', raw=data)
                if fenced:
                    params['output_normalization'] = 'markdown_json_fence'
                return result(payload=payload, raw=data)
        except Exception as exc:
            return result(error=f'live request failed: {str(exc).replace(key, "[REDACTED]")}')

    @staticmethod
    def _request_error(exc: Exception, detail: str | None = None) -> str:
        if isinstance(exc, urllib.error.HTTPError):
            return f'HTTP {exc.code}: {detail or exc.reason}'
        return f'live request failed: {exc}'

    @staticmethod
    def _request_once(url: str, key: str, body: dict[str, Any], *, headers: dict[str, str] | None = None):
        auth_headers = {'Authorization': 'Bearer ' + key} if headers is None else headers
        req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={
            'Content-Type': 'application/json', 'User-Agent': 'superagent1-demo/1.0', **auth_headers,
        })
        with urllib.request.urlopen(req, timeout=None) as response:
            if 'text/event-stream' not in response.headers.get('Content-Type', ''):
                data = json.loads(response.read())
                usage = data.get('usage')
                if ModelAdapter._is_upstream_stream_interruption(data.get('error')):
                    raise web_tools.TransportInterrupted(f'upstream request failed: {data["error"]}', data, usage)
                return data, None, usage
            if headers is not None:
                return anthropic_messages.read_stream(ModelAdapter._sse_data(response))
            return ModelAdapter._read_responses_stream(response)

    @staticmethod
    def _is_upstream_stream_interruption(error):
        return isinstance(error, dict) and error.get('code') == 'upstream_stream_incomplete'

    @staticmethod
    def _sse_data(response):
        parts = []
        for line in response:
            line = line.rstrip(b'\r\n')
            if not line and parts:
                yield b'\n'.join(parts)
                parts = []
            elif line.startswith(b'data:'):
                parts.append(line[5:].removeprefix(b' '))

    @staticmethod
    def _read_responses_stream(response):
        partial = {'events': []}
        usage = None
        try:
            for fragment in ModelAdapter._sse_data(response):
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
                    if ModelAdapter._is_upstream_stream_interruption(upstream_error):
                        raise web_tools.TransportInterrupted(f'stream failed: {upstream_error}', terminal, usage)
                    detail = event.get('message') or data.get('error') or data.get('incomplete_details') or event_type
                    return terminal, f'stream failed: {detail}', usage
                if event_type in ('response.output_text.delta', 'response.created'):
                    partial['events'].append(event)
        except web_tools.TransportInterrupted:
            raise
        except Exception as exc:
            error = ModelAdapter._request_error(exc)
            if web_tools.is_retryable_transport(exc):
                raise web_tools.TransportInterrupted(error, partial, usage) from exc
            return partial, error, usage
        raise web_tools.TransportInterrupted('stream ended without response.completed', partial, usage)

    def _run_tool(self, name: Any, arguments: Any, allowed: set[str], api_key: str,
                  history_lookup: Callable | None = None, local_tool: Callable | None = None) -> dict[str, Any]:
        try:
            args = json.loads(arguments) if isinstance(arguments, str) else arguments
            if not isinstance(args, dict):
                raise ValueError(f'根节点应为 JSON 对象，收到 {describe_value(args)}')
        except (ValueError, TypeError) as exc:
            return {'name': name, 'arguments': arguments, 'result': {'error': f'工具参数格式错误。{json_error(arguments, exc)}'}}
        if not isinstance(name, str) or name not in allowed:
            output = {'error': f'工具名收到 {describe_value(name)}。请选择本轮声明的工具 {sorted(allowed)!r}'}
        else:
            try:
                base_url = os.getenv('DEEPSEEK_BASE_URL') or web_tools.DEEPSEEK_BASE_URL
                if name == 'tag_history' and history_lookup is not None:
                    output = (history_lookup(args['tag_names']) if 'tag_names' in args else
                              {'error': '/tag_names 缺失，请填写 1–8 个 full_tag_index 中的规范标签名'})
                elif name in ('web_search', 'web_fetch'):
                    with self._web_slots:
                        output = web_tools.execute_tool(name, args, base_url, api_key)
                elif local_tool is not None:
                    output = local_tool(name, args)
                else:
                    output = web_tools.execute_tool(name, args, base_url, api_key)
            except Exception as exc:
                output = {'error': f'tool execution failed: {type(exc).__name__}'}
        entry = {'name': name, 'arguments': args, 'result': output}
        if isinstance(output, web_tools.ToolResponse):
            entry['requests'] = output.requests
        return entry

    def _object_context(self, directory, message, feedback):
        context = {'message': message, 'validation_feedback': feedback or []}
        if self.taxonomy == 'hierarchical':
            context['root_objects'] = directory.roots()
        else:
            context['full_object_index'] = directory.full()
        return context

    def tag(self, message: dict[str, Any], index: list[dict[str, Any]],
            feedback: list[str] | None = None) -> ModelResult:
        prompt = tagger_prompt()
        directory = DirectoryView(index)
        if self.mode == 'live':
            tools = DIRECTORY_TOOLS if self.taxonomy == 'hierarchical' else None
            return self.request(prompt, self._object_context(directory, message, feedback),
                                tools=tools, local_tool=directory.invoke, stage='tagger')
        tags = []
        for obj in index:
            if obj['assignable']:
                for name in (obj['name'], *obj['aliases']):
                    if name and any(name in message.get(field, '') for field in ('title', 'body')):
                        tags.append({'object_id': obj['id'], 'quote': name})
                        break
        return ModelResult({'tags': tags, 'proposals': []}, 'fake', self.model, prompt, 0)

    def reconsider_empty_tag(self, message, index):
        directory = DirectoryView(index)
        feedback = {'': '上次通过校验的 tags 和 proposals 均为空。请重读标题和正文，按对象范围核对目录，再完整输出。'}
        prompt = tagger_prompt() + '\n\n' + load_prompt('tagger-reconsider-suffix')
        tools = DIRECTORY_TOOLS if self.taxonomy == 'hierarchical' else None
        return self.request(prompt, self._object_context(directory, message, feedback),
                            tools=tools, local_tool=directory.invoke, stage='tagger')

    def repair_tag(self, message, index, original, feedback, *, draft):
        if self.mode != 'live':
            return self.tag(message, index, list(feedback.values()))
        prompt = tagger_prompt(include_output=draft is None) + '\n\n' + repair_prompt(draft=draft)
        if draft is not None:
            prompt += '\n' + load_prompt('tagger-field-repair-suffix')
        context = self._object_context(DirectoryView(index), message, feedback)
        context.update(repair_mode='fields' if draft is not None else 'regenerate',
                       allowed_paths=[path for path in feedback if path],
                       draft=draft, original_response=original.raw if draft is None else None,
                       previous_directory_results=original.tool_calls or [])
        return self.request(prompt, context, stage='tagger')

    def plan_proposal(self, proposal: dict[str, Any], message: dict[str, Any], routing: dict[str, Any]) -> ModelResult:
        prompt = load_prompt('router-prompt')
        if self.mode == 'live':
            return self.request(prompt, {'proposal': proposal, 'message': message, **routing}, stage='router')
        attach_ids = set(routing['attach_candidate_ids'])
        match = next((t for t in routing['pending_query_results']
                      if t['id'] in attach_ids and t['proposed_name'] == proposal['name']), None)
        return ModelResult({'action': 'attach' if match else 'new', 'ticket_id': match['id'] if match else None,
                            'reason': 'deterministic fixture'}, 'fake', self.model, prompt, 0)

    def review(self, ticket: dict[str, Any], evidence: list[dict[str, Any]], index: list[dict[str, Any]], feedback: str | None = None, history_lookup: Callable | None = None) -> ModelResult:
        prompt = worker_prompt(ticket)
        if self.mode == 'live':
            tools = [*web_tools.TOOL_SCHEMAS, HISTORY_TOOL] if history_lookup else web_tools.TOOL_SCHEMAS
            return self.request(prompt, self._review_context(ticket, evidence, index, feedback),
                                tools=tools, history_lookup=history_lookup, stage='worker')
        return ModelResult({'decision': 'approve', 'tag_name': ticket['proposed_name'], 'kind': ticket['kind'],
            'aliases': [], 'one_liner': 'fixture definition', 'scope_hint': '命中原词；不命中其他概念',
            'research_body': 'Synthetic entry supplies the definition for this deterministic offline fixture.', 'citations': [],
            'external_citations': [{'source_url': 'https://fixture.example/concepts',
                                    'quote': f"Synthetic glossary entry: {ticket['proposed_name']}", 'source_type': 'fixture'}]},
            'fake', self.model, prompt, 0)

    def resolve_rejected_tag(self, phase, context) -> ModelResult:
        """Send only the prompt and tools for the current replacement phase."""
        prompt = load_prompt(f'worker-replacement-{phase}')
        tools = web_tools.TOOL_SCHEMAS if phase == 'research' else None
        return self.request(prompt, context, tools=tools, stage='worker')

    def reconsider_review(self, ticket, evidence, continuation, history_lookup, local_tool, local_tools):
        context = {'ticket': ticket, 'evidence': evidence, **continuation}
        return self.request(worker_prompt(ticket) + '\n' + load_prompt('worker-reconsider-suffix'),
                            context, tools=[*web_tools.TOOL_SCHEMAS, HISTORY_TOOL, *local_tools],
                            history_lookup=history_lookup, local_tool=local_tool, stage='worker')

    def repair_continuation(self, ticket, evidence, continuation, original, feedback, *, draft, mode):
        prompt = worker_prompt(ticket) + '\n' + load_prompt('worker-reconsider-suffix')
        if mode == 'rewrite':
            prompt += ('\n根据 validation_feedback 重写续审 JSON。保留合法字段中仍有效的内容，'
                       '把多余字段中有依据的信息移入合法字段。不要搜索或添加新材料。')
        else:
            prompt += '\n本轮为续审修复，按以下规则输出。\n' + repair_prompt(draft=draft)
            if mode == 'fields' and '/action' in feedback and '/decision' in feedback:
                prompt += ('\n若原判仍有效，可只将 /action 改成 keep。改选 keep 或 full_review 时，'
                           '程序会移除原来值为 null 的 /decision。')
        context = {'ticket': ticket, 'evidence': evidence, **continuation, 'draft': draft,
                   'previous_tool_results': [{key: call.get(key) for key in ('name', 'arguments', 'result')}
                                             for call in original.tool_calls or []
                                             if call.get('name') not in ('web_search', 'web_fetch')],
                   'repair_mode': mode, 'validation_feedback': feedback,
                   'allowed_paths': [path for path in feedback if path] if mode == 'fields' else []}
        return self.request(prompt, context, stage='worker')

    def full_re_review(self, ticket, evidence, index, feedback, history_lookup, previous_research, new_canonical_names):
        context = self._review_context(ticket, evidence, index, feedback)
        context['previous_research'] = previous_research
        context['new_canonical_names'] = new_canonical_names
        return self.request(worker_prompt(ticket) + '\n' + load_prompt('worker-full-re-review-suffix'),
                            context, tools=[*web_tools.TOOL_SCHEMAS, HISTORY_TOOL],
                            history_lookup=history_lookup, stage='worker')

    @staticmethod
    def _review_context(ticket, evidence, index, feedback):
        return {'ticket': ticket, 'evidence': evidence, 'full_tag_index': index, 'validation_feedback': feedback}

    def repair_review(self, ticket, evidence, index, original: ModelResult, feedback, *, draft,
                      rewrite=False) -> ModelResult:
        if rewrite:
            prompt = worker_prompt(ticket) + '\n\n' + load_prompt('worker-rewrite-suffix')
            context = self._review_context(ticket, evidence, index, feedback)
            context.update(original_decision=draft, previous_research=original.tool_calls or [],
                           repair_mode='rewrite', allowed_fields=worker_fields(ticket['kind']))
            if self.mode == 'live':
                return self.request(prompt, context, stage='worker')
            return self.review(ticket, evidence, index, feedback)

        prompt = worker_prompt(ticket, include_output=draft is None) + '\n\n' + repair_prompt(draft=draft)
        prompt += ' ' + load_prompt('worker-field-repair-suffix')
        context = self._review_context(ticket, evidence, index, feedback)
        fields = [path for path in feedback if path]
        context.update(original_decision=draft if draft is not None else original.raw,
                       previous_research=original.tool_calls or [], repair_mode='fields' if draft is not None else 'regenerate',
                       repair_fields=fields, allowed_paths=fields)
        if self.mode == 'live':
            return self.request(prompt, context, stage='worker')
        return self.review(ticket, evidence, index, feedback)

    def supplement_review(self, ticket, evidence, index, decision, previous_research, missing_fields) -> ModelResult:
        prompt = load_prompt('worker-supplement-citations')
        rows = decision.get('external_citations', MISSING)
        feedback = {}
        if not isinstance(rows, list) or not rows:
            feedback['/external_citations'] = (f'需要至少一条资料，收到 {describe_value(rows)}。'
                                               '请填写含 source_url 和逐字 quote 的同一资料条目。')
        else:
            for field in missing_fields:
                path = legacy_pointer(field)
                _, _, i, key = path.split('/')
                row = rows[int(i)]
                value = row.get(key, MISSING) if isinstance(row, dict) else MISSING
                expected = '资料链接' if key == 'source_url' else '同一资料中的逐字引文'
                location = path if isinstance(row, dict) else f'/external_citations/{i}'
                feedback[location] = (f'收到 {describe_value(value)}，第 {i} 项缺{expected}，请提交含 source_url 和 quote 的同一资料。'
                                      if isinstance(row, dict) else
                                      f'收到 {describe_value(row)}，第 {i} 项需提交含 source_url 和 quote 的对象。')
        context = self._review_context(ticket, evidence, index, feedback)
        context.update(original_decision=decision, previous_research=previous_research, missing_fields=missing_fields)
        if self.mode == 'live':
            return self.request(prompt, context, tools=web_tools.TOOL_SCHEMAS, stage='worker')
        return ModelResult({'external_citations': []}, 'fake', self.model, prompt, 0)
