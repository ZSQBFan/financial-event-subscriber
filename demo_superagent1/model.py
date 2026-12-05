from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import count
from threading import BoundedSemaphore
from typing import Any, Callable

from . import tools as web_tools
from .config import (DEFAULT_API, DEFAULT_FAKE_MODEL, DEFAULT_MODE, DEFAULT_REASONING_EFFORT,
                     DEFAULT_TAXONOMY, MODES, OBJECT_TAXONOMIES, TOOL_CONCURRENCY, configured_value)
from .object_tagging import DIRECTORY_TOOLS, DirectoryView
from .output_repair import MISSING, describe_value, json_error, legacy_pointer, worker_fields
from .prompts import (PROMPT_VERSION as PROMPT_VERSION, load_prompt, repair_prompt,
                      tagger_prompt, worker_prompt)
from .tag_history import HISTORY_TOOL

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
                 reasoning_effort: str | None = None, tool_concurrency: int | None = None):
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
                local_tool: Callable | None = None) -> ModelResult:
        start = time.monotonic()
        api = self.api
        base, key = self.base_url, os.getenv('LLM_API_KEY', '')
        user = load_prompt('user-input-prefix') + '\n' + json.dumps(context, ensure_ascii=False)
        prompt = json.dumps({'system': system, 'context': context, 'user': user}, ensure_ascii=False)
        params = {'api': api, 'base_url': base, 'reasoning_effort': self.reasoning_effort,
                   'prompt_sha256': hashlib.sha256(system.encode()).hexdigest(),
                   'tool_concurrency': self.tool_concurrency}
        tool_concurrency = self.tool_concurrency
        history: list[dict[str, Any]] = []
        requests: list[dict[str, Any]] = []

        def result(payload=None, error=None, raw=None):
            return ModelResult(payload, self.mode, self.model, prompt, int((time.monotonic()-start)*1000),
                               _combined_usage(requests), error, params, raw, tool_calls=history or None,
                               requests=requests)

        if not base or not key or not self.model:
            return result(error='missing LLM_BASE_URL/LLM_MODEL/LLM_API_KEY')
        if self.mode == 'fake':
            return result(error='request is live-only')
        responses = api == 'openai-responses'
        if responses:
            endpoint = '/responses'
            messages = [{'role': 'user', 'content': user}]
            body = {'model': self.model, 'instructions': system, 'input': messages,
                    'reasoning': {'effort': params['reasoning_effort']},
                    'text': {'format': {'type': 'json_object'}}, 'store': False, 'stream': True}
        elif api == 'openai-chat':
            endpoint = '/chat/completions'
            messages = [{'role': 'system', 'content': system}, {'role': 'user', 'content': user}]
            body = {'model': self.model, 'messages': messages, 'response_format': {'type': 'json_object'},
                    'reasoning_effort': params['reasoning_effort']}
        else:
            return result(error=f'unsupported LLM_API: {api}')
        allowed = {tool['function']['name'] for tool in tools or []}
        if tools:
            body['tools'] = [{'type': 'function', 'strict': False, **t['function']} for t in tools] if responses else tools
            body['tool_choice'] = 'auto'
        deepseek_key = os.getenv('DEEPSEEK_API_KEY', '')
        data = None
        url = base.rstrip('/') + endpoint
        try:
            for turn in count(1):
                data, error, _ = web_tools.request_with_retries(
                    lambda: self._request_once(url, key, body), requests, self._request_error, key,
                    turn=turn, model=self.model)
                if error:
                    return result(error=error, raw=data)
                if responses:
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

                    def append_tool_result(call_id, entry):
                        history.append(entry)
                        tool_requests = entry.get('requests')
                        if tool_requests and tool_requests[-1]['exhausted']:
                            return tool_requests[-1]['error']
                        encoded = json.dumps(entry['result'], ensure_ascii=False)
                        if responses:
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
    def _request_once(url: str, key: str, body: dict[str, Any]):
        req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                     headers={'Content-Type': 'application/json', 'Authorization': 'Bearer '+key, 'User-Agent': 'superagent1-demo/1.0'})
        with urllib.request.urlopen(req, timeout=None) as response:
            if 'text/event-stream' not in response.headers.get('Content-Type', ''):
                data = json.loads(response.read())
                usage = data.get('usage')
                if ModelAdapter._is_upstream_stream_interruption(data.get('error')):
                    raise web_tools.TransportInterrupted(f'upstream request failed: {data["error"]}', data, usage)
                return data, None, usage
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
                                tools=tools, local_tool=directory.invoke)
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
                            tools=tools, local_tool=directory.invoke)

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
        return self.request(prompt, context)

    def plan_proposal(self, proposal: dict[str, Any], message: dict[str, Any], routing: dict[str, Any]) -> ModelResult:
        prompt = load_prompt('router-prompt')
        if self.mode == 'live':
            return self.request(prompt, {'proposal': proposal, 'message': message, **routing})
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
                                tools=tools, history_lookup=history_lookup)
        return ModelResult({'decision': 'approve', 'tag_name': ticket['proposed_name'], 'kind': ticket['kind'],
            'aliases': [], 'one_liner': 'fixture definition', 'scope_hint': '命中原词；不命中其他概念',
            'research_body': 'Synthetic entry supplies the definition for this deterministic offline fixture.', 'citations': [],
            'external_citations': [{'source_url': 'https://fixture.example/concepts',
                                    'quote': f"Synthetic glossary entry: {ticket['proposed_name']}", 'source_type': 'fixture'}]},
            'fake', self.model, prompt, 0)

    def reconsider_review(self, ticket, evidence, index, feedback, history_lookup, previous_research):
        context = self._review_context(ticket, evidence, index, feedback)
        context['previous_research'] = [{key: call[key] for key in ('name', 'arguments', 'result')}
                                        for call in previous_research]
        return self.request(worker_prompt(ticket) + '\n' + load_prompt('worker-reconsider-suffix'),
                            context, tools=[*web_tools.TOOL_SCHEMAS, HISTORY_TOOL], history_lookup=history_lookup)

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
            return self.request(prompt, context) if self.mode == 'live' else self.review(ticket, evidence, index, feedback)

        prompt = worker_prompt(ticket, include_output=draft is None) + '\n\n' + repair_prompt(draft=draft)
        prompt += ' ' + load_prompt('worker-field-repair-suffix')
        context = self._review_context(ticket, evidence, index, feedback)
        fields = [path for path in feedback if path]
        context.update(original_decision=draft if draft is not None else original.raw,
                       previous_research=original.tool_calls or [], repair_mode='fields' if draft is not None else 'regenerate',
                       repair_fields=fields, allowed_paths=fields)
        if self.mode == 'live':
            return self.request(prompt, context)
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
            return self.request(prompt, context, tools=web_tools.TOOL_SCHEMAS)
        return ModelResult({'external_citations': []}, 'fake', self.model, prompt, 0)
