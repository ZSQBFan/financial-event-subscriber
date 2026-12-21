from __future__ import annotations

import hashlib
import json
import os
import time
import urllib.error
from contextvars import ContextVar
from threading import BoundedSemaphore
from typing import Any, Callable

from fes_shared.llm.client import ModelClient, ModelResult, TransportInterrupted as ModelClientTransportInterrupted
from fes_shared.llm.routing import prepare_route, resolve_route
from fes_shared.llm.audit import ModelAudit, audit_path

from . import anthropic_messages, tools as web_tools
from .config import (ANTHROPIC_MESSAGES, APIS, CHAT_OUTPUT_TOKEN_FIELDS, DEFAULT_API, DEFAULT_FAKE_MODEL,
                     DEFAULT_MODE, DEFAULT_REASONING_EFFORT, DEFAULT_TAXONOMY, MODEL_STAGES, MODES,
                      OBJECT_TAXONOMIES, STAGE_MODEL_FIELDS, TOOL_CONCURRENCY, configured_value)
from .object_tagging import DIRECTORY_TOOLS, DirectoryView
from .output_repair import MISSING, describe_value, json_error, legacy_pointer, worker_fields
from .prompts import (PROMPT_VERSION as PROMPT_VERSION, load_prompt, repair_prompt,
                      tagger_prompt, worker_prompt)
from .tag_history import HISTORY_TOOL

# Only scheduler executor threads bind a permit. Tool pools use their own limits.
model_attempt_slot = ContextVar('model_attempt_slot', default=None)


def _parse_model_object(text: str) -> tuple[dict[str, Any], bool]:
    payload, fenced = ModelClient.parse_model_object(text)
    if not isinstance(payload, dict):
        raise ValueError(f'根节点应为 JSON 对象，收到 {describe_value(payload)}')
    return payload, fenced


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
        self._audit = None
        self._audit_path = None
        self._stage_overrides = {}
        for stage in MODEL_STAGES:
            options = (stage_overrides or {}).get(stage, {})
            self._stage_overrides[stage] = {
                field: options.get(field) for field in STAGE_MODEL_FIELDS
                if options.get(field) is not None
            }

    def bind_audit(self, database_path):
        """Attach this run's durable attempt sink before executor threads start."""
        path = audit_path(database_path)
        if path != self._audit_path:
            self._audit = ModelAudit(path) if path else None
            self._audit_path = path

    def model_settings(self, stage: str | None = None) -> dict[str, Any]:
        route = self._route_settings(stage)
        # ``include_empty`` preserves the legacy ``model=''`` placeholder used
        # by live replay preflight before credentials are configured.
        settings = route.as_dict(include_empty=True)
        # Connection credentials are retained by prepared routes and never
        # exposed through the historical public settings dictionary.
        settings.pop('base_url', None)
        settings.pop('api_key', None)
        # SA1 historically leaves transport tuning to its retry/client layer.
        # Keep these resolver fields internal and preserve the public shape.
        settings.pop('timeout', None)
        settings.pop('retry_attempts', None)
        return {field: value for field, value in settings.items() if value is not None}

    def _route_settings(self, stage: str | None = None):
        explicit = dict(model=self.model, api=self.api, base_url=self._base_url,
                        reasoning_effort=self.reasoning_effort,
                        max_output_tokens=self._max_output_tokens,
                        chat_output_token_field=self._chat_output_token_field)
        environment = {name: value for name, value in os.environ.items()
                       if not name.endswith('_TIMEOUT') and not name.endswith('_MAX_TRANSPORT_ATTEMPTS')}
        return resolve_route(stage, explicit=explicit,
                             stage_overrides=self._stage_overrides.get(stage), env=environment,
                             env_prefix='LLM', global_env_prefix='LLM')

    def prepare_model_settings(self, stages=MODEL_STAGES) -> dict[str, dict[str, Any]]:
        """Resolve each live route before a run starts its model tasks."""
        base = self.base_url
        discovered = {}
        routes = {}
        for stage in stages:
            route = self._route_settings(stage)
            stage_base = route.base_url or ''
            stage_key = route.api_key
            settings = self._resolve_model_settings(stage, self.model_settings(stage), stage_base,
                                                     stage_key, discovered)
            routes[stage] = (settings, stage_base, stage_key)
        self._prepared_routes.update(routes)
        return {stage: settings.copy() for stage, (settings, _, _) in routes.items()}

    @staticmethod
    def _resolve_model_settings(stage, settings, base, key, discovered):
        api, model = settings.get('api'), settings.get('model', '')
        if api not in APIS:
            raise ValueError(f'{stage or "global"}: unsupported LLM_API {api}; expected {", ".join(APIS)}')
        return prepare_route(settings, stage=stage, base_url=base, api_key=key,
                             metadata_lookup=anthropic_messages.model_output_limit,
                             discovered=discovered, env_prefix='LLM')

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
                local_tool: Callable | None = None, stage: str | None = None,
                previous_result: ModelResult | None = None,
                allow_continuation_tools: bool = False) -> ModelResult:
        prepared = self._prepared_routes.get(stage)
        if prepared is None:
            route = self._route_settings(stage)
            settings, base, key = self.model_settings(stage), route.base_url or '', route.api_key
        else:
            settings, base, key = prepared
        if prepared is None:
            try:
                settings = self._resolve_model_settings(stage, settings, base, key, {})
            except ValueError as exc:
                return ModelResult(None, self.mode, settings['model'], '', 0, error=str(exc))
        api = settings['api']
        route = {'api': api, 'model': settings['model'], 'base_url': base, 'api_key': key,
                 'reasoning_effort': settings['reasoning_effort'],
                 'retry_attempts': settings.get('retry_attempts', web_tools.MAX_TRANSPORT_ATTEMPTS),
                 'timeout': None}
        for field in ('max_output_tokens', 'chat_output_token_field'):
            if field in settings:
                route[field] = settings[field]
        if 'max_output_tokens_source' in settings:
            route['max_output_tokens_source'] = settings['max_output_tokens_source']
        client = ModelClient(mode=self.mode, prompt_prefix=load_prompt('user-input-prefix'),
                             retry_attempts=route['retry_attempts'],
                             tool_executor=self._request_tool, transport=self._request_once,
                             attempt_slot=model_attempt_slot.get(), tool_concurrency=self.tool_concurrency,
                             parallel_tool_names=('web_search', 'web_fetch'),
                             parse_error=lambda text, exc: json_error(text, exc),
                             error_formatter=self._request_error, observer=self._audit,
                             association={name + '_id': context[name]['id'] for name in ('message', 'ticket')
                                          if isinstance(context.get(name), dict) and 'id' in context[name]})
        result = client.request(system, context, tools, history_lookup=history_lookup, local_tool=local_tool,
                                stage=stage, previous_result=previous_result, route=route,
                                allow_continuation_tools=allow_continuation_tools)
        result.params = result.params or {}
        if stage == 'worker':
            result.params['edge_contract'] = 1
        if self._audit_path:
            result.params['audit_ledger_path'] = self._audit_path
        result.params.update({'api': api, 'base_url': base, 'reasoning_effort': settings['reasoning_effort'],
                              'prompt_sha256': hashlib.sha256(
                                  (result.conversation or {}).get('system', system).encode()).hexdigest(),
                              'tool_concurrency': self.tool_concurrency})
        if 'max_output_tokens' in settings:
            token_field = ('max_tokens' if api == ANTHROPIC_MESSAGES else
                           'max_output_tokens' if api == 'openai-responses' else
                           settings.get('chat_output_token_field', CHAT_OUTPUT_TOKEN_FIELDS[0]))
            result.params.update(max_output_tokens=settings['max_output_tokens'],
                                 max_output_tokens_source=settings.get('max_output_tokens_source', 'configured'),
                                 output_token_field=token_field)
        return result

    def _request_tool(self, name, arguments, allowed, history_lookup=None, local_tool=None):
        return self._run_tool(name, arguments, allowed, os.getenv('DEEPSEEK_API_KEY', ''),
                              history_lookup, local_tool)

    @staticmethod
    def _request_error(exc: Exception, detail: str | None = None) -> str:
        if isinstance(exc, urllib.error.HTTPError):
            return f'HTTP {exc.code}: {detail or exc.reason}'
        return f'live request failed: {exc}'

    @staticmethod
    def _request_once(url: str, key: str, body: dict[str, Any], *, headers: dict[str, str] | None = None):
        try:
            return ModelClient().request_once(url, key, body, headers=headers)
        except Exception as exc:
            if isinstance(exc, ModelClientTransportInterrupted):
                raise web_tools.TransportInterrupted(str(exc), exc.data, exc.usage) from exc
            raise

    @staticmethod
    def _is_upstream_stream_interruption(error):
        from fes_shared.llm.client import is_upstream_stream_interruption
        return is_upstream_stream_interruption(error)

    @staticmethod
    def _sse_data(response):
        yield from ModelClient.sse_data(response)

    @staticmethod
    def _read_responses_stream(response):
        try:
            return ModelClient.read_responses_stream(response)
        except ModelClientTransportInterrupted as exc:
            raise web_tools.TransportInterrupted(str(exc), exc.data, exc.usage) from exc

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
        feedback = {'': '上次通过校验的 paths 为空。请重读标题和正文，按对象范围核对目录，再完整输出。'}
        prompt = tagger_prompt() + '\n\n' + load_prompt('tagger-reconsider-suffix')
        tools = DIRECTORY_TOOLS if self.taxonomy == 'hierarchical' else None
        return self.request(prompt, self._object_context(directory, message, feedback),
                            tools=tools, local_tool=directory.invoke, stage='tagger')

    def repair_tag(self, message, index, original, feedback, *, draft, previous_result=None,
                   repair_kind='fields', allowed_paths=None, allowed_remove_paths=()):
        if self.mode != 'live':
            return self.tag(message, index, list(feedback.values()))
        directory_repair = repair_kind in ('structure', 'identity') and draft is not None
        if directory_repair:
            repair_instructions = load_prompt('tagger-structure-repair-suffix')
        else:
            repair_instructions = repair_prompt(draft=draft)
            if draft is not None:
                repair_instructions += '\n' + load_prompt('tagger-field-repair-suffix')
        prompt = tagger_prompt(include_output=draft is None) + '\n\n' + repair_instructions
        directory = DirectoryView(index)
        context = self._object_context(directory, message, feedback)
        context.update(repair_mode='fields' if draft is not None else 'regenerate',
                       allowed_paths=([path for path in feedback if path]
                                      if allowed_paths is None else list(allowed_paths)),
                       draft=draft, original_response=original.raw if draft is None else None,
                       previous_directory_results=original.tool_calls or [])
        if directory_repair:
            context.update(repair_kind=repair_kind, allowed_remove_paths=list(allowed_remove_paths))
        if previous_result is not None:
            if isinstance(previous_result.conversation, dict):
                prompt = repair_instructions
                keys = ('validation_feedback', 'repair_mode', 'allowed_paths', 'draft')
                if directory_repair:
                    keys += ('repair_kind', 'allowed_remove_paths')
                context = {key: context[key] for key in keys}
            else:
                # Older adapters rely on task facts supplied directly in context.
                context.pop('original_response', None)
        if directory_repair and self.taxonomy == 'hierarchical':
            return self.request(prompt, context, tools=DIRECTORY_TOOLS, local_tool=directory.invoke,
                                stage='tagger', previous_result=previous_result,
                                allow_continuation_tools=True)
        return self.request(prompt, context, stage='tagger', previous_result=previous_result)

    def plan_proposal(self, proposal: dict[str, Any], message: dict[str, Any], routing: dict[str, Any],
                      *, previous_result=None) -> ModelResult:
        prompt = load_prompt('router-prompt')
        if self.mode == 'live':
            context = routing if previous_result is not None else {'proposal': proposal, 'message': message, **routing}
            return self.request(prompt, context, stage='router', previous_result=previous_result)
        attach_ids = set(routing['attach_candidate_ids'])
        match = next((t for t in routing['pending_query_results']
                      if t['id'] in attach_ids and t['proposed_name'] == proposal['name']), None)
        return ModelResult({'action': 'attach' if match else 'new', 'ticket_id': match['id'] if match else None,
                            'reason': 'deterministic fixture'}, 'fake', self.model, prompt, 0)

    def review(self, ticket: dict[str, Any], evidence: list[dict[str, Any]], index: list[dict[str, Any]], feedback: str | None = None, history_lookup: Callable | None = None) -> ModelResult:
        prompt = worker_prompt(ticket)
        if self.mode == 'live':
            tools = [*web_tools.TOOL_SCHEMAS, HISTORY_TOOL] if history_lookup else web_tools.TOOL_SCHEMAS
            if hasattr(index, 'invoke'):
                from .flow.review_scope import CATALOG_TOOLS
                tools = [*tools, *CATALOG_TOOLS]
            return self.request(prompt, self._review_context(ticket, evidence, index, feedback),
                                tools=tools, history_lookup=history_lookup,
                                local_tool=getattr(index, 'invoke', None), stage='worker')
        return ModelResult({'decision': 'approve', 'tag_name': ticket['proposed_name'], 'kind': ticket['kind'],
            'aliases': [], 'one_liner': 'fixture definition', 'scope_hint': '命中原词；不命中其他概念',
            'research_body': 'Synthetic entry supplies the definition for this deterministic offline fixture.', 'citations': [],
            'external_citations': [{'source_url': 'https://fixture.example/concepts',
                                    'quote': f"Synthetic glossary entry: {ticket['proposed_name']}", 'source_type': 'fixture'}]},
            'fake', self.model, prompt, 0)

    def resolve_rejected_tag(self, phase, context, *, previous_result=None, directory=None) -> ModelResult:
        """Send only the prompt and tools for the current replacement phase."""
        prompt = load_prompt(f'worker-replacement-{phase}')
        tools = web_tools.TOOL_SCHEMAS if phase == 'research' else None
        if directory is not None:
            from .flow.review_scope import CATALOG_TOOLS
            tools = [*(tools or []), *CATALOG_TOOLS]
        return self.request(prompt, context, tools=tools, local_tool=getattr(directory, 'invoke', None),
                            stage='worker', previous_result=previous_result)

    def reconsider_review(self, ticket, evidence, continuation, history_lookup, local_tool, local_tools):
        context = {'ticket': ticket, 'evidence': evidence, **continuation, **self._prefix_contract(evidence)}
        return self.request(worker_prompt(ticket) + '\n' + load_prompt('worker-reconsider-suffix'),
                            context, tools=[*web_tools.TOOL_SCHEMAS, HISTORY_TOOL, *local_tools],
                            history_lookup=history_lookup, local_tool=local_tool, stage='worker')

    def repair_continuation(self, ticket, evidence, continuation, original, feedback, *, draft, mode,
                            previous_result=None):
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
        if previous_result is not None:
            context = {key: context[key] for key in ('draft', 'repair_mode', 'validation_feedback', 'allowed_paths')}
        return self.request(prompt, context, stage='worker', previous_result=previous_result)

    def full_re_review(self, ticket, evidence, index, feedback, history_lookup, previous_research, new_canonical_names):
        context = self._review_context(ticket, evidence, index, feedback)
        context['previous_research'] = previous_research
        context['new_canonical_names'] = new_canonical_names
        tools = [*web_tools.TOOL_SCHEMAS, HISTORY_TOOL]
        if hasattr(index, 'invoke'):
            from .flow.review_scope import CATALOG_TOOLS
            tools.extend(CATALOG_TOOLS)
        return self.request(worker_prompt(ticket) + '\n' + load_prompt('worker-full-re-review-suffix'),
                            context, tools=tools, history_lookup=history_lookup,
                            local_tool=getattr(index, 'invoke', None), stage='worker')

    @staticmethod
    def _prefix_contract(evidence):
        paths = [ev['candidate']['path'] for ev in evidence
                 if isinstance(ev.get('candidate', {}).get('path'), dict)]
        if not paths:
            return {}
        required = [{'path_id': path['path_id'], 'position': i, 'candidate_name': node['name']}
                    for path in paths for i, node in enumerate(path['nodes'][:-1]) if not node.get('object_id')]
        return {'required_path_review': required,
                'path_review_instruction': '只为上表待解析前缀及发现明确冲突的已有前缀输出判决。'
                '已提交有效正式 ID 和引文的前缀默认保留，不逐层重审；无须处理时省略 path_review。'
                '末端只用顶层 decision 判定，建标定义写在顶层 one_liner 和 scope_hint。'}

    @staticmethod
    def _review_context(ticket, evidence, index, feedback):
        directory = index.context() if hasattr(index, 'context') else {'full_tag_index': index}
        if ticket.get('kind') == 'object':
            from .flow.reuse_context import comparison_candidates
            visible = {row['id']: row for key in ('full_tag_index','root_objects','placement_objects')
                       for row in directory.get(key, []) if isinstance(row, dict) and row.get('id')}
            if candidates := comparison_candidates(evidence, visible.values()):
                directory['title_alias_candidates'] = candidates
        return {'ticket': ticket, 'evidence': evidence, **directory, 'validation_feedback': feedback,
                **ModelAdapter._prefix_contract(evidence)}

    def repair_review(self, ticket, evidence, index, original: ModelResult, feedback, *, draft,
                       rewrite=False, previous_result=None) -> ModelResult:
        repair_tools = (web_tools.TOOL_SCHEMAS if any(
            path.startswith('/external_citations') for path in (feedback or {})) else None)
        repair_local_tool = None
        if (hasattr(index, 'invoke') and any(path.startswith('/placement/') and 'object_details' in str(message)
                                             for path, message in (feedback or {}).items())):
            from .flow.review_scope import CATALOG_TOOLS

            repair_tools = [*(repair_tools or []), *CATALOG_TOOLS]
            repair_local_tool = index.invoke

        def submit(prompt, context):
            if repair_local_tool is not None:
                prompt += ('\n本轮补查本地目录不是外部搜索。先读 placement_objects；若缺少详情，请用 object_details 的 object_ids 数组传入反馈中的对象 ID，'
                           '按返回的定义与范围复核包含关系。若原父级合理，保留该关系；不要仅为通过校验删除父级，'
                           '也不要用文字声称已读取来代替调用。')
            return self.request(prompt, context, tools=repair_tools, local_tool=repair_local_tool,
                                stage='worker', previous_result=previous_result,
                                allow_continuation_tools=bool(repair_tools))

        def compact(context, keys):
            for field in ('suggested_parent_objects', 'placement_objects'):
                if context.get(field):
                    keys = (*keys, field)
            return {key: context[key] for key in keys}

        # context() also records the full rows as shown. A short follow-up
        # sends suggested parents only; don't credit the omitted catalogue.
        if previous_result is not None and hasattr(index, 'parent_context'):
            context = {'validation_feedback': feedback, **index.parent_context()}
        else:
            context = self._review_context(ticket, evidence, index, feedback)
        if rewrite:
            prompt = worker_prompt(ticket) + '\n\n' + load_prompt('worker-rewrite-suffix')
            context.update(original_decision=draft, previous_research=original.tool_calls or [],
                           repair_mode='rewrite', allowed_fields=worker_fields(ticket['kind']))
            if self.mode == 'live':
                if previous_result is not None:
                    context = compact(context, ('original_decision', 'repair_mode', 'allowed_fields', 'validation_feedback'))
                return submit(prompt, context)
            return self.review(ticket, evidence, index, feedback)

        prompt = worker_prompt(ticket, include_output=draft is None) + '\n\n' + repair_prompt(draft=draft)
        prompt += ' ' + load_prompt('worker-field-repair-suffix')
        fields = [path for path in feedback if path]
        context.update(original_decision=draft if draft is not None else original.raw,
                       previous_research=original.tool_calls or [], repair_mode='fields' if draft is not None else 'regenerate',
                       repair_fields=fields, allowed_paths=fields)
        if self.mode == 'live':
            if previous_result is not None:
                context = compact(context, ('original_decision', 'repair_mode', 'repair_fields', 'allowed_paths', 'validation_feedback'))
                context['original_decision'] = draft
            return submit(prompt, context)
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
                feedback[location] = (f'收到 {describe_value(value)}，第 {i} 项的{expected}尚未由本轮成功 web_fetch 正文核验。'
                                      '请对该资料调用 web_fetch，并逐字提交同一 URL 的正文片段；搜索摘要或标题不算正文。'
                                      if isinstance(row, dict) else
                                      f'收到 {describe_value(row)}，第 {i} 项需提交 source_url 与 quote，并由本轮成功 web_fetch 正文核验。')
        context = self._review_context(ticket, evidence, index, feedback)
        context.update(original_decision=decision, previous_research=previous_research, missing_fields=missing_fields)
        if self.mode == 'live':
            return self.request(prompt, context, tools=web_tools.TOOL_SCHEMAS, stage='worker')
        return ModelResult({'external_citations': []}, 'fake', self.model, prompt, 0)
