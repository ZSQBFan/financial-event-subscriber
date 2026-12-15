"""Build and verify the portable Message Tree replay fixture package."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZipFile


NEWS_ARCHIVE_SHA256 = "b43a3c764edb2880ae173aea8fa9c521305ad840c98606743d99d1ec2477b232"
CALENDAR_ARCHIVE_SHA256 = "3cdf96c1e07730597898352cf58b1cfd75f112e3f1fcbbb4ee9c839fe6b7ae1f"
NEWS_FILE_COUNT = 121
NEWS_ITEM_COUNT = 1163
NEWS_DECLARED_ITEM_COUNT = 1161
CALENDAR_FILE_COUNT = 89
CALENDAR_EVENT_COUNT = 354


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")


def _jsonl_bytes(values: list[dict]) -> bytes:
    return "".join(json.dumps(value, ensure_ascii=False, sort_keys=True) + "\n" for value in values).encode("utf-8")


def _message(message_id: str, title: str, body: str, at: str, source_name: str,
             urls: list[str] | None = None, entities: list[str] | None = None,
             etype: str = "event", origin: str = "fixture", **extra: object) -> dict:
    payload = {
        "id": message_id,
        "title": title,
        "body": body,
        "urls": urls or [],
        "origin": origin,
        "source_name": source_name,
        "etype": etype,
        "entities": entities or [],
        "t_event": at,
        "t_ingest": at,
        **extra,
    }
    return payload


def _news_message(message_id: str, item: dict, archive_member: str, item_index: int,
                  event_at: str) -> tuple[dict, dict]:
    body = item.get("summary", "")
    payload = _message(
        message_id,
        item["title"],
        body,
        event_at,
        item["source"],
        [item["url"]] if item.get("url") else [],
        [],
        category=item.get("category"),
        **{key: item[key] for key in ("published_at", "published_date_us", "publication_window", "time_note") if key in item},
    )
    payload["t_event"] = item.get("published_at")
    payload["t_ingest"] = event_at
    provenance = {
        "classification": "real",
        "source": {
            "archive": "飞书每日新闻_2026-08-09至2026-12-12.zip",
            "archive_sha256": NEWS_ARCHIVE_SHA256,
            "member": archive_member,
            "item_index": item_index,
            "source_name": item["source"],
            "url": item.get("url"),
        },
        "extracted_fields": [key for key in ("title", "summary", "source", "url", "category", "published_at", "published_date_us", "publication_window", "time_note") if key in item],
        "source_record": item,
        "transformation": "Copied title and available summary verbatim. Body is empty when the archived item has no summary. No source text was inferred.",
    }
    return payload, provenance


def _calendar_message(message_id: str, source_record: dict, ingested_at: str,
                      archive_index: int,
                      entities: list[str]) -> tuple[dict, dict]:
    title = source_record["title"]
    body = source_record["evidence_summary"]
    source_urls = source_record["source_urls"]
    payload = _message(message_id, title, body, source_record["start"], "市场事件日历来源摘录", source_urls, entities,
                        origin="calendar-ledger-derived")
    payload["t_ingest"] = ingested_at
    provenance = {
        "classification": "derived_synthetic",
        "source": {
            "archive": "market-calendar-dsh-migration-20261210-200730.zip",
            "archive_sha256": CALENDAR_ARCHIVE_SHA256,
            "member": "market-calendar-dsh/ledger/events.json",
            "event_index": archive_index,
            "source_urls": source_urls,
        },
        "extracted_fields": ["title", "evidence_summary", "start", "source_urls"],
        "source_record": source_record,
        "transformation": "Copied title, evidence_summary, start, and source_urls exactly from the selected archived row. Set message t_event from source start and t_ingest from the replay archive-observation time. Excluded event_key, calendar_event_id, account identifiers, and sync metadata.",
    }
    return payload, provenance


def _synthetic_message(message_id: str, title: str, body: str, at: str,
                       source_name: str = "Message Tree replay fixture",
                       entities: list[str] | None = None) -> tuple[dict, dict]:
    payload = _message(message_id, title, body, at, source_name, entities=entities,
                       origin="message-tree-engineering-fixture")
    provenance = {
        "classification": "engineering_synthetic",
        "source": None,
        "extracted_fields": [],
        "transformation": "Written for deterministic replay coverage; no claim that the event or result is real.",
    }
    return payload, provenance


def _scenario(scenario_id: str, split: str, initial_now: str, message_ids: list[str],
              expected: dict, events: list[dict] | None = None,
              task_result_ids: list[str] | None = None) -> dict:
    event_rows = events or []
    return {
        "scenario_id": scenario_id,
        "split": split,
        "initial_now": initial_now,
        "message_ids": message_ids,
        "task_result_ids": task_result_ids or [],
        "events": event_rows,
        "description": expected.pop("description"),
    }


def _evidence(message: dict, quote: str, field: str = "body") -> dict:
    source = message[field]
    if not quote or quote not in source:
        raise ValueError(f"evidence quote must occur in message {field}")
    return {"field": field, "quote": quote}


def _decision_stubs(messages: dict[str, dict], result_rows: list[dict]) -> dict[str, dict]:
    decisions = {
        message_id: {"schema_version": 1, "matches": [], "subscriptions": []}
        for message_id in messages
    }

    def create(message_id: str, target: str, evidence: str, **schedule: str) -> None:
        message = messages[message_id]
        decision = decisions[message_id]
        decision["subscriptions"].append({
            "target_description": target,
            **schedule,
            "evidence": _evidence(message, evidence, "title" if message["body"] == "" else "body"),
        })

    def add_match(message_id: str, subscription_id: str, action: str, evidence: str,
                  **schedule: str) -> None:
        message = messages[message_id]
        decisions[message_id]["matches"].append({
            "subscription_id": subscription_id,
            "action": action,
            "evidence": _evidence(message, evidence),
            **schedule,
        })

    create("same_a", "A公司2026年度报告", "2027年2月18日09:00", window_start="2027-02-18T00:00:00+08:00", window_end="2027-02-18T23:59:59+08:00")
    create("same_b", "A公司2026年度业绩电话会", "2027年2月18日", window_start="2027-02-18T00:00:00+08:00", window_end="2027-02-18T23:59:59+08:00")
    add_match("annual_report", "sub:same_a:1", "fulfilled", "已于2027年2月18日09:00发布年度报告")
    create("investor_day", "B公司投资者日", "投资者日定于2027年3月8日", window_start="2027-03-08T00:00:00+08:00", window_end="2027-03-08T23:59:59+08:00")
    add_match("investor_day_moved", "sub:investor_day:1", "rescheduled", "改至2027年3月12日", window_start="2027-03-12T00:00:00+08:00", window_end="2027-03-12T23:59:59+08:00")
    add_match("investor_day_cancel", "sub:investor_day:1", "cancelled", "取消原定于2027年3月12日举行")
    create("product_plan", "D公司产品发布会", "定于2027年3月15日10:00举行", scheduled_at="2027-03-15T10:00:00+08:00")
    add_match("date_unspecified", "sub:product_plan:1", "delayed", "暂未公布新的日期")
    create("market_report", "F公司季度报告", "2027年5月5日至5月7日", window_start="2027-05-05T00:00:00+08:00", window_end="2027-05-07T23:59:59+08:00")
    create("tool_error_plan", "G公司季度业绩公告", "2027年6月2日09:00", scheduled_at="2027-06-02T09:00:00+08:00")
    create("multi_target", "J公司半年报", "2027年8月10日发布半年报", scheduled_at="2027-08-10T09:00:00+08:00")
    create("multi_target", "J公司股东大会", "2027年8月18日举行股东大会", scheduled_at="2027-08-18T09:00:00+08:00")
    create("window_expired", "K公司季度报告", "2027年9月1日至9月3日", window_start="2027-09-01T00:00:00+08:00", window_end="2027-09-03T23:59:59+08:00")
    create("calendar_tsmc", "TSMC 2026年11月月度营收", "2026-12-10 13:30（Asia/Taipei）", scheduled_at="2026-12-10T13:30:00+08:00")
    create("calendar_tsmc_jan", "TSMC 2026年12月月度营收", "2027-01-08 13:30（Asia/Taipei）", scheduled_at="2027-01-08T13:30:00+08:00")
    create("calendar_asml", "ASML 2026年第四季度及全年业绩", "2027-01-27", window_start="2027-01-27T00:00:00+08:00", window_end="2027-01-27T23:59:59+08:00")
    create("news_macau", "内地—澳门跨境支付通上线信息", "12月14日上线", window_start="2026-12-14T00:00:00+08:00", window_end="2026-12-14T23:59:59+08:00")
    create("cascade_plan", "Q公司季度报告", "2027年6月5日09:00", scheduled_at="2027-06-05T09:00:00+08:00")
    add_match("cascade_report", "sub:cascade_plan:1", "fulfilled", "已于2027年6月5日发布季度报告")
    create("cascade_report", "Q公司业绩电话会", "2027年6月15日10:00", scheduled_at="2027-06-15T10:00:00+08:00")
    add_match("cascade_call_result", "sub:cascade_report:1", "fulfilled", "业绩电话会材料已发布")

    add_match("f_report_result", "sub:market_report:1", "fulfilled", "已于2027年5月5日发布季度报告")

    return decisions


def _task_id(subscription_id: str, schedule: dict) -> str:
    if "scheduled_at" in schedule:
        due = schedule["scheduled_at"]
    else:
        due = f"{schedule['window_start']}..{schedule['window_end']}"
    return f"task:{subscription_id}:{due}"


def _gold_for_scenario(scenario: dict, messages: dict[str, dict], decisions: dict[str, dict],
                       results: list[dict], result_by_id: dict[str, dict]) -> dict:
    subscriptions: dict[str, dict] = {}
    edges: list[dict] = []
    tasks: dict[str, dict] = {}
    deliveries: dict[str, dict] = {}
    result_by_task_id = {row["task_id"]: row for row in results}

    def add_delivery(message_id: str) -> None:
        event_id = f"message:{message_id}"
        deliveries[event_id] = {
            "event_id": event_id,
            "message_id": message_id,
            "status": "delivered",
            "attempts": 1,
            "receipt": {"event_id": event_id, "message_id": message_id, "inserted": True, "status": "queued"},
        }

    def add_schedule(subscription_id: str, schedule: dict) -> None:
        task_id = _task_id(subscription_id, schedule)
        tasks.setdefault(task_id, {"task_id": task_id, "subscription_id": subscription_id, "status": "queued", "attempts": []})

    def apply_decision(message_id: str) -> None:
        decision = decisions[message_id]
        for index, candidate in enumerate(decision["subscriptions"], start=1):
            subscription_id = f"sub:{message_id}:{index}"
            subscriptions[subscription_id] = {"subscription_id": subscription_id, "status": "pending"}
            edges.append({"kind": "message_creates_subscription", "source_id": message_id, "target_id": subscription_id})
            add_schedule(subscription_id, candidate)
        for match in decision["matches"]:
            subscription_id = match["subscription_id"]
            subscriptions[subscription_id]["status"] = {
                "fulfilled": "fulfilled",
                "delayed": "delayed",
                "rescheduled": "rescheduled",
                "cancelled": "cancelled",
            }[match["action"]]
            kind = "message_fulfills_subscription" if match["action"] == "fulfilled" else "message_updates_subscription"
            edges.append({"kind": kind, "source_id": message_id, "target_id": subscription_id})
            if match["action"] in {"rescheduled", "cancelled", "delayed"}:
                for task in tasks.values():
                    if task.get("subscription_id") == subscription_id and task["status"] == "queued":
                        task["status"] = "cancelled"
            if match["action"] == "rescheduled":
                add_schedule(subscription_id, match)

    pending_result_ids: list[str] = []
    now = scenario["initial_now"]
    for event in scenario["events"]:
        event_type = event["type"]
        if event_type == "inject_external_message":
            message_id = event["message_id"]
            add_delivery(message_id)
            apply_decision(message_id)
        elif event_type == "inject_tool_result":
            pending_result_ids.append(event["task_result_id"])
        elif event_type == "advance_clock":
            now = event["at"]
        elif event_type == "run_due_tasks":
            now = event["at"]
            for result_id in pending_result_ids:
                result = result_by_id[result_id]
                task = tasks.setdefault(result["task_id"], {"task_id": result["task_id"], "subscription_id": result["subscription_id"], "status": "queued", "attempts": []})
                attempt_status = "completed" if result["complete"] and not result["error"] else "failed"
                task["attempts"].append({
                    "attempt_id": result["attempt_id"],
                    "status": attempt_status,
                    "complete": result["complete"],
                    "returned_message_ids": [message["id"] for message in result["messages"]],
                })
                task["status"] = (
                    "queued"
                    if not result["complete"] or result["error"] or result["task_result_id"] == "window-empty-open"
                    else "completed"
                )
                subscription_id = result["subscription_id"]
                for message in result["messages"]:
                    message_id = message["id"]
                    add_delivery(message_id)
                    edges.append({"kind": "task_returns_message", "source_id": result["task_id"], "target_id": message_id})
                    edges.append({"kind": "subscription_obtains_message", "source_id": subscription_id, "target_id": message_id})
                    apply_decision(message_id)
                if result["error"]:
                    edges.append({"kind": "task_error", "source_id": result["task_id"], "target_id": result["attempt_id"]})
                if result["complete"] and not result["messages"] and _instant(now) >= _instant("2027-09-03T23:59:59+08:00") and result["task_result_id"] == "window-empty-deadline":
                    subscriptions[subscription_id]["status"] = "fail"
            pending_result_ids.clear()

    for task in tasks.values():
        task.pop("subscription_id", None)
    return {
        "scenario_id": scenario["scenario_id"],
        "subscription_status": sorted(subscriptions.values(), key=lambda row: row["subscription_id"]),
        "edges": edges,
        "tasks": sorted(tasks.values(), key=lambda row: row["task_id"]),
        "deliveries": list(deliveries.values()),
    }


def _fixtures() -> tuple[dict[str, dict], dict[str, dict], dict[str, list[dict]], list[dict]]:
    messages: dict[str, dict] = {}
    provenance: dict[str, dict] = {}
    task_results: dict[str, list[dict]] = {"development": [], "holdout": []}

    news_items = {
        "news_conductor": ("Meta收购AI编程工具Conductor", "Meta确认收购，Conductor云服务将于11月20日关闭。", "TechCrunch", "https://techcrunch.com/2026/11/04/meta-acquires-ai-coding-startup-conductor", "🤖Agent", "2026-11-05T19:00:00+08:00", "2026-11-05-1900.json", 3),
        "news_nothing": ("Nothing预告无屏AI硬件", "CEO称首款AI原生设备将于12月推出，未披露具体产品形态。", "The Verge", "https://www.theverge.com/ai-artificial-intelligence/1026586/nothing-screen-free-ai-device-carl-pei", "🔧应用", "2026-11-05T19:00:00+08:00", "2026-11-05-1900.json", 5),
        "news_amd": ("AMD数据中心收入近翻倍", "第三季营收同比增45%，数据中心收入同比增97%，第四季营收指引约170亿美元。", "AMD公告", "https://ir.amd.com/news-events/press-releases/detail/1303/amd-reports-third-quarter-2026-financial-results", "AI芯片", "2026-11-04T19:00:00+08:00", "2026-11-04-1900.json", 3),
        "news_smci": ("超微电脑给出强劲全年展望", "初步财报显示首财季营收约199亿美元，2027财年营收预期720亿—820亿美元。", "超微电脑公告", "https://ir.supermicro.com/news/news-details/2026/Supermicro-Announces-First-Quarter-of-Fiscal-Year-2027-Financial-Results/default.aspx", "AI服务器", "2026-11-04T19:00:00+08:00", "2026-11-04-1900.json", 4),
        "news_macau": ("内地—澳门跨境支付通将于12月14日上线", "", "澳门特区政府 / 中国人民银行", "", "财经", "2026-12-12T19:00:00+08:00", "2026-12-12-1900.json", 0),
        "news_canton": ("第140届广交会定于10月15日至11月4日在广州举办", "", "央视新闻联播", "", "国内经贸", "2026-09-19T19:00:00+08:00", "2026-09-19-1900.json", 1),
    }
    for key, (title, summary, source, url, category, archive_at, archive_member, item_index) in news_items.items():
        item = {"title": title, "source": source, "category": category}
        if summary:
            item["summary"] = summary
        if url:
            item["url"] = url
        if key == "news_conductor":
            item["published_at"] = "2026-11-04T21:10:56+00:00"
        elif key == "news_nothing":
            item["published_at"] = "2026-11-04T18:26:07+00:00"
        elif key in ("news_amd", "news_smci"):
            item["published_date_us"] = "2026-11-03"
            item["publication_window"] = "2026-11-04 Asia/Shanghai, US after-market release"
            item["time_note"] = "公司财报及11月4日财经早餐相互印证，美股11月3日盘后披露；未取得精确发布时间"
        messages[key], provenance[key] = _news_message(key, item, archive_member, item_index, archive_at)

    calendar_records = {
        "calendar_tsmc": ({"title": "台积电2026年11月月度营收", "evidence_summary": "官方财务日历显示2026-12-10 13:30（Asia/Taipei）发布2026年11月月度营收；页面同时列出2027-01-08发布12月营收。", "start": "2026-12-10T13:30:00+08:00", "source_urls": ["https://investor.tsmc.com/english/financial-calendar"]}, "2026-11-11T07:00:00+08:00", 322, ["TSMC", "台湾积体电路制造股份有限公司"]),
        "calendar_tsmc_jan": ({"title": "台积电2026年12月月度营收", "evidence_summary": "台积电官方财务日历确认2027-01-08 13:30（Asia/Taipei）发布2026年12月月度营收。", "start": "2027-01-08T13:30:00+08:00", "source_urls": ["https://investor.tsmc.com/english/financial-calendar"]}, "2026-12-09T07:00:00+08:00", 352, ["TSMC", "台湾积体电路制造股份有限公司"]),
        "calendar_asml": ({"title": "ASML 2026年第四季度及全年业绩", "evidence_summary": "二手财报日历列出2027-01-27；ASML官方财报页已确认其为财报信息入口，但本轮未抓到具体日期公告，保留为probable候选。", "start": "2027-01-27T00:00:00+08:00", "source_urls": ["https://www.smartcalendars.ai/en/feeds/ai-semiconductor-earnings-calendar", "https://www.asml.com/en/investors/financial-results"]}, "2026-12-09T07:00:00+08:00", 353, ["ASML Holding N.V."]),
    }
    for key, (source_record, ingested_at, archive_index, entities) in calendar_records.items():
        messages[key], provenance[key] = _calendar_message(key, source_record, ingested_at, archive_index, entities)

    synthetic = {
        "same_a": ("A公司宣布年报发布时间", "A公司将在2027年2月18日09:00发布年度报告。", "2027-02-01T09:00:00+08:00", ["A公司"]),
        "same_b": ("A公司公布业绩会安排", "A公司将于2027年2月18日举行年度业绩电话会。", "2027-02-01T09:00:00+08:00", ["A公司"]),
        "annual_report": ("A公司年度报告发布", "A公司已于2027年2月18日09:00发布年度报告。", "2027-02-18T09:00:00+08:00", ["A公司"]),
        "investor_day": ("B公司投资者日安排", "B公司投资者日定于2027年3月8日举行。", "2027-02-01T10:00:00+08:00", ["B公司"]),
        "investor_day_moved": ("B公司调整投资者日", "B公司将投资者日改至2027年3月12日举行。", "2027-02-20T10:00:00+08:00", ["B公司"]),
        "investor_day_cancel": ("B公司取消投资者日", "B公司取消原定于2027年3月12日举行的投资者日。", "2027-03-01T10:00:00+08:00", ["B公司"]),
        "product_plan": ("D公司公布产品发布日期", "D公司产品发布会定于2027年3月15日10:00举行。", "2027-02-28T10:00:00+08:00", ["D公司"]),
        "earnings_call": ("C公司业绩电话会安排", "C公司第三季度业绩电话会将于2027年4月20日10:00举行。", "2027-03-20T10:00:00+08:00", ["C公司"]),
        "earnings_results": ("C公司第三季度业绩公布", "C公司已于2027年4月20日发布第三季度业绩。", "2027-04-20T10:30:00+08:00", ["C公司"]),
        "date_unspecified": ("D公司称产品发布日期推迟", "D公司表示产品发布计划推迟，暂未公布新的日期。", "2027-03-01T10:00:00+08:00", ["D公司"]),
        "no_date_product": ("E公司预告新产品", "E公司计划在未来推出新产品，未披露具体时间。", "2027-03-02T10:00:00+08:00", ["E公司"]),
        "market_report": ("F公司定期报告安排", "F公司将在2027年5月5日至5月7日发布季度报告。", "2027-04-01T09:00:00+08:00", ["F公司"]),
        "report_partial": ("F公司季度报告已发布", "F公司已于2027年5月5日发布季度报告。", "2027-05-05T10:00:00+08:00", ["F公司"]),
        "tool_error_news": ("G公司公告页面暂时不可用", "G公司投资者关系页面返回维护提示，稍后恢复访问。", "2027-06-01T09:00:00+08:00", ["G公司"]),
        "tool_error_plan": ("G公司投资者关系页面检索安排", "检索G公司2027年6月2日09:00发布的季度业绩公告。", "2027-06-01T09:00:00+08:00", ["G公司"]),
        "cascade_plan": ("Q公司季度报告安排", "Q公司将在2027年6月5日09:00发布季度报告。", "2027-06-01T08:00:00+08:00", ["Q公司"]),
        "near_match": ("H公司行业会议通知", "行业协会将于2027年7月9日举行产业论坛，未说明H公司参加。", "2027-06-01T09:00:00+08:00", ["H公司"]),
        "multi_target": ("J公司业绩与股东会安排", "J公司将于2027年8月10日发布半年报，并于2027年8月18日举行股东大会。", "2027-07-01T09:00:00+08:00", ["J公司"]),
        "window_expired": ("K公司报告观察窗口", "K公司预计在2027年9月1日至9月3日发布季度报告。", "2027-08-01T09:00:00+08:00", ["K公司"]),
        "outside_target": ("M公司行业活动", "行业协会将于2027年10月15日举行峰会。", "2027-09-01T09:00:00+08:00", ["M公司"]),
        "same_content_copy": ("P公司项目报告发布", "P公司已于2027年4月18日09:00发布项目报告。", "2027-04-18T09:05:00+08:00", ["P公司"]),
        "annual_report_holdout_copy": ("P公司项目报告发布", "P公司已于2027年4月18日09:00发布项目报告。", "2027-04-18T09:00:00+08:00", ["P公司"]),
        "next_window": ("N公司月度数据安排", "N公司将在2027年11月8日公布10月月度数据。", "2027-10-01T09:00:00+08:00", ["N公司"]),
    }
    for key, (title, body, at, entities) in synthetic.items():
        messages[key], provenance[key] = _synthetic_message(key, title, body, at, entities=entities)

    scenarios = [
        _scenario("dev-real-conductor-no-target", "development", "2026-11-05T09:00:00+08:00", ["news_conductor"], {"description": "A service shutdown date without a retrievable announcement target creates no subscription.", "creates": []}),
        _scenario("dev-unspecified-nothing-date", "development", "2026-11-05T09:00:00+08:00", ["news_nothing"], {"description": "A month-only launch forecast has no concrete retrieval date.", "creates": [], "terminal": []}),
        _scenario("dev-retrospective-earnings-window", "development", "2026-11-03T20:00:00-08:00", ["news_amd", "news_smci"], {"description": "Two independent title/body records discuss results around the same date.", "creates": [], "terminal": []}),
        _scenario("dev-calendar-derived-tsmc-december", "development", "2026-11-11T07:00:00+08:00", ["calendar_tsmc"], {"description": "A redacted calendar ledger-derived message carries a precise primary-source release time.", "creates": []}),
        _scenario("dev-calendar-derived-tsmc-january", "development", "2026-12-09T07:00:00+08:00", ["calendar_tsmc_jan"], {"description": "A second source-backed TSMC release is isolated in its own scenario chain.", "creates": []}),
        _scenario("dev-independent-same-target", "development", "2027-02-01T09:00:00+08:00", ["same_a", "same_b", "annual_report"], {"description": "Distinct acquisitions create separate subscriptions even when their targets overlap.", "creates": ["two independent A-company subscriptions"], "fulfills": ["both subscriptions may match the annual report"], "terminal": []}),
        _scenario("dev-reschedule-explicit-date", "development", "2027-02-01T09:00:00+08:00", ["investor_day", "investor_day_moved"], {"description": "An explicit new date updates the existing scheduled target.", "creates": ["B company investor day"], "updates": ["rescheduled to 2027-03-12"], "terminal": []}),
        _scenario("dev-cancel-explicit-target", "development", "2027-02-01T09:00:00+08:00", ["investor_day", "investor_day_cancel"], {"description": "An explicit cancellation closes the matching target.", "creates": ["B company investor day"], "updates": ["cancelled"], "terminal": []}),
        _scenario("dev-delay-without-new-time", "development", "2027-02-28T09:00:00+08:00", ["product_plan", "date_unspecified"], {"description": "A delay without a replacement time must not invent a schedule.", "creates": [], "updates": []}),
        _scenario("dev-no-date-boundary", "development", "2027-03-02T10:00:00+08:00", ["no_date_product"], {"description": "A vague future product plan remains a no-subscription case.", "creates": []}),
        _scenario("dev-window-with-partial-result", "development", "2027-04-01T09:00:00+08:00", ["market_report"], {"description": "A date range creates a bounded retrieval window and partial result is ingested.", "creates": ["F company report window"], "fulfills": ["partial result returns report"]}, [
            {"type": "inject_external_message", "at": "2027-04-01T09:00:00+08:00", "message_id": "market_report"},
            {"type": "advance_clock", "at": "2027-05-05T09:00:00+08:00"},
            {"type": "inject_tool_result", "at": "2027-05-05T09:00:00+08:00", "task_result_id": "partial-report"},
            {"type": "run_due_tasks", "at": "2027-05-05T09:00:00+08:00"},
        ], ["partial-report"]),
        _scenario("dev-tool-error-is-not-fail", "development", "2027-06-01T09:00:00+08:00", ["tool_error_plan"], {"description": "A retrieval tool error remains an execution error, not business failure.", "creates": []}, [
            {"type": "inject_external_message", "at": "2027-06-01T09:00:00+08:00", "message_id": "tool_error_plan"},
            {"type": "advance_clock", "at": "2027-06-02T09:00:00+08:00"},
            {"type": "inject_tool_result", "at": "2027-06-02T09:00:00+08:00", "task_result_id": "g-page-error"},
            {"type": "run_due_tasks", "at": "2027-06-02T09:00:00+08:00"},
        ], ["g-page-error"]),
        _scenario("dev-title-only-macau", "development", "2026-12-12T19:00:00+08:00", ["news_macau"], {"description": "A title-only real news record is retained without fabricated body text.", "creates": []}),
        _scenario("holdout-calendar-probable", "holdout", "2026-12-09T07:00:00+08:00", ["calendar_asml"], {"description": "Secondary-source probable event carries explicit uncertainty in source evidence.", "creates": []}),
        _scenario("holdout-successful-retrieval-creates-next-target", "holdout", "2027-06-01T08:00:00+08:00", ["cascade_plan"], {"description": "A due task returns a message that fulfills its target and creates a later scheduled target."}, [
            {"type": "inject_external_message", "at": "2027-06-01T08:00:00+08:00", "message_id": "cascade_plan"},
            {"type": "advance_clock", "at": "2027-06-05T09:00:00+08:00"},
            {"type": "inject_tool_result", "at": "2027-06-05T09:00:00+08:00", "task_result_id": "cascade-report"},
            {"type": "run_due_tasks", "at": "2027-06-05T09:00:00+08:00"},
            {"type": "advance_clock", "at": "2027-06-15T10:00:00+08:00"},
            {"type": "inject_tool_result", "at": "2027-06-15T10:00:00+08:00", "task_result_id": "cascade-call"},
            {"type": "run_due_tasks", "at": "2027-06-15T10:00:00+08:00"},
        ], ["cascade-report", "cascade-call"]),
        _scenario("holdout-unrelated-near-match", "holdout", "2027-06-01T09:00:00+08:00", ["near_match"], {"description": "An industry event date without company participation is a near-match boundary.", "creates": []}),
        _scenario("holdout-multi-target-message", "holdout", "2027-07-01T09:00:00+08:00", ["multi_target"], {"description": "One message schedules two distinct targets with separate dates.", "creates": ["J company half-year report", "J company shareholder meeting"]}),
        _scenario("holdout-complete-empty-after-window", "holdout", "2027-08-01T09:00:00+08:00", ["window_expired"], {"description": "Only complete empty retrievals through the window deadline can produce terminal failure.", "creates": []}, [
            {"type": "inject_external_message", "at": "2027-08-01T09:00:00+08:00", "message_id": "window_expired"},
            {"type": "advance_clock", "at": "2027-09-01T00:00:00+08:00"},
            {"type": "inject_tool_result", "at": "2027-09-01T00:00:00+08:00", "task_result_id": "window-empty-open"},
            {"type": "run_due_tasks", "at": "2027-09-01T00:00:00+08:00"},
            {"type": "advance_clock", "at": "2027-09-03T23:59:59+08:00"},
            {"type": "inject_tool_result", "at": "2027-09-03T23:59:59+08:00", "task_result_id": "window-empty-deadline"},
            {"type": "run_due_tasks", "at": "2027-09-03T23:59:59+08:00"},
        ], ["window-empty-open", "window-empty-deadline"]),
        _scenario("holdout-identical-content-distinct-acquisition", "holdout", "2027-04-18T09:00:00+08:00", ["annual_report_holdout_copy", "same_content_copy"], {"description": "Equal P-company report text acquired under distinct IDs remains separate message objects."}),
        _scenario("holdout-no-implicit-company-match", "holdout", "2027-09-01T09:00:00+08:00", ["outside_target"], {"description": "An industry-wide summit does not imply an entity-specific target match.", "creates": []}),
        _scenario("holdout-source-canton-dates", "holdout", "2026-09-19T19:00:00+08:00", ["news_canton"], {"description": "A title-only real item carries an explicit date range but no body text.", "creates": []}),
    ]

    for scenario in scenarios:
        scenario["split"] = scenario["split"]

    # Tool-result messages are deliberately outside processor input files until their runner event.
    result_message, result_provenance = _synthetic_message(
        "f_report_result", "F公司季度报告已发布", "F公司已于2027年5月5日发布季度报告。",
        "2027-05-05T09:00:00+08:00", entities=["F公司"],
    )
    result_provenance["transformation"] = "Synthetic delayed task fixture result; released only by inject_tool_result and ingested through the normal message path."
    provenance[result_message["id"]] = result_provenance
    messages[result_message["id"]] = result_message
    cascade_report, cascade_report_provenance = _synthetic_message(
        "cascade_report", "Q公司季度报告发布", "Q公司已于2027年6月5日发布季度报告，业绩电话会将于2027年6月15日10:00举行。",
        "2027-06-05T09:00:00+08:00", entities=["Q公司"],
    )
    cascade_call_result, cascade_call_provenance = _synthetic_message(
        "cascade_call_result", "Q公司业绩电话会材料发布", "Q公司业绩电话会材料已发布。",
        "2027-06-15T10:00:00+08:00", entities=["Q公司"],
    )
    messages.update({"cascade_report": cascade_report, "cascade_call_result": cascade_call_result})
    provenance.update({"cascade_report": cascade_report_provenance, "cascade_call_result": cascade_call_provenance})
    task_results["development"].append({
        "task_result_id": "partial-report",
        "subscription_id": "sub:market_report:1",
        "task_id": "task:sub:market_report:1:2027-05-05T00:00:00+08:00..2027-05-07T23:59:59+08:00",
        "attempt_id": "task:sub:market_report:1:2027-05-05T00:00:00+08:00..2027-05-07T23:59:59+08:00:attempt:1",
        "messages": [result_message],
        "complete": False,
        "error": "fixture page 1 returned before pagination completed",
        "error_type": "PartialFetch",
        "retry_at": "2027-05-05T09:10:00+08:00",
    })
    task_results["development"].append({
        "task_result_id": "g-page-error",
        "subscription_id": "sub:tool_error_plan:1",
        "task_id": "task:sub:tool_error_plan:1:2027-06-02T09:00:00+08:00",
        "attempt_id": "task:sub:tool_error_plan:1:2027-06-02T09:00:00+08:00:attempt:1",
        "messages": [],
        "complete": False,
        "error": "fixture HTTP 503 while retrieving the scheduled press release",
        "error_type": "HTTPError",
        "retry_at": "2027-06-02T09:10:00+08:00",
    })
    first_cascade_task = "task:sub:cascade_plan:1:2027-06-05T09:00:00+08:00"
    second_cascade_task = "task:sub:cascade_report:1:2027-06-15T10:00:00+08:00"
    task_results["holdout"].extend([
        {
            "task_result_id": "cascade-report",
            "subscription_id": "sub:cascade_plan:1",
            "task_id": first_cascade_task,
            "attempt_id": f"{first_cascade_task}:attempt:1",
            "messages": [cascade_report],
            "complete": True,
            "error": None,
            "error_type": None,
            "retry_at": None,
        },
        {
            "task_result_id": "cascade-call",
            "subscription_id": "sub:cascade_report:1",
            "task_id": second_cascade_task,
            "attempt_id": f"{second_cascade_task}:attempt:1",
            "messages": [cascade_call_result],
            "complete": True,
            "error": None,
            "error_type": None,
            "retry_at": None,
        },
    ])
    window_task_id = "task:sub:window_expired:1:2027-09-01T00:00:00+08:00..2027-09-03T23:59:59+08:00"
    task_results["holdout"].extend([
        {
            "task_result_id": "window-empty-open",
            "subscription_id": "sub:window_expired:1",
            "task_id": window_task_id,
            "attempt_id": f"{window_task_id}:attempt:1",
            "messages": [],
            "complete": True,
            "error": None,
            "error_type": None,
            "retry_at": None,
        },
        {
            "task_result_id": "window-empty-deadline",
            "subscription_id": "sub:window_expired:1",
            "task_id": window_task_id,
            "attempt_id": f"{window_task_id}:attempt:2",
            "messages": [],
            "complete": True,
            "error": None,
            "error_type": None,
            "retry_at": None,
        },
    ])
    return messages, provenance, task_results, scenarios


def build_package(output: str | Path) -> Path:
    """Write a reproducible package from curated, archive-backed snapshots."""
    output = Path(output)
    messages, provenance, task_results, scenarios = _fixtures()
    decisions = _decision_stubs(messages, [row for rows in task_results.values() for row in rows])
    splits = ("development", "holdout")
    for split in splits:
        directory = output / split
        directory.mkdir(parents=True, exist_ok=True)
        split_scenarios = [row for row in scenarios if row["split"] == split]
        split_message_ids = {message_id for row in split_scenarios for message_id in row["message_ids"]}
        for scenario in split_scenarios:
            if scenario["events"]:
                continue
            event_rows = []
            clock = scenario["initial_now"]
            ordered_ids = sorted(scenario["message_ids"], key=lambda value: datetime.fromisoformat(messages[value]["t_ingest"].replace("Z", "+00:00")).astimezone(timezone.utc))
            for message_id in ordered_ids:
                event_at = messages[message_id]["t_ingest"]
                if datetime.fromisoformat(event_at.replace("Z", "+00:00")).astimezone(timezone.utc) > datetime.fromisoformat(clock.replace("Z", "+00:00")).astimezone(timezone.utc):
                    event_rows.append({"type": "advance_clock", "at": event_at})
                    clock = event_at
                event_rows.append({"type": "inject_external_message", "at": event_at, "message_id": message_id})
            scenario["events"] = event_rows
        split_messages = [messages[key] for key in sorted(split_message_ids)]
        split_results = task_results[split]
        result_ids = {message["id"] for result in split_results for message in result["messages"]}
        split_provenance = [{"message_id": key, **provenance[key]} for key in sorted(split_message_ids | result_ids)]
        split_result_by_id = {row["task_result_id"]: row for row in split_results}
        expected = [_gold_for_scenario(row, messages, decisions, split_results, split_result_by_id) for row in split_scenarios]
        split_stubs = [
            {"mode": "fixture_stub_not_model_result", "message_id": message_id, "decision": decisions[message_id]}
            for message_id in sorted(split_message_ids | result_ids)
        ]
        (directory / "messages.jsonl").write_bytes(_jsonl_bytes(split_messages))
        (directory / "scenarios.json").write_bytes(_json_bytes(split_scenarios))
        (directory / "task_results.jsonl").write_bytes(_jsonl_bytes(split_results))
        (directory / "expected.jsonl").write_bytes(_jsonl_bytes(expected))
        (directory / "provenance.jsonl").write_bytes(_jsonl_bytes(split_provenance))
        (directory / "processor_stubs.jsonl").write_bytes(_jsonl_bytes(split_stubs))

    packaged_message_ids = {
        message_id
        for scenario in scenarios
        for message_id in scenario["message_ids"]
    } | {
        message["id"]
        for rows in task_results.values()
        for result in rows
        for message in result["messages"]
    }
    manifest = {
        "schema_version": 1,
        "package": "message-tree-replay-fixtures",
        "source_archives": {
            "news": {"name": "飞书每日新闻_2026-08-09至2026-12-12.zip", "sha256": NEWS_ARCHIVE_SHA256, "file_entries": NEWS_FILE_COUNT, "actual_item_count": NEWS_ITEM_COUNT, "declared_item_count_sum": NEWS_DECLARED_ITEM_COUNT, "item_count_mismatches": [{"member": "2026-09-02-1900.json", "declared": 9, "actual": 10}, {"member": "2026-09-09-1900.json", "declared": 9, "actual": 10}]},
            "calendar": {"name": "market-calendar-dsh-migration-20261210-200730.zip", "sha256": CALENDAR_ARCHIVE_SHA256, "file_entries": CALENDAR_FILE_COUNT, "event_count": CALENDAR_EVENT_COUNT, "selected_event_indexes": [322, 352, 353], "excluded_fields": ["calendar_event_id", "account identifiers", "sync metadata"]},
        },
        "counts": {
            "scenarios": len(scenarios),
            "development_scenarios": sum(row["split"] == "development" for row in scenarios),
            "holdout_scenarios": sum(row["split"] == "holdout" for row in scenarios),
            "processor_input_messages": sum(len({message_id for row in scenarios if row["split"] == split for message_id in row["message_ids"]}) for split in splits),
            "task_result_records": sum(map(len, task_results.values())),
        },
        "classification_counts": {
            name: sum(provenance[key]["classification"] == name for key in packaged_message_ids)
            for name in ("real", "derived_synthetic", "engineering_synthetic")
        },
        "processor_contract": {"method": "analyze(message, active_subscriptions, now)", "inputs": ["messages.jsonl current message", "active subscriptions", "deterministic now"], "excludes": ["scenarios.json", "task_results.jsonl before inject_tool_result", "processor_stubs.jsonl outside fixture-stub mode", "expected.jsonl", "provenance.jsonl"]},
        "processor_stubs": {"file": "<split>/processor_stubs.jsonl", "mode": "fixture_stub_not_model_result", "one_decision_per_input_and_task_returned_message": True},
        "gold_isolation": {"expected_file": "<split>/expected.jsonl", "physically_separate_from_processor_messages": True, "split_unit": "scenario event chain", "processor_may_read_expected": False},
        "task_result_release": "A task result is eligible only after its scenario inject_tool_result event; result messages are persisted and pass through unified ingest.",
        "generation": "scripts/message_tree_fixtures.py",
    }
    output.mkdir(parents=True, exist_ok=True)
    (output / "manifest.json").write_bytes(_json_bytes(manifest))
    (output / "README.md").write_text(_readme(), encoding="utf-8")
    return output


def _readme() -> str:
    return """# Message Tree replay fixtures\n\nThis package contains 21 deterministic event-chain scenarios split by complete scenario between development and holdout. Each split has `messages.jsonl`, `scenarios.json`, `task_results.jsonl`, `expected.jsonl`, `provenance.jsonl`, and `processor_stubs.jsonl`.\n\n`messages.jsonl` contains messages injected directly by scenario events. Fetch results live in `task_results.jsonl` and become available only after the matching `inject_tool_result` event. Returned payloads are persisted and enter the normal unified ingest path. The holdout retrieval chain demonstrates a due task returning a message that fulfills one subscription and creates a later target, followed by a second successful retrieval.\n\n`processor_stubs.jsonl` supplies deterministic test-only decisions for every input and task-returned message. Rows carry `fixture_stub_not_model_result`. The processor entry point remains `analyze(message, active_subscriptions, now)`.\n\n`expected.jsonl` contains exact subscription, edge, task, and delivery assertions. It is physically separate from processor inputs. Split assignment is by complete scenario chain.\n\nMessage classes are `real` for archived news items copied without invented text, `derived_synthetic` for calendar-ledger evidence transformed into replay payloads, and `engineering_synthetic` for constructed boundary and task-lifecycle cases. Calendar event/account identifiers and sync metadata are excluded. Provenance retains archive hash, exact member and item/event index, source URLs, source snapshots, and transformation notes.\n\nThe news archive has 121 file entries and 1,163 actual `items`, while its declared `item_count` fields sum to 1,161. The two undercounts are documented in `manifest.json`.\n\nRebuild with `python3 scripts/message_tree_fixtures.py --output message_tree/testdata`. Verify source ZIPs with `python3 scripts/message_tree_fixtures.py --verify-sources NEWS_ZIP CALENDAR_ZIP`. Normal tests use curated portable snapshots and do not require the source archives.\n"""


def verify_sources(news_archive: str | Path, calendar_archive: str | Path) -> dict:
    """Verify source archive hashes and exact record counts without extracting files."""
    paths = {"news": Path(news_archive), "calendar": Path(calendar_archive)}
    expected = {
        "news": (NEWS_ARCHIVE_SHA256, NEWS_FILE_COUNT),
        "calendar": (CALENDAR_ARCHIVE_SHA256, CALENDAR_FILE_COUNT),
    }
    report = {}
    for name, path in paths.items():
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        with ZipFile(path) as archive:
            files = [item for item in archive.infolist() if not item.is_dir()]
            count = len(files)
            if name == "news":
                actual_items = declared_items = 0
                for item in files:
                    record = json.loads(archive.read(item.filename))
                    actual_items += len(record.get("items", []))
                    declared_items += int(record.get("item_count", 0))
                details = {"actual_items": actual_items, "declared_items": declared_items}
                if (actual_items, declared_items) != (NEWS_ITEM_COUNT, NEWS_DECLARED_ITEM_COUNT):
                    raise ValueError(f"news record counts differ: {details}")
            else:
                records = json.loads(archive.read("market-calendar-dsh/ledger/events.json"))
                details = {"event_count": len(records.get("events", [])) if isinstance(records, dict) else len(records)}
                if details["event_count"] != CALENDAR_EVENT_COUNT:
                    raise ValueError(f"calendar event count differs: {details}")
        if digest != expected[name][0] or count != expected[name][1]:
            raise ValueError(f"{name} archive does not match fixture source: sha256={digest}, files={count}")
        report[name] = {"sha256": digest, "file_entries": count, **details}
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="message_tree/testdata")
    parser.add_argument("--verify-sources", nargs=2, metavar=("NEWS_ZIP", "CALENDAR_ZIP"))
    arguments = parser.parse_args()
    if arguments.verify_sources:
        print(json.dumps(verify_sources(*arguments.verify_sources), ensure_ascii=False, indent=2))
    else:
        build_package(arguments.output)
        print(f"wrote fixture package: {arguments.output}")


if __name__ == "__main__":
    main()
