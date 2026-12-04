"""Generate the fixed chronological corpus and its separate evaluation manifest."""

from collections import Counter
import json
from pathlib import Path

from . import sim_source_a, sim_source_b, sim_source_c
from ._common import jsonl

# A primary concept and its acceptable spellings, not an exhaustive tag set.
# Negative controls name concepts that should not substitute for that primary tag.
CONCEPTS = {
    "cpi": ("US CPI", "asset", ("CPI", "Consumer Price Index"), ("Core PCE Price Index",),
            "The US consumer-price measure; do not treat other price indexes, rent alone, or a forecast as the published index."),
    "nvidia": ("Nvidia", "entity", ("NVDA", "NVIDIA Corporation"), ("HBM",),
               "Track the issuer, including ticker-only wording. The issuer alone is not evidence of a specific component such as HBM."),
    "cdu": ("Liquid Cooling CDU", "theme", ("coolant distribution unit",), ("Immersion Cooling",),
            "A distribution unit interfaces with liquid loops and regulates flow. A dielectric immersion bath alone is a different architecture."),
    "yield": ("10-Year Treasury Yield", "asset", ("US 10-year yield", "nominal US 10-year yield"),
              ("TIPS 实际收益率", "TIPS Real Yield", "10-Year TIPS Real Yield", "Federal Funds Rate"),
              "The nominal US 10-year note yield, not the 10-year inflation-adjusted yield or overnight policy rate."),
    "glp1": ("GLP-1 Receptor Agonists", "theme", ("GLP-1 receptor agonist", "GLP-1 RA"), ("GIP/GLP-1 Dual Agonists",),
             "For this fixture, the tag covers single-target GLP-1 agonists. Do not merge the separate two-receptor category into it."),
    "copper": ("Copper Price", "asset", ("price of copper",), ("Copper Mine Production",),
               "Actual price or quotation for copper (cash or futures), not a volume or production figure with no price evidence."),
    "budget": ("财政赤字", "theme", (), ("10-Year Treasury Yield",),
               "Use two separate dimensions: the fiscal entity and the outlays-over-receipts theme. A shared Treasury publisher does not establish a yield tag."),
    "immersion": ("Immersion Cooling", "theme", ("dielectric immersion cooling",), ("Liquid Cooling CDU",),
                  "The hardware is immersed in a dielectric bath. A standalone reference to a rack CDU is not evidence for this tag."),
    "sailings": ("Container Blank Sailings", "theme", ("blank sailings",), ("Copper Price",),
                 "Scheduled container voyages are canceled. Lower capacity is not an observed commodity price move."),
    "tips": ("TIPS 实际收益率", "asset", ("TIPS Real Yield", "Treasury Inflation-Protected Securities Real Yield"),
             ("10-Year Treasury Yield",),
             "Use the inflation-linked real yield concept. Preserve the observed tenor in the message; the nominal yield is a different measure."),
    "nike": ("Nike", "entity", ("NKE", "Nike Inc."), ("Nvidia",),
             "NKE is the apparel issuer; neither the watchlist transport nor an unrelated chip tab establishes an NVDA connection."),
    "bonding": ("Hybrid Bonding", "theme", ("die-to-die hybrid bonding",), ("Nvidia", "HBM"),
                "Direct dielectric and metal bonding for die integration. A training or process signal does not establish purchase orders or a specific memory product."),
    "housing": ("Housing Starts", "asset", ("US housing starts",), ("US CPI",),
                "Units with construction begun, not changes in rent, home prices, or the consumer price index."),
    "dual": ("GIP/GLP-1 Dual Agonists", "theme", ("GIP/GLP-1 dual agonist", "dual GIP/GLP-1 receptor agonist"),
             ("GLP-1 Receptor Agonists",),
             "Both receptors are targets. A single-target comparator can be a separately grounded secondary tag, never a substitute for the dual-agonist concept."),
    "milk": ("Class III Milk Price", "asset", ("Class III price",), ("Copper Price",),
             "The Class III raw milk benchmark; the generic word 'price' does not make it the same asset as a metal quotation."),
    "pce": ("Core PCE Price Index", "asset", ("core PCE inflation",), ("US CPI",),
            "The PCE price index excluding food and energy; use its own spending scope and weights rather than treating it as an alias of CPI."),
    "reinsurance": ("Catastrophe Reinsurance", "theme", ("property catastrophe reinsurance", "cat reinsurance"),
                    ("GLP-1 Receptor Agonists",),
                    "Property catastrophe risk transfer. The word 'coverage' alone does not relate this to drug coverage."),
    "spread": ("Clean Spark Spread", "asset", ("carbon-adjusted spark spread",), ("Natural Gas Price", "Copper Price"),
               "A gas-fired generator margin net of fuel and carbon allowance costs, not the price of any one input."),
}

BEHAVIORS = {
    "cold": "propose_for_review",
    "related": "reuse_existing_or_attach_if_pending",
    "unrelated": "keep_separate_from_prior_concepts",
    "new_tag": "research_and_review_distinct_proposal",
}

# IDs stay explicit even if rows are reordered. The cold cases serve as the
# prior evidence for subsequent messages about the same concept.
CASES = {
    "cold": {
        "a-01": "cpi", "b-01": "nvidia", "c-01": "cdu", "a-02": "yield", "b-02": "glp1", "c-02": "copper",
    },
    "related": {
        "a-03": "cpi", "b-03": "nvidia", "c-03": "cdu", "a-04": "yield", "b-04": "glp1", "c-04": "copper",
        "a-05": "nvidia", "b-05": "cdu", "c-05": "cpi", "a-06": "glp1", "b-06": "copper", "c-06": "yield",
        "a-07": "cdu", "b-07": "cpi", "c-07": "nvidia", "a-08": "copper", "b-08": "yield", "c-08": "glp1",
    },
    "unrelated": {
        "a-09": "budget", "c-09": "sailings", "b-10": "nike", "a-11": "housing", "c-11": "milk", "b-12": "reinsurance",
    },
    "new_tag": {
        "b-09": "immersion", "a-10": "tips", "c-10": "bonding", "b-11": "dual", "a-12": "pce", "c-12": "spread",
    },
}
SAMPLES = frozenset({
    "a-01", "b-01", "c-01",  # Cold: indicator, issuer, technical theme.
    "a-05", "b-03", "c-03",  # Reuse: cross-source name and alias-only text.
    "a-09", "b-10", "c-09",  # Unrelated: publisher, watchlist and topical traps.
    "a-10", "b-09", "c-10",  # New: near-neighbor, architectural and evidence boundaries.
})


def annotations():
    seeds = {concept: short_id for short_id, concept in CASES["cold"].items()}
    for category, rows in CASES.items():
        for short_id, concept in rows.items():
            name, kind, aliases, forbidden, boundary = CONCEPTS[concept]
            case = {
                "category": category,
                "expected_concept": name,
                "expected_kind": kind,
                "expected_aliases": list(aliases),
                "expected_behavior": BEHAVIORS[category],
                "boundary": boundary,
                "forbidden_tags": list(forbidden),
                "prior_message_id": f"sim-{seeds[concept]}" if category == "related" else None,
                "sample": short_id in SAMPLES,
                "synthetic": True,
            }
            if concept == "budget":
                case["source_terms"] = ["federal budget deficit"]
                case["required_additional_tags"] = [{"name": "美国联邦财政", "kind": "entity", "aliases": []}]
            yield f"sim-{short_id}", case


def build_fixture():
    sources = (sim_source_a, sim_source_b, sim_source_c)
    messages = sorted((row for source in sources for row in source.messages()),
                      key=lambda row: (row["published_at"], row["message_id"]))
    ids = [row["message_id"] for row in messages]
    cases = dict(annotations())
    if len(ids) != len(set(ids)) or set(ids) != set(cases):
        raise ValueError("Message IDs must be unique and have exactly one annotation each")
    return messages, {message_id: cases[message_id] for message_id in ids}


def main():
    messages, manifest = build_fixture()
    out = Path(__file__).resolve().parent
    (out / "messages.jsonl").write_bytes(jsonl(messages).encode("utf-8"))
    (out / "manifest.json").write_bytes((json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
    counts = Counter(row["source"] for row in messages)
    source_counts = ", ".join(f"{source}={count}" for source, count in sorted(counts.items()))
    print(f"Generated {len(messages)} synthetic messages ({source_counts}) and {len(manifest)} annotations")


if __name__ == "__main__":
    main()
