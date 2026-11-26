"""Source B: targeted watchlist searches and selected results."""

if __package__:
    from ._common import emit, fixture
else:
    from _common import emit, fixture

RECORDS = (
    ("2025-01-20", "results/semiconductors/nvidia-01", "Nvidia details a new regional support program",
     "Watchlist result for NVDA: Nvidia will bring warranty intake for enterprise customers into one support queue. The change concerns service coverage; the distributor reported no new accelerator order.", ("NVDA",)),
    ("2025-03-07", "results/drugs/glp1-03", "GLP-1 receptor agonists: pharmacy network adds a follow-up visit",
     "Watchlist search for incretin medicines returned a pharmacy protocol. New patients taking a single-target GLP-1 receptor agonist will receive a scheduled tolerance check before the next refill.", ()),
    ("2025-04-20", "results/semiconductors/nvda-04", "NVDA renews enterprise service arrangement",
     "Result excerpt: NVDA extended parts replacement for existing systems by one year. A procurement note says the agreement is for support only and adds no chip purchase commitment.", ("NVDA",)),
    ("2025-06-07", "results/drugs/glp1-06", "Pharmacy monitor reports fewer GLP-1 RA starter-dose gaps",
     "A targeted search found a wholesaler bulletin reporting more consistent delivery of low-dose GLP-1 RA packs. The bulletin covers single-target products and does not compare treatment efficacy.", ()),
    ("2025-07-20", "results/cooling/cdu-07", "Rack cooling integrators bid on more liquid cooling CDU modules",
     "Watchlist query for rack cooling returned a bid tabulation. Two operators asked for redundant pumps and pressure sensors in each liquid cooling CDU sold for their water-cooled server rows.", ()),
    ("2025-09-07", "results/metals/copper-09", "Copper futures rise after a warehouse report",
     "Watchlist result: the copper price rose 1.4% in the most active futures contract as traders responded to the latest inventory print. The contract price, not mine production, was the reported market move.", ("HG=F",)),
    ("2025-10-20", "results/macro/cpi-10", "US consumer price index surprise changes analysts' inflation nowcast",
     "A targeted macro search surfaced a note comparing the reported US consumer price index with its own forecast. The analysts marked down their near-term estimate after a softer rent reading.", ()),
    ("2025-12-07", "results/rates/ten-year-12", "Traders track a move in the US 10-year yield",
     "Watchlist result for nominal government rates: the US 10-year yield fell five basis points as Treasury dealers marked up prices for benchmark notes. No inflation-linked security contributed to the quoted yield.", ()),
    ("2026-01-20", "results/cooling/immersion-01", "Immersion cooling test puts a full rack in dielectric fluid",
     "A targeted search for server cooling found an immersion cooling trial in which the hardware was submerged in a dielectric bath. The report compares single-phase bath fluids and gives no result for rack distribution units serving direct-to-chip cold plates.", ()),
    ("2026-03-07", "results/equities/apparel-03", "Nike tests narrower footwear assortment at three outlets",
     "Watchlist result for Nike: the pilot dropped several color variants and added common sizes. A reseller measured inventory turnover only; the note does not cover semiconductor suppliers despite the workbook containing a chip-watchlist tab.", ("NKE",)),
    ("2026-04-20", "results/drugs/dual-agonists-04", "GIP/GLP-1 dual agonist study adds a comparator arm",
     "Drug watchlist result: the investigator added an active comparator to a GIP/GLP-1 dual agonist protocol. The investigational drug activates both receptors; the single-target GLP-1 product named in the appendix is a comparator, not the subject of the amendment.", ()),
    ("2026-06-07", "results/insurance/reinsurance-06", "Catastrophe reinsurance renewals favor higher attachment points",
     "Insurer watchlist result: a broker summary says buyers kept catastrophe reinsurance limits steady while accepting higher attachment points. Its renewal sample covers property catastrophe risk, not health coverage or drug spending.", ()),
)


def messages():
    return fixture("B", "watchlist-wire", RECORDS)


if __name__ == "__main__":
    emit(messages())
