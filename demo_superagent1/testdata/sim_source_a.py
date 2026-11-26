"""Source A: structured release-calendar, auction, filing and registry records."""

if __package__:
    from ._common import emit, fixture
else:
    from _common import emit, fixture

RECORDS = (
    ("2025-01-07", "macro/release/cpi-01", "US CPI release table: shelter contributes most to the monthly increase",
     "Release: Consumer Price Index (CPI). Reference period: December. Status: released. The all-items index increased 0.3% on a seasonally adjusted basis; shelter accounted for more than half the increase.", ()),
    ("2025-02-20", "auctions/ten-year/02", "Auction results: 10-year Treasury yield is 4.28% at the high stop",
     "Tenor: 10 years. Instrument: nominal Treasury note. High yield: 4.28%. The reopening reported a 2.43 bid-to-cover ratio, with indirect bidders taking 65% of the competitive award.", ()),
    ("2025-04-07", "macro/release/cpi-04", "US CPI update: used-vehicle prices reverse course",
     "Release: Consumer Price Index. Reference period: March. Status: released. The all-items index rose 0.2%; the used-vehicle component fell after two monthly gains.", ()),
    ("2025-05-20", "auctions/ten-year/05", "Auction results: nominal 10-year Treasury note stops below the when-issued yield",
     "Tenor: 10 years. High stop: 4.19%. The 10-year Treasury yield in when-issued trading immediately before the deadline was 4.21%.", ()),
    ("2025-07-07", "filings/8-k/nvidia-07", "8-K Item 2.02: Nvidia issues a revised segment presentation",
     "Registrant: Nvidia. Item 2.02 exhibit: a new table separates networking sales from the prior compute and networking total; consolidated sales figures are unchanged.", ("NVDA",)),
    ("2025-08-20", "registry/clinical/glp1-08", "Trial registry update for a GLP-1 receptor agonist dosing study",
     "Registry action: enrollment amended. An unnamed sponsor will add 60 participants to a dose-escalation study of a single-target GLP-1 receptor agonist. The primary outcome is unchanged.", ()),
    ("2025-10-07", "registry/efficiency/cdu-10", "Equipment docket records a new coolant distribution unit test result",
     "Record type: equipment test amendment. An unnamed supplier submitted a coolant distribution unit test under partial load; the unit controls coolant flow and heat transfer between the building loop and a direct-to-chip loop.", ()),
    ("2025-11-20", "contracts/metals/copper-11", "Daily settlement file revises the front-month copper price",
     "Instrument: COMEX copper futures. The revised copper price at settlement is $4.31 per pound. Only the futures settlement field changed; the exchange reported no warehouse correction.", ("HG=F",)),
    ("2026-01-07", "budget/releases/cash-01", "Monthly Treasury Statement records a smaller federal budget deficit",
     "Dataset: federal cash receipts and outlays. The federal budget deficit narrowed from $74 billion to $63 billion as estimated tax payments came in earlier. The release contains no security auction or yield data.", ()),
    ("2026-02-20", "auctions/tips/02", "Auction results: 10-year TIPS real yield settles at 1.88%",
     "Tenor: 10 years. Instrument: Treasury Inflation-Protected Securities (TIPS). The 10-year TIPS real yield stopped at 1.88%; the principal is indexed to inflation and the result is quoted in real terms.", ()),
    ("2026-04-07", "macro/release/housing-04", "Housing starts release shows more multifamily groundbreakings",
     "Dataset: New Residential Construction. Housing starts increased 3.1% at a seasonally adjusted rate as apartment projects broke ground; the release measures unit starts, not rents or house prices.", ()),
    ("2026-05-20", "macro/release/pce-05", "Core PCE price index release shows a lower services contribution",
     "Dataset: Personal Income and Outlays. The core PCE price index, which excludes food and energy, rose 0.1% for the month. The measure comes from the national accounts and uses spending weights different from household consumer-price surveys.", ()),
)


def messages():
    return fixture("A", "release-ledger", RECORDS)


if __name__ == "__main__":
    emit(messages())
