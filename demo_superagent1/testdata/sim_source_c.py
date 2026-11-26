"""Source C: unscreened trade, local press and industry notes."""

if __package__:
    from ._common import emit, fixture
else:
    from _common import emit, fixture

RECORDS = (
    ("2025-02-07", "trade/rack-observations/liquid-02", "Rack installers report a wait for liquid cooling CDU equipment",
     "An industry dispatch found the same delivery delay in interviews with three unrelated installers. Each cited a liquid cooling CDU (coolant distribution unit) that circulates coolant and separates the facility and cold-plate loops.", ()),
    ("2025-03-20", "trade/metal-dealers/copper-03", "Copper price climbs in dealers' weekly purchase bulletins",
     "A trade correspondent matched three dealer bulletins showing the copper price rising even after freight was removed from the quotations. Order volumes did not move in the same direction.", ("HG=F",)),
    ("2025-05-07", "trade/rack-observations/cdu-05", "Contractors trial a tool-free coolant distribution unit manifold",
     "A mechanical trade newsletter found two building sites testing a coolant distribution unit with an isolating manifold, allowing the service crew to replace a pump without draining the server-side loop.", ()),
    ("2025-06-20", "trade/metal-dealers/copper-06", "Scrap merchants see a widening copper price spread",
     "Three independent merchant interviews reported that the local copper price moved further above the futures benchmark because small-lot availability fell. The survey was restricted to copper quotations.", ("HG=F",)),
    ("2025-08-07", "local/buying-power/cpi-08", "US CPI change alters escalation on some municipal contracts",
     "A local paper reviewed notices from three cities; their annual escalators cite US CPI. The notices use the published consumer-price measure rather than a survey of contractors' costs.", ()),
    ("2025-09-20", "regional/lending/treasury-09", "Nominal US 10-year yield turns up in independent lease models",
     "A regional finance journal compared lease-rate templates distributed by three brokers. Each used the nominal US 10-year yield as a funding benchmark; none used the shorter policy rate.", ()),
    ("2025-11-07", "trade/resellers/nvda-11", "NVDA updates support workflow for reseller returns",
     "Three independently published reseller circulars point to the same change: NVDA requires an incident number before a warranty return. The notices say nothing about memory configurations or supplier contracts.", ("NVDA",)),
    ("2025-12-20", "local/clinics/glp1-12", "GLP-1 receptor agonist follow-ups shift to weekday evenings",
     "Local clinic calendars independently added evening appointments for patients on a GLP-1 receptor agonist. Staff said the routing change reduced scheduling backlogs, not drug shortages.", ()),
    ("2026-02-07", "trade/freight/blank-sailings-02", "Container blank sailings leave exporters looking for space",
     "A port-industry digest matched vessel schedule revisions across three routes. Container blank sailings, where carriers cancel scheduled voyages, cut projected outbound slots; the notices do not discuss metals cargo pricing.", ()),
    ("2026-03-20", "trade/packaging/hybrid-03", "Hybrid bonding metrology shows up in trade-school syllabuses",
     "An education reporter found separate courses for surface activation, alignment and hybrid bonding. The named technique forms direct dielectric and metal connections between dies; the syllabuses give no evidence of an Nvidia procurement decision.", ()),
    ("2026-05-07", "trade/dairies/milk-05", "Class III milk price revisions alter cheese-plant invoices",
     "A rural-paper survey found regional handlers applying the revised Class III milk price, a dairy pricing benchmark tied to cheese production. The surveyed invoices cover raw milk only.", ()),
    ("2026-06-20", "trade/energy/clean-spread-06", "Clean spark spread shows up in three independent generator notes",
     "An unscreened industry digest found each note charting the clean spark spread: the power margin after gas input and carbon allowances. None equates the spread with a standalone gas price.", ()),
)


def messages():
    return fixture("C", "industry-desk", RECORDS)


if __name__ == "__main__":
    emit(messages())
