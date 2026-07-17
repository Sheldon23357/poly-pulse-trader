# Tag Whitelist

This whitelist was selected from a live scan of 6,761 Gamma API tags on
2026-07-13. It favors repeatable topics with public primary sources and clear
resolution paths. Tags are only a discovery filter; the local classifier and
order-book checks remain mandatory.

## Precision queue

| ID | Label | Why it is included |
| --- | --- | --- |
| 1396 | International affairs | Official statements, treaties, and major wire reporting. |
| 933 | federal government | Agencies, executive actions, and public records. |
| 757 | legal cases | Court dockets and written rulings. |
| 458 | legislation | Bill text, legislative calendars, and recorded votes. |
| 238 | regulation | Agency notices, rules, and enforcement actions. |
| 129 | federal reserve | Scheduled decisions, speeches, and official releases. |
| 225 | economics | Official macroeconomic releases and policy data. |
| 702 | Inflation | CPI, PCE, and other scheduled statistical releases. |
| 370 | GDP | National statistics offices and scheduled releases. |
| 131 | interest rates | Central-bank meeting schedules and policy decisions. |
| 993 | jobs | Labor-market releases and employment reports. |
| 102000 | Macro Indicators | Scheduled economic releases. |
| 101800 | Economic Policy | Government policy and official actions. |

The precision queue uses exact tags only, without related-tag expansion.

## Triage queue

These tags improve recall but require local semantic filtering because they can
bring in social, culture, and multi-outcome markets through related tags.

| ID | Label | Handling |
| --- | --- | --- |
| 2 | Politics | Research candidates after the deny rules. |
| 144 | Elections | Joint-model queue for `negRisk` market families. |
| 100265 | Geopolitics | Exclude financial `Up or Down` contracts locally. |
| 101794 | Foreign Policy | Research candidates after rule clarity checks. |
| 102620 | Sanctions | Research candidates after official-source checks. |

## Opt-in tags

Do not enable these until the research prompt has a specialist evidence policy:
`87` Climate, `404` Energy, `835` Artificial intelligence, `22` Technology,
and `101422` Healthcare.

## Deny rules

Crypto, sports, financial price contracts, and independent multi-outcome legs
are excluded by the classifier. The triage queue also rejects the exact tags
`Mentions`, `Tweet Markets`, `Culture`, `Celebrity`, and `Awards`, along with
titles that contain `post`, `tweet`, `headline`, or `praise`.

## Retrieval behavior

The client requests each tag with its queue-specific `related_tags` setting,
merges results by market ID, sorts by `createdAt`, and applies the configured
overall limit. Set both tag-ID lists to `[]` to intentionally return to
whole-market discovery.

Markets marked with Gamma's `negRisk` field are also excluded from the first
version. They are usually a family of related outcomes and require a joint
probability model rather than independent binary estimates.
