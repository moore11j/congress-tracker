# Dated OTC institutional identities

December 1, 2026: the existing reference request restricted Massive to `market=stocks`, leaving OTC securities unmatched. Ten complete September 30 CUSIP responses from `market=otc` match independently acquired OpenFIGI share-class FIGIs: UNCRY, AAGIY, AXAHY, AXIAY, IFNNY, LSEGY, TELWY, ATEYY, ENLAY and FNMA.

The repair retains the original stock evidence and stages OTC originals under a separate feed. The shared batch reader verifies both. The ordinary warming job uses its next existing request slot for OTC after a stock no-match, preserving its quota and collector lock. Unresolved stock/OTC observations alternate; verified scopes leave the queue. Currency, instrument class, exact reporting period, source hashes, observation date and conflict guards remain. OTC requires a valid share-class FIGI; stock-specific missing-FIGI exceptions cannot apply.

Focused validation: 94 initial existing/new cases passed; two failures exposed fixture URL ordering and the SQL bind bound, both corrected. The final 41-case suite passes, including all warming contracts, the 5,001-parameter bound, ten complete sources, and actual staged-reference publication with unchanged position facts, immutable repeat and no delivery. Linux CI is pending. No production OTC staging or publication yet.

The separate OpenFIGI discovery completed 3,926 identifiers with 393 free requests: 1,579 candidates, 1,790 no matches, 537 invalid identifiers, 20 uncertain requests quarantined. Current mappings alone do not prove historical identities. A bounded next qualification plan selects 1,180 dated OTC scopes across 691 candidate identifiers, excluding the ten retained probes; no retries, no public writes, and existing account only.
