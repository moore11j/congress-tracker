# SEC decimal financial recovery

WMB's September 2026 original reports diluted EPS as `.56` and `.53` without a transformation. The inline reader required a digit before the decimal point and rejected the whole filing, preventing otherwise valid current ratios from refreshing.

The untransformed decimal rule now accepts an omitted integer part and a trailing decimal point, consistent with [XML Schema decimal lexical representation](https://www.w3.org/TR/xmlschema-2/#decimal). Explicit sign/scale, finite bounds, namespace, issuer and period checks remain enforced. Transformation grammars are unchanged.

88 focused tests pass, including the complete retained company directory, companyfacts and 3.62 MB filing, all hashed before compression. The actual acquisition and projection recover nine current WMB metrics while excluding the two subsidiary issuers in this combined report. Malformed decimal/exponent values remain rejected. CI and production verification are pending.

Separate diagnosis: AER, ALC, SHEL, NVS and VALE current sources are untagged HTML documents, not merely changed namespace prefixes. SAH has no tagged DocumentPeriodEndDate and its directory reports October29 rather than its September quarter end. Those sources require separately qualified HTML/period handling. Their identity checks are not relaxed by this change.
