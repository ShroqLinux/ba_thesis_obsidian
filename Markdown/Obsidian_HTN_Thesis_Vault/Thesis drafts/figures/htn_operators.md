%% Converted from tex/figures/htn_operators.tex — label: tab:htn-operators %%

*Table: Primitive operators of the SEAD domain.*

| Operator | Precondition | Effects |
|---|---|---|
| *fly-to-area* | `at-base` | +`at-area`, −`at-base` |
| *act-as-decoy* | `at-area` | +`radar-emitting`, −`radar-silent` |
| *listen-passively* | `radar-emitting` | +`radar-located` |
| *suppress-radar* | `radar-located` | +`radar-suppressed` |
| *check-result* | `at-area` | +`result-checked` |
| *return-to-base* | `at-area` | +`at-base`, −`at-area` |
