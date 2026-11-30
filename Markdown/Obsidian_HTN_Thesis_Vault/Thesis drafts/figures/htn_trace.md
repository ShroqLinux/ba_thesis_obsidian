%% Converted from tex/figures/htn_trace.tex — label: tab:htn-trace %%

*Table: Decomposition trace of the SEAD HTN. Compound tasks (bold) are replaced by the subtasks of the first applicable method; primitive tasks are applied to the state and appended to the plan.*

$s_0 = \{\texttt{drone-ready},\ \texttt{at-base},\ \texttt{radar-silent}\}$

| Step | Task | Precondition | Result |
|:---:|---|---|---|
| 1 | ***suppress-enemy-radar*** | *m0*: `drone-ready` | ⟨*fly-to-area*, *find-radar*, *suppress-radar*, *check-result*, *return-to-base*⟩ |
| 2 | *fly-to-area* | `at-base` | +`at-area`, −`at-base` |
| 3 | ***find-radar*** | *m1*: `radar-emitting` (fails)<br>*m2*: `radar-silent` | ⟨*act-as-decoy*, *listen-passively*⟩ |
| 4 | *act-as-decoy* | `at-area` | +`radar-emitting`, −`radar-silent` |
| 5 | *listen-passively* | `radar-emitting` | +`radar-located` |
| 6 | *suppress-radar* | `radar-located` | +`radar-suppressed` |
| 7 | *check-result* | `at-area` | +`result-checked` |
| 8 | *return-to-base* | `at-area` | +`at-base`, −`at-area` |

$\pi = \langle \textit{fly-to-area},\ \textit{act-as-decoy},\ \textit{listen-passively},\ \textit{suppress-radar},\ \textit{check-result},\ \textit{return-to-base} \rangle$
