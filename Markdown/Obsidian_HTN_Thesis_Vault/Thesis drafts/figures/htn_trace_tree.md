%% Converted from tex/figures/htn_trace_tree.tex — label: fig:htn-trace-tree. Filled numbers are the step labels from Table tab:htn-trace. %%

```mermaid
flowchart TB
    root["<b>suppress-enemy-radar</b> ❶"]:::compound
    m0["m0: standard SEAD<br/><i>pre: drone ready</i>"]:::method
    fly["fly-to-<br/>area<br/>❷"]:::primitive
    find["find-radar ❸"]:::compound
    m1["m1: passive<br/>search<br/><i>pre: radar emitting</i>"]:::notusedMethod
    listen1["listen-<br/>passively"]:::notused
    m2["m2: decoy<br/>search<br/><i>pre: radar silent</i>"]:::method
    decoy["act-as-<br/>decoy<br/>❹"]:::primitive
    listen2["listen-<br/>passively<br/>❺"]:::primitive
    supp["suppress-<br/>radar<br/>❻"]:::primitive
    check["check-<br/>result<br/>❼"]:::primitive
    ret["return-to-<br/>base<br/>❽"]:::primitive

    root --- m0
    m0 --- fly
    m0 --- find
    m0 --- supp
    m0 --- check
    m0 --- ret
    find -.- m1
    m1 -.- listen1
    find --- m2
    m2 --- decoy
    m2 --- listen2

    linkStyle default stroke:#2e7d32,stroke-width:3px
    linkStyle 6,7 stroke:#bbb,stroke-width:2px,stroke-dasharray:5 4
    classDef compound fill:#e8edfb,stroke:#333,stroke-width:3px,color:#222
    classDef primitive fill:#ffffff,stroke:#333,color:#222
    classDef method fill:#fdf0e1,stroke:#333,stroke-dasharray:4 3,color:#222
    classDef notused fill:#f7f7f7,stroke:#bbb,color:#999
    classDef notusedMethod fill:#f7f7f7,stroke:#bbb,stroke-dasharray:4 3,color:#999
```

$s_0 = \{\texttt{drone-ready},\ \texttt{at-base},\ \texttt{radar-silent}\}$

*Figure: Decomposition of the SEAD HTN for the initial state $s_0$. Highlighted edges show the chosen decomposition; method* m1 *is not applicable because the radar is silent. Numbers refer to the steps in [[htn_trace|Table: decomposition trace]].*
