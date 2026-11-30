%% Converted from tex/figures/htn_figure.tex — label: fig:htn-sead %%

```mermaid
flowchart TB
    root["<b>suppress-enemy-radar</b>"]:::compound
    m0["m0: standard SEAD<br/><i>pre: drone ready</i>"]:::method
    fly["fly-to-<br/>area"]:::primitive
    find["find-radar"]:::compound
    m1["m1: passive<br/>search<br/><i>pre: radar emitting</i>"]:::method
    listen1["listen-<br/>passively"]:::primitive
    m2["m2: decoy<br/>search<br/><i>pre: radar silent</i>"]:::method
    decoy["act-as-<br/>decoy"]:::primitive
    listen2["listen-<br/>passively"]:::primitive
    supp["suppress-<br/>radar"]:::primitive
    check["check-<br/>result"]:::primitive
    ret["return-to-<br/>base"]:::primitive

    root --- m0
    m0 --- fly
    m0 --- find
    m0 --- supp
    m0 --- check
    m0 --- ret
    find --- m1
    m1 --- listen1
    find --- m2
    m2 --- decoy
    m2 --- listen2

    linkStyle default stroke:#666,stroke-width:2px
    classDef compound fill:#e8edfb,stroke:#333,stroke-width:3px,color:#222
    classDef primitive fill:#ffffff,stroke:#333,color:#222
    classDef method fill:#fdf0e1,stroke:#333,stroke-dasharray:4 3,color:#222
```

```mermaid
flowchart TB
    c["compound task"]:::compound
    p["primitive task"]:::primitive
    m["method (with precondition)"]:::method

    classDef compound fill:#e8edfb,stroke:#333,stroke-width:3px,color:#222
    classDef primitive fill:#ffffff,stroke:#333,color:#222
    classDef method fill:#fdf0e1,stroke:#333,stroke-dasharray:4 3,color:#222
```

*Figure: HTN for a SEAD mission. The compound task* suppress-enemy-radar *is decomposed by method* m0 *into totally ordered subtasks (left to right). The compound task* find-radar *has two alternative methods; the planner selects the one whose precondition holds in the current state.*
