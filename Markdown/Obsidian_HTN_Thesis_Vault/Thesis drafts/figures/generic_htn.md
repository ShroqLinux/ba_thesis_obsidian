%% Converted from tex/figures/generic_htn.tex — label: fig:generic-htn %%

```mermaid
flowchart TB
    T1["T₁"]:::compound
    m1["m₁<br/><i>pre: p₁</i>"]:::method
    t1["t₁"]:::primitive
    T2["T₂"]:::compound
    m2["m₂<br/><i>pre: p₂</i>"]:::method
    t2["t₂"]:::primitive
    m3["m₃<br/><i>pre: ¬p₂</i>"]:::method
    t3["t₃"]:::primitive
    t4["t₄"]:::primitive
    t5["t₅"]:::primitive

    T1 --- m1
    m1 --- t1
    m1 --- T2
    m1 --- t5
    T2 --- m2
    m2 --- t2
    T2 --- m3
    m3 --- t3
    m3 --- t4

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

*Figure: Generic hierarchical task network.*
