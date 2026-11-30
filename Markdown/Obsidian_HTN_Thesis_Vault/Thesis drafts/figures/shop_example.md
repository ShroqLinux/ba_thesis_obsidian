%% Converted from tex/figures/shop_example.tex — label: fig:shop-example. Filled numbers give the order of primitive tasks in the plan. %%

```mermaid
flowchart TB
    T1["T₁"]:::compound
    m1["m₁<br/><i>pre: p₁</i>"]:::method
    t1["t₁<br/>❶"]:::primitive
    T2["T₂"]:::compound
    m2["m₂<br/><i>pre: p₂</i>"]:::notusedMethod
    t2["t₂"]:::notused
    m3["m₃<br/><i>pre: ¬p₂</i>"]:::method
    t3["t₃<br/>❷"]:::primitive
    t4["t₄<br/>❸"]:::primitive
    t5["t₅<br/>❹"]:::primitive

    T1 --- m1
    m1 --- t1
    m1 --- T2
    m1 --- t5
    T2 -.- m2
    m2 -.- t2
    T2 --- m3
    m3 --- t3
    m3 --- t4

    linkStyle default stroke:#2e7d32,stroke-width:3px
    linkStyle 4,5 stroke:#bbb,stroke-width:2px,stroke-dasharray:5 4
    classDef compound fill:#e8edfb,stroke:#333,stroke-width:3px,color:#222
    classDef primitive fill:#ffffff,stroke:#333,color:#222
    classDef method fill:#fdf0e1,stroke:#333,stroke-dasharray:4 3,color:#222
    classDef notused fill:#f7f7f7,stroke:#bbb,color:#999
    classDef notusedMethod fill:#f7f7f7,stroke:#bbb,stroke-dasharray:4 3,color:#999
```

Initial state $s_0 = \{p_1\}$ $\quad\Rightarrow\quad$ plan $\pi = \langle t_1, t_3, t_4, t_5 \rangle$

*Figure: Decomposition of the generic HTN by SHOP for the initial state $s_0 = \{p_1\}$. Highlighted edges show the chosen decomposition; method $m_2$ is not applicable because $p_2$ does not hold. Numbers give the order of the primitive tasks in the resulting plan.*
