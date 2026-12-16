# Sprint 7: Modelagem Dimensional (Gold) - achados e decisões (16/12/2026)

Status: planejamento. Nenhum código Gold escrito.

## Achados de dados
1. `coramo` nulo: 2 linhas zeradas (entidade 5321, 1995). Remoção segura.
2. Ramos legados: 59 códigos de 2 dígitos (1995-2000) ausentes de `susep_ramos`. Não são subtotais.
3. Quebra de layout em 201312: `sinistro_direto` passa a `sinistro_ocorrido`; `premio_direto` da Ses_seguros cai (138,7 bi em 2013 para 91,5 bi em 2014). `premio_ganho` é contínuo.
4. `SES_UF2.csv` (9.746.598 linhas, 2003-2026): bate com a Ses_seguros até 2012 e segue contínuo depois. Melhor fonte de prêmio/sinistro direto e de geografia.
5. Qualidade da UF2: grão único (empresa, mês, ramo, UF); 27 UFs + 103 linhas em minúsculas; 152 ramos, todos na dimensão; negativos (estornos) em 1,5% (prêmio) e 3,8% (sinistro) das linhas: manter.
6. `susep_cias` não tem UF; `Cogrupo` e `Nogrupo` vazios. UF de sede não representa o risco.
7. View `vw_sinistralidade_anual` (ocorrido/ganho) vale a partir de 2014; mostra 0% falso em 1995-2012.
8. Fraude: `Time` em segundos (0 a 172.792, ~48h): não liga à `dim_tempo` mensal.

## Decisões propostas (aguardam aprovação)
- Duas fatos: `fato_producao_uf` (UF2, 2003+) e `fato_contabil` (Ses_seguros, 1995+, regra por período).
- Regra de sinistro: até 201311 `sinistro_direto`; de 201312 `sinistro_ocorrido`.
- `dim_estado` da UF2; `dim_empresa` de `susep_cias`; `dim_produto` de `susep_ramos` + "ramo legado"; `dim_tempo` mensal 199501-202603.
- Fraude como mini-modelo separado.
- Pré-requisitos: Bronze/Silver da UF2; Silver de `cias` e `ramos`.
