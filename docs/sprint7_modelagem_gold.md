# Sprint 7: Modelagem Dimensional (Gold) - achados e decisões (16/12/2026)

Status: concluída em 29/12/2026. Camada Gold construída e validada.

## Achados de dados
1. `coramo` nulo: 2 linhas zeradas (entidade 5321, 1995). Remoção segura.
2. Ramos legados: 59 códigos de 2 dígitos (1995-2000) ausentes de `susep_ramos`. Não são subtotais.
3. Quebra de layout em 201312: `sinistro_direto` passa a `sinistro_ocorrido`; `premio_direto` da Ses_seguros cai (138,7 bi em 2013 para 91,5 bi em 2014). `premio_ganho` é contínuo.
4. `SES_UF2.csv` (9.746.598 linhas, 2003-2026): bate com a Ses_seguros até 2012 e segue contínuo depois. Melhor fonte de prêmio/sinistro direto e de geografia.
5. Qualidade da UF2: grão único (empresa, mês, ramo, UF); 27 UFs + 103 linhas em minúsculas; 152 ramos, todos na dimensão; negativos (estornos) em 1,5% (prêmio) e 3,8% (sinistro) das linhas: manter.
6. `susep_cias` não tem UF; `Cogrupo` e `Nogrupo` vazios. UF de sede não representa o risco.
7. View `vw_sinistralidade_anual` (ocorrido/ganho) vale a partir de 2014; mostra 0% falso em 1995-2012.
8. Fraude: `Time` em segundos (0 a 172.792, ~48h): não liga à `dim_tempo` mensal.

## Decisões (aprovadas em 17/12/2026)
- Duas fatos: `fato_producao_uf` (UF2, 2003+) e `fato_contabil` (Ses_seguros, 1995+, regra por período).
- Regra de sinistro: até 201311 `sinistro_direto`; de 201312 `sinistro_ocorrido`.
- `dim_estado` da UF2; `dim_empresa` de `susep_cias`; `dim_produto` de `susep_ramos` + "ramo legado"; `dim_tempo` mensal 199501-202603.
- Fraude como mini-modelo separado.
- Pré-requisitos: Bronze/Silver da UF2; Silver de `cias` e `ramos`.

## Resultado da implementação (22/12/2026)

### Camada Gold
| Tabela | Grão | Registros |
|---|---|---|
| dim_tempo | mês (sk = AAAAMM, 199501 a 202603) | 375 |
| dim_empresa | empresa | 760 |
| dim_produto | ramo (161 oficiais + 59 legados) | 220 |
| dim_estado | UF | 27 |
| dim_janela_hora | hora desde o início da captura | 48 |
| fato_contabil | mês x empresa x grupo x ramo | 1.784.836 |
| fato_producao_uf | mês x empresa x ramo x UF (particionada por ano) | 9.746.598 |
| fato_transacoes_fraude | transação | 283.726 |

### Validações (relendo o que foi gravado)
Contagem igual à Silver, 0 chaves nulas, grão único, 0 chaves órfãs nas dimensões e somas das medidas iguais às da Silver. A única diferença é R$ 0,03 em R$ 4 trilhões no premio_dir, que é arredondamento de ponto flutuante.

### Regra de sinistro
A coluna `sinistro_apurado` usa `sinistro_direto` até 201311 e `sinistro_ocorrido` de 201312 em diante. A coluna `regra_sinistro` registra qual foi usada. A sinistralidade (sinistro_apurado / premio_ganho) fica contínua na virada do layout: 2010 50,9% | 2011 48,2% | 2012 50,5% | 2013 48,2% | 2014 50,3% | 2015 51,5% | 2016 49,1%.

### Decisões e desvios do roadmap
- Prêmio e sinistro ficam na mesma fato, no lugar de `fato_premios` e `fato_sinistros` separadas, porque vêm no mesmo arquivo e no mesmo grão. Se precisar dos nomes originais, dá para expor views no Postgres (Sprint 12).
- Os 59 ramos legados (códigos de 2 dígitos, 1995 a 2000) entram em `dim_produto` com `legado = true`.
- A geografia vem de SES_UF2 e é tratada como UF do negócio. A pasta de documentação da SUSEP veio vazia, então isso é uma suposição.
- `Time` na fraude é segundos desde a primeira transação, não horário do relógio. Por isso a dimensão é "hora desde o início da captura" (0 a 47).
- Negativos (estornos) foram mantidos.

### Pendências conhecidas
- Diferença de 7 a 9% no sinistro entre UF2 e Ses_seguros em 2009 a 2013, sem explicação.
- (Resolvido em 29/12/2026) View `bronze.vw_sinistralidade_anual` corrigida com a regra por período; ver seção abaixo.
- Decidir se a Gold será carregada no PostgreSQL para o dashboard da Sprint 12.
## Correção da view de sinistralidade (29/12/2026)
- Problema: a view usava só `sinistro_ocorrido`, preenchido a partir de 201312. Resultado: 0% de 1995 a 2012 e 4,8% em 2013 (1 mês de sinistro sobre 12 de prêmio).
- Correção: `sinistro_direto` até 201311 e `sinistro_ocorrido` de 201312 em diante, com a regra aplicada mês a mês, dentro da soma.
- Validação: 2013 passou de 4,8% para 48,1% (Gold: 48,2%); 2014 a 2016 não mudaram.
- A view só inclui seguradoras com prêmio ganho anual acima de R$ 5 milhões, o que explica a pequena diferença para a Gold.
