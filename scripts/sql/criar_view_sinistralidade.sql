-- View: sinistralidade anual por seguradora (prêmio ganho anual acima de R$ 5 milhões)
-- Regra: até 201311 usa sinistro_direto; de 201312 em diante, sinistro_ocorrido
-- (a SUSEP mudou o layout do arquivo em dez/2013)
-- Uso: SELECT * FROM bronze.vw_sinistralidade_anual WHERE ano = 2023 ORDER BY sinistralidade_pct DESC;

CREATE OR REPLACE VIEW bronze.vw_sinistralidade_anual AS
WITH sinistralidade_anual AS (
    SELECT
        c."Noenti" AS seguradora,
        s.damesano / 100 AS ano,
        SUM(
            CASE
                WHEN s.damesano <= 201311 THEN REPLACE(s.sinistro_direto, ',', '.')::numeric
                ELSE REPLACE(s.sinistro_ocorrido, ',', '.')::numeric
            END
        ) AS total_sinistros,
        SUM(REPLACE(s.premio_ganho, ',', '.')::numeric) AS total_premios
    FROM bronze.susep_seguros s
    JOIN bronze.susep_cias c ON s.coenti = c."Coenti"
    GROUP BY c."Noenti", s.damesano / 100
    HAVING SUM(REPLACE(s.premio_ganho, ',', '.')::numeric) > 5000000
)
SELECT
    seguradora,
    ano,
    ROUND(total_premios, 2) AS total_premios,
    ROUND(total_sinistros, 2) AS total_sinistros,
    ROUND(total_sinistros / NULLIF(total_premios, 0) * 100, 2) AS sinistralidade_pct,
    CASE
        WHEN ano <= 2012 THEN 'sinistro_direto'
        WHEN ano = 2013 THEN 'mista'
        ELSE 'sinistro_ocorrido'
    END AS regra_sinistro
FROM sinistralidade_anual;