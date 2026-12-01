
SELECT 
    COALESCE(SUM(valor_total_linha), 0) AS kpi_01_valor_total_comprado
FROM dw.fato_compras;


SELECT 
    COALESCE(SUM(quantidade_pedida), 0) AS kpi_02_quantidade_itens_pedidos
FROM dw.fato_compras;


SELECT
    CASE
        WHEN COUNT(DISTINCT purchase_order_id_dd) = 0 THEN 0
        ELSE ROUND(SUM(valor_total_linha) / COUNT(DISTINCT purchase_order_id_dd), 2)
    END AS kpi_03_ticket_medio_ordem
FROM dw.fato_compras;

SELECT
    CASE
        WHEN SUM(quantidade_pedida) = 0 THEN 0
        ELSE ROUND((SUM(quantidade_rejeitada)::NUMERIC / SUM(quantidade_pedida)) * 100, 2)
    END AS kpi_04_taxa_rejeicao_pct
FROM dw.fato_compras;


SELECT 
    COALESCE(SUM(valor_rejeitado), 0) AS kpi_05_valor_rejeitado
FROM dw.fato_compras;


SELECT 
    ROUND(AVG(lead_time_dias)::NUMERIC, 2) AS kpi_06_lead_time_medio_dias
FROM dw.fato_compras
WHERE lead_time_dias IS NOT NULL;

SELECT
    ROUND(
        (SUM(CASE WHEN f.preferencial_flag THEN fc.valor_total_linha ELSE 0 END)
         / NULLIF(SUM(fc.valor_total_linha), 0)) * 100, 2
    ) AS kpi_07_participacao_preferenciais_pct
FROM dw.fato_compras fc
JOIN dw.dim_fornecedor f ON fc.sk_fornecedor = f.sk_fornecedor;

SELECT
    f.nome_fornecedor,
    SUM(fc.valor_total_linha) AS valor_comprado,
    COUNT(DISTINCT fc.purchase_order_id_dd) AS qtd_ordens
FROM dw.fato_compras fc
JOIN dw.dim_fornecedor f ON fc.sk_fornecedor = f.sk_fornecedor
GROUP BY f.nome_fornecedor
ORDER BY valor_comprado DESC
LIMIT 10;


SELECT
    COALESCE(p.linha_produto, 'Sem Linha') AS linha_produto,
    SUM(fc.valor_total_linha) AS valor_comprado,
    SUM(fc.quantidade_pedida) AS quantidade_pedida
FROM dw.fato_compras fc
JOIN dw.dim_produto p ON fc.sk_produto = p.sk_produto
GROUP BY COALESCE(p.linha_produto, 'Sem Linha')
ORDER BY valor_comprado DESC;


SELECT
    m.nome_metodo,
    SUM(fc.valor_total_linha) AS valor_comprado,
    ROUND(AVG(fc.lead_time_dias)::NUMERIC, 2) AS lead_time_medio_dias,
    ROUND((SUM(fc.quantidade_rejeitada)::NUMERIC / NULLIF(SUM(fc.quantidade_pedida), 0)) * 100, 2) AS taxa_rejeicao_pct
FROM dw.fato_compras fc
JOIN dw.dim_metodo_envio m ON fc.sk_metodo_envio = m.sk_metodo_envio
GROUP BY m.nome_metodo
ORDER BY valor_comprado DESC;
