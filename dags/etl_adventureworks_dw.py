from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

DAG_ID = "adventureworks_dw_incremental_etl"
PIPELINE_NAME = "adventureworks_compras_incremental"
CONN_ID = "postgres_dw"


def get_watermark(hook: PostgresHook) -> datetime:
    """Consulta a data da última carga bem-sucedida na tabela de controle."""
    sql = """
        SELECT ultima_execucao_sucesso
        FROM dw.etl_controle_carga
        WHERE nome_pipeline = %s;
    """
    row = hook.get_first(sql, parameters=(PIPELINE_NAME,))
    return row[0] if row and row[0] else datetime(1970, 1, 1)


def carregar_dimensoes(**context):
    """Extrai registros novos/modificados das tabelas OLTP e realiza upsert nas dimensões."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    watermark = get_watermark(hook)

    sql_tempo = """
        INSERT INTO dw.dim_tempo (
            sk_tempo, data_completa, ano, mes, nome_mes,
            trimestre, dia_mes, dia_semana, eh_fim_de_semana
        )
        SELECT DISTINCT
            TO_CHAR(d::date, 'YYYYMMDD')::int AS sk_tempo,
            d::date AS data_completa,
            EXTRACT(YEAR FROM d)::int AS ano,
            EXTRACT(MONTH FROM d)::int AS mes,
            TO_CHAR(d, 'TMMonth') AS nome_mes,
            EXTRACT(QUARTER FROM d)::int AS trimestre,
            EXTRACT(DAY FROM d)::int AS dia_mes,
            EXTRACT(ISODOW FROM d)::int AS dia_semana,
            EXTRACT(ISODOW FROM d)::int IN (6, 7) AS eh_fim_de_semana
        FROM (
            SELECT orderdate AS d FROM purchasing.purchaseorderheader WHERE modifieddate >= %s
            UNION
            SELECT shipdate AS d FROM purchasing.purchaseorderheader WHERE shipdate IS NOT NULL AND modifieddate >= %s
        ) datas
        ON CONFLICT (data_completa) DO NOTHING;
    """

    sql_fornecedor = """
        INSERT INTO dw.dim_fornecedor (
            vendor_id_nk, nome_fornecedor, classificacao_credito,
            status_ativo, preferencial_flag, data_atualizacao
        )
        SELECT
            v.businessentityid,
            v.name,
            v.creditrating,
            v.activeflag,
            v.preferredvendorstatus,
            CURRENT_TIMESTAMP
        FROM purchasing.vendor v
        WHERE v.modifieddate >= %s
        ON CONFLICT (vendor_id_nk) DO UPDATE SET
            nome_fornecedor = EXCLUDED.nome_fornecedor,
            classificacao_credito = EXCLUDED.classificacao_credito,
            status_ativo = EXCLUDED.status_ativo,
            preferencial_flag = EXCLUDED.preferencial_flag,
            data_atualizacao = CURRENT_TIMESTAMP;
    """

    sql_produto = """
        INSERT INTO dw.dim_produto (
            product_id_nk, nome_produto, numero_produto, linha_produto,
            cor, custo_padrao, preco_tabela, data_atualizacao
        )
        SELECT
            p.productid,
            p.name,
            p.productnumber,
            p.productline,
            p.color,
            COALESCE(p.standardcost, 0),
            COALESCE(p.listprice, 0),
            CURRENT_TIMESTAMP
        FROM production.product p
        WHERE p.modifieddate >= %s
        ON CONFLICT (product_id_nk) DO UPDATE SET
            nome_produto = EXCLUDED.nome_produto,
            numero_produto = EXCLUDED.numero_produto,
            linha_produto = EXCLUDED.linha_produto,
            cor = EXCLUDED.cor,
            custo_padrao = EXCLUDED.custo_padrao,
            preco_tabela = EXCLUDED.preco_tabela,
            data_atualizacao = CURRENT_TIMESTAMP;
    """

    sql_envio = """
        INSERT INTO dw.dim_metodo_envio (
            ship_method_id_nk, nome_metodo, taxa_base, taxa_por_peso, data_atualizacao
        )
        SELECT
            sm.shipmethodid,
            sm.name,
            COALESCE(sm.shipbase, 0),
            COALESCE(sm.shiprate, 0),
            CURRENT_TIMESTAMP
        FROM purchasing.shipmethod sm
        WHERE sm.modifieddate >= %s
        ON CONFLICT (ship_method_id_nk) DO UPDATE SET
            nome_metodo = EXCLUDED.nome_metodo,
            taxa_base = EXCLUDED.taxa_base,
            taxa_por_peso = EXCLUDED.taxa_por_peso,
            data_atualizacao = CURRENT_TIMESTAMP;
    """

    conn = hook.get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql_tempo, (watermark, watermark))
            cur.execute(sql_fornecedor, (watermark,))
            cur.execute(sql_produto, (watermark,))
            cur.execute(sql_envio, (watermark,))


def carregar_fato_compras(**context):
    """Realiza a carga incremental na tabela fato resolvendo as surrogate keys."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    watermark = get_watermark(hook)

    sql_fato = """
        INSERT INTO dw.fato_compras (
            sk_tempo_pedido, sk_fornecedor, sk_produto, sk_metodo_envio,
            purchase_order_id_dd, purchase_order_detail_dd,
            quantidade_pedida, preco_unitario, valor_total_linha,
            quantidade_recebida, quantidade_rejeitada, valor_rejeitado,
            lead_time_dias, modified_date_src, data_carga_dw
        )
        SELECT
            dt.sk_tempo,
            df.sk_fornecedor,
            dp.sk_produto,
            dm.sk_metodo_envio,
            poh.purchaseorderid,
            pod.purchaseorderdetailid,
            pod.orderqty,
            pod.unitprice,
            COALESCE(pod.linetotal, pod.orderqty * pod.unitprice),
            COALESCE(pod.receivedqty, 0),
            COALESCE(pod.rejectedqty, 0),
            COALESCE(pod.rejectedqty, 0) * pod.unitprice,
            CASE
                WHEN poh.shipdate IS NOT NULL THEN (poh.shipdate::date - poh.orderdate::date)
                ELSE NULL
            END,
            GREATEST(poh.modifieddate, pod.modifieddate),
            CURRENT_TIMESTAMP
        FROM purchasing.purchaseorderdetail pod
        JOIN purchasing.purchaseorderheader poh
            ON pod.purchaseorderid = poh.purchaseorderid
        JOIN dw.dim_tempo dt
            ON dt.data_completa = poh.orderdate::date
        JOIN dw.dim_fornecedor df
            ON df.vendor_id_nk = poh.vendorid
        JOIN dw.dim_produto dp
            ON dp.product_id_nk = pod.productid
        JOIN dw.dim_metodo_envio dm
            ON dm.ship_method_id_nk = poh.shipmethodid
        WHERE GREATEST(poh.modifieddate, pod.modifieddate) >= %s
        ON CONFLICT (purchase_order_id_dd, purchase_order_detail_dd) DO UPDATE SET
            sk_tempo_pedido = EXCLUDED.sk_tempo_pedido,
            sk_fornecedor = EXCLUDED.sk_fornecedor,
            sk_produto = EXCLUDED.sk_produto,
            sk_metodo_envio = EXCLUDED.sk_metodo_envio,
            quantidade_pedida = EXCLUDED.quantidade_pedida,
            preco_unitario = EXCLUDED.preco_unitario,
            valor_total_linha = EXCLUDED.valor_total_linha,
            quantidade_recebida = EXCLUDED.quantidade_recebida,
            quantidade_rejeitada = EXCLUDED.quantidade_rejeitada,
            valor_rejeitado = EXCLUDED.valor_rejeitado,
            lead_time_dias = EXCLUDED.lead_time_dias,
            modified_date_src = EXCLUDED.modified_date_src,
            data_carga_dw = CURRENT_TIMESTAMP;
    """

    conn = hook.get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql_fato, (watermark,))


def atualizar_watermark(**context):
    """Atualiza o marco temporal na tabela de controle após a carga bem-sucedida da fato."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    sql = """
        UPDATE dw.etl_controle_carga
        SET
            ultima_execucao_sucesso = COALESCE(
                (SELECT MAX(modified_date_src) FROM dw.fato_compras),
                CURRENT_TIMESTAMP
            ),
            atualizado_em = CURRENT_TIMESTAMP
        WHERE nome_pipeline = %s;
    """
    hook.run(sql, parameters=(PIPELINE_NAME,))


default_args = {
    "owner": "debora_lacerda",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Pipeline ETL incremental do AdventureWorks (Compras) para Data Warehouse em Star Schema",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["adventureworks", "data-warehouse", "star-schema", "etl-incremental"],
) as dag:

    t_dimensoes = PythonOperator(
        task_id="carregar_dimensoes_incrementais",
        python_callable=carregar_dimensoes,
    )

    t_fato = PythonOperator(
        task_id="carregar_fato_compras_incremental",
        python_callable=carregar_fato_compras,
    )

    t_watermark = PythonOperator(
        task_id="atualizar_watermark_incremental",
        python_callable=atualizar_watermark,
    )


    t_dimensoes >> t_fato >> t_watermark
