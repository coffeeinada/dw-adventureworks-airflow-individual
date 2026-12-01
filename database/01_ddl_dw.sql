

CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.etl_controle_carga (
    nome_pipeline VARCHAR(100) PRIMARY KEY,
    ultima_execucao_sucesso TIMESTAMP NOT NULL DEFAULT '1970-01-01 00:00:00',
    atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO dw.etl_controle_carga (nome_pipeline, ultima_execucao_sucesso)
VALUES ('adventureworks_compras_incremental', '1970-01-01 00:00:00')
ON CONFLICT (nome_pipeline) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_tempo (
    sk_tempo INT PRIMARY KEY,
    data_completa DATE NOT NULL UNIQUE,
    ano INT NOT NULL,
    mes INT NOT NULL,
    nome_mes VARCHAR(20) NOT NULL,
    trimestre INT NOT NULL,
    dia_mes INT NOT NULL,
    dia_semana INT NOT NULL,
    eh_fim_de_semana BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_fornecedor (
    sk_fornecedor SERIAL PRIMARY KEY,
    vendor_id_nk INT NOT NULL UNIQUE,
    nome_fornecedor VARCHAR(150) NOT NULL,
    classificacao_credito INT,
    status_ativo BOOLEAN,
    preferencial_flag BOOLEAN,
    data_atualizacao TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS dw.dim_produto (
    sk_produto SERIAL PRIMARY KEY,
    product_id_nk INT NOT NULL UNIQUE,
    nome_produto VARCHAR(150) NOT NULL,
    numero_produto VARCHAR(50),
    linha_produto VARCHAR(10),
    cor VARCHAR(30),
    custo_padrao NUMERIC(18,4) NOT NULL DEFAULT 0,
    preco_tabela NUMERIC(18,4) NOT NULL DEFAULT 0,
    data_atualizacao TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS dw.dim_metodo_envio (
    sk_metodo_envio SERIAL PRIMARY KEY,
    ship_method_id_nk INT NOT NULL UNIQUE,
    nome_metodo VARCHAR(100) NOT NULL,
    taxa_base NUMERIC(18,4) NOT NULL DEFAULT 0,
    taxa_por_peso NUMERIC(18,4) NOT NULL DEFAULT 0,
    data_atualizacao TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dw.fato_compras (
    sk_fato_compra BIGSERIAL PRIMARY KEY,
    sk_tempo_pedido INT NOT NULL REFERENCES dw.dim_tempo(sk_tempo),
    sk_fornecedor INT NOT NULL REFERENCES dw.dim_fornecedor(sk_fornecedor),
    sk_produto INT NOT NULL REFERENCES dw.dim_produto(sk_produto),
    sk_metodo_envio INT NOT NULL REFERENCES dw.dim_metodo_envio(sk_metodo_envio),
    purchase_order_id_dd INT NOT NULL,
    purchase_order_detail_dd INT NOT NULL,
    quantidade_pedida INT NOT NULL,
    preco_unitario NUMERIC(18,4) NOT NULL,
    valor_total_linha NUMERIC(18,4) NOT NULL,
    quantidade_recebida INT NOT NULL DEFAULT 0,
    quantidade_rejeitada INT NOT NULL DEFAULT 0,
    valor_rejeitado NUMERIC(18,4) NOT NULL DEFAULT 0,
    lead_time_dias INT,
    modified_date_src TIMESTAMP NOT NULL,
    data_carga_dw TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_fato_compras_linha UNIQUE (purchase_order_id_dd, purchase_order_detail_dd)
);

CREATE INDEX IF NOT EXISTS idx_fato_compras_tempo ON dw.fato_compras(sk_tempo_pedido);
CREATE INDEX IF NOT EXISTS idx_fato_compras_fornecedor ON dw.fato_compras(sk_fornecedor);
CREATE INDEX IF NOT EXISTS idx_fato_compras_produto ON dw.fato_compras(sk_produto);
CREATE INDEX IF NOT EXISTS idx_fato_compras_metodo_envio ON dw.fato_compras(sk_metodo_envio);
CREATE INDEX IF NOT EXISTS idx_fato_compras_mod_date ON dw.fato_compras(modified_date_src);
