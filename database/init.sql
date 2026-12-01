-- ========================================================
-- TABELA PEDIDOS VÁLIDOS
-- ========================================================

CREATE TABLE IF NOT EXISTS pedidos_validos (

    registro_id BIGSERIAL PRIMARY KEY,

    pedido_id BIGINT,
    produto_id INTEGER,
    produto varchar(100),
    quantidade INTEGER,
    valor_total DOUBLE PRECISION,
    data_pedido VARCHAR(50),
    
    motivos_invalidade TEXT,
    status VARCHAR(20),

    dt_processamento TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);


-- ========================================================
-- TABELA PEDIDOS INVÁLIDOS
-- ========================================================

CREATE TABLE IF NOT EXISTS pedidos_invalidos (

    registro_id BIGSERIAL PRIMARY KEY,

    pedido_id BIGINT,
    produto_id INTEGER,
    produto varchar(100),
    quantidade INTEGER,
    valor_total DOUBLE PRECISION,
    data_pedido VARCHAR(50),
    
    motivos_invalidade TEXT,
    status VARCHAR(20),

    dt_processamento TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)