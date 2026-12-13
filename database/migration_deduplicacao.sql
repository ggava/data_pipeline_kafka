-- 1. ADICIONANDO METADADOS KAFKA A TABELA DE PEDIDOS VALIDOS

ALTER TABLE pedidos_validos
    ADD COLUMN IF NOT EXISTS kafka_topic TEXT,
    ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT;



-- 2. ADICIONANDO METADADOS KAFKA A TABELA DE PEDIDOS INVALIDOS

ALTER TABLE pedidos_invalidos
    ADD COLUMN IF NOT EXISTS kafka_topic TEXT,
    ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT;

-- 3. CRIANDO INDICE UNICO PARA PEDIDOS VALIDOS

CREATE UNIQUE INDEX IF NOT EXISTS
    uq_pedidos_validos_kafka_position
ON pedidos_validos (
    kafka_topic,
    kafka_partition,
    kafka_offset
);

-- 4. CRIANDO INDICE UNICO PARA PEDIDOS INVALIDOS

CREATE UNIQUE INDEX IF NOT EXISTS
    uq_pedidos_invalidos_kafka_position
ON pedidos_invalidos (
    kafka_topic,
    kafka_partition,
    kafka_offset
);

-- 5. CRIANDO TABELA TEMPORARIA DE PROCESSAMENTO

CREATE TABLE IF NOT EXISTS pedidos_stage (

    stage_id BIGSERIAL PRIMARY KEY,

    batch_id BIGINT NOT NULL,

    pedido_id BIGINT,
    produto_id INTEGER,
    produto VARCHAR(100),
    quantidade INTEGER,
    valor_total DOUBLE PRECISION,
    data_pedido VARCHAR(50),

    motivos_invalidade TEXT,
    status VARCHAR(20),

    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,

    dt_processamento TIMESTAMP DEFAULT CURRENT_TIMESTAMP 
);

-- 6. INDICE PARA LOCALIZAR OS MICRO BATCHES
CREATE INDEX IF NOT EXISTS 
    idx_pedidos_stage_batch_id
ON pedidos_stage (batch_id);