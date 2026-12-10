-- =============================================================================
-- Calango Agro — Schema de Domínio e Auditoria (Banco: calango_agro)
-- =============================================================================

CREATE TABLE IF NOT EXISTS execucoes_coleta (
    coleta_run_id UUID PRIMARY KEY,
    data_referencia DATE NOT NULL,
    iniciado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finalizado_em TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL CHECK (status IN ('EM_ANDAMENTO', 'CONCLUIDA', 'FALHA')),
    total_municipios INTEGER NOT NULL CHECK (total_municipios >= 0),
    total_apolices INTEGER NOT NULL CHECK (total_apolices >= 0),
    total_ok INTEGER NOT NULL DEFAULT 0 CHECK (total_ok >= 0),
    total_suspeitos INTEGER NOT NULL DEFAULT 0 CHECK (total_suspeitos >= 0),
    total_falhas INTEGER NOT NULL DEFAULT 0 CHECK (total_falhas >= 0),
    taxa_falha NUMERIC(9, 6) NOT NULL DEFAULT 0 CHECK (taxa_falha >= 0 AND taxa_falha <= 1),
    carteira_sha256 CHAR(64) NOT NULL,
    origem_cenario VARCHAR(40) NOT NULL DEFAULT 'REAL',
    mensagem_erro TEXT
);

CREATE INDEX IF NOT EXISTS idx_execucoes_coleta_data_inicio
    ON execucoes_coleta (data_referencia, iniciado_em DESC);

-- Snapshot imutável da carteira utilizada em cada execução de coleta (consumido pelo Flow 02)
CREATE TABLE IF NOT EXISTS carteira_snapshots (
    id BIGSERIAL PRIMARY KEY,
    coleta_run_id UUID NOT NULL REFERENCES execucoes_coleta (coleta_run_id) ON DELETE RESTRICT,
    carteira_sha256 CHAR(64) NOT NULL,
    apolice VARCHAR(30) NOT NULL,
    municipio VARCHAR(120) NOT NULL,
    uf CHAR(2) NOT NULL,
    latitude NUMERIC(9, 6) NOT NULL,
    longitude NUMERIC(9, 6) NOT NULL,
    cultura VARCHAR(60) NOT NULL,
    limite_chuva_mm NUMERIC(12, 4) NOT NULL CHECK (limite_chuva_mm > 0),
    valor_segurado NUMERIC(14, 2) NOT NULL CHECK (valor_segurado > 0),
    fator NUMERIC(8, 6) NOT NULL CHECK (fator > 0 AND fator <= 1),
    capturado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_carteira_snapshot_run_apolice UNIQUE (coleta_run_id, apolice)
);

CREATE INDEX IF NOT EXISTS idx_carteira_snapshots_run_mun
    ON carteira_snapshots (coleta_run_id, municipio, uf);

-- Resultados climáticos por município e execução (precisão integral antes de arredondamentos)
CREATE TABLE IF NOT EXISTS coletas_municipios (
    id BIGSERIAL PRIMARY KEY,
    coleta_run_id UUID NOT NULL REFERENCES execucoes_coleta (coleta_run_id) ON DELETE RESTRICT,
    data_referencia DATE NOT NULL,
    municipio VARCHAR(120) NOT NULL,
    uf CHAR(2) NOT NULL,
    latitude NUMERIC(9, 6) NOT NULL,
    longitude NUMERIC(9, 6) NOT NULL,
    chuva_acumulada_30d_mm NUMERIC(12, 4),
    chuva_prevista_7d_mm NUMERIC(12, 4),
    temp_open_meteo_c NUMERIC(8, 4),
    temp_openweather_c NUMERIC(8, 4),
    diff_temp_c NUMERIC(8, 4),
    status_open_meteo VARCHAR(20) NOT NULL CHECK (status_open_meteo IN ('OK', 'FALHA')),
    status_openweather VARCHAR(20) NOT NULL CHECK (status_openweather IN ('OK', 'FALHA')),
    status_coleta VARCHAR(20) NOT NULL CHECK (status_coleta IN ('OK', 'SUSPEITO', 'FALHA')),
    motivo_status TEXT,
    data_inicio_acumulado DATE,
    data_fim_acumulado DATE,
    data_inicio_previsao DATE,
    data_fim_previsao DATE,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_coletas_municipios_run_mun UNIQUE (coleta_run_id, municipio, uf)
);

CREATE INDEX IF NOT EXISTS idx_coletas_municipios_data_mun
    ON coletas_municipios (data_referencia, municipio, uf);

-- Cabeçalho atômico e idempotente da execução de indenização por coleta_run_id
CREATE TABLE IF NOT EXISTS execucoes_indenizacao (
    coleta_run_id UUID PRIMARY KEY REFERENCES execucoes_coleta (coleta_run_id) ON DELETE RESTRICT,
    indenizacao_run_id UUID NOT NULL UNIQUE,
    data_referencia DATE NOT NULL,
    carteira_sha256 CHAR(64) NOT NULL,
    total_apolices INTEGER NOT NULL CHECK (total_apolices >= 0),
    total_indenizacoes INTEGER NOT NULL DEFAULT 0 CHECK (total_indenizacoes >= 0),
    total_alertas INTEGER NOT NULL DEFAULT 0 CHECK (total_alertas >= 0),
    total_conferencia_manual INTEGER NOT NULL DEFAULT 0 CHECK (total_conferencia_manual >= 0),
    total_normais INTEGER NOT NULL DEFAULT 0 CHECK (total_normais >= 0),
    valor_total_indenizacao NUMERIC(16, 2) NOT NULL DEFAULT 0.00 CHECK (valor_total_indenizacao >= 0),
    calculado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_execucoes_indenizacao_data
    ON execucoes_indenizacao (data_referencia, calculado_em DESC);

-- Decisões individuais por apólice e execução de coleta (persistidas atomicamente com o cabeçalho)
CREATE TABLE IF NOT EXISTS decisoes_indenizacao (
    id BIGSERIAL PRIMARY KEY,
    coleta_run_id UUID NOT NULL REFERENCES execucoes_indenizacao (coleta_run_id) ON DELETE RESTRICT,
    indenizacao_run_id UUID NOT NULL,
    data_referencia DATE NOT NULL,
    apolice VARCHAR(30) NOT NULL,
    municipio VARCHAR(120) NOT NULL,
    uf CHAR(2) NOT NULL,
    cultura VARCHAR(60) NOT NULL,
    limite_chuva_mm NUMERIC(12, 4) NOT NULL,
    valor_segurado NUMERIC(14, 2) NOT NULL,
    fator NUMERIC(8, 6) NOT NULL,
    chuva_acumulada_30d_mm NUMERIC(12, 4),
    chuva_prevista_7d_mm NUMERIC(12, 4),
    temp_open_meteo_c NUMERIC(8, 4),
    temp_openweather_c NUMERIC(8, 4),
    diff_temp_c NUMERIC(8, 4),
    status_coleta VARCHAR(20) NOT NULL CHECK (status_coleta IN ('OK', 'SUSPEITO', 'FALHA')),
    decisao VARCHAR(30) NOT NULL CHECK (decisao IN ('CONFERENCIA_MANUAL', 'INDENIZACAO', 'ALERTA', 'NORMAL')),
    valor_indenizacao NUMERIC(14, 2) NOT NULL DEFAULT 0.00 CHECK (valor_indenizacao >= 0),
    motivo TEXT NOT NULL,
    calculado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_decisoes_indenizacao_run_apolice UNIQUE (coleta_run_id, apolice)
);

CREATE INDEX IF NOT EXISTS idx_decisoes_indenizacao_data_decisao
    ON decisoes_indenizacao (data_referencia, decisao);

