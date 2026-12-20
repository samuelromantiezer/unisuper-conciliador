'use strict';

// Carrega as configurações locais do arquivo .env (não versionado).
require('dotenv').config();

// ============================================================
// CONCILIADOR UNISUPER
// Servidor de comunicação: não contém regras de conciliação.
// As consultas SQL e regras de negócio ficam no fonte (frontend).
// ============================================================

const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');

const PORT = Number(process.env.PORT || 5000);
const HOST = process.env.HOST || '0.0.0.0';

const app = express();

app.use(cors());
app.use(express.json({ limit: '1mb' }));

// Conexão com o banco ERP (VR).
// Configure estas variáveis no ambiente do Windows:
// ERP_DB_HOST, ERP_DB_PORT, ERP_DB_NAME, ERP_DB_USER, ERP_DB_PASSWORD.
const pool = new Pool({
    host: process.env.ERP_DB_HOST,
    port: Number(process.env.ERP_DB_PORT || 8745),
    database: process.env.ERP_DB_NAME || 'vr',
    user: process.env.ERP_DB_USER,
    password: process.env.ERP_DB_PASSWORD,
    max: 5,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 10000,
    statement_timeout: 60000
});

pool.on('error', (erro) => {
    console.error('[ERP] Erro inesperado na conexão:', erro.message);
});

// Verifica se o servidor está ativo.
app.get('/health', (req, res) => {
    res.json({
        sucesso: true,
        servidor: 'conciliador-unisuper',
        status: 'online',
        porta: PORT
    });
});

// Ponte de comunicação com o ERP.
// O SQL é escrito no fonte do sistema e enviado para esta rota.
// Somente uma instrução de leitura (SELECT ou WITH ... SELECT) é aceita.
// A transação READ ONLY impede alterações no banco por esta conexão.
app.post('/api/erp/consultar', async (req, res) => {
    const { sql, parametros = [] } = req.body || {};

    if (typeof sql !== 'string' || !sql.trim()) {
        return res.status(400).json({
            sucesso: false,
            mensagem: 'Informe a consulta SQL.'
        });
    }

    if (!Array.isArray(parametros)) {
        return res.status(400).json({
            sucesso: false,
            mensagem: 'Os parâmetros devem ser enviados em uma lista.'
        });
    }

    const consulta = sql.trim().replace(/;\s*$/, '');

    // Bloqueia múltiplas instruções, comandos de escrita e execução
    // de comandos administrativos. A transação também é READ ONLY.
    const inicioValido = /^(SELECT|WITH)\b/i.test(consulta);
    const possuiMultiplasInstrucoes = consulta.includes(';');
    const comandoProibido = /\b(INSERT|UPDATE|DELETE|MERGE|UPSERT|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE|CALL|DO|COPY|VACUUM|ANALYZE|SET|RESET|PG_SLEEP|PG_READ_FILE|PG_WRITE_FILE)\b/i.test(consulta);

    if (!inicioValido || possuiMultiplasInstrucoes || comandoProibido) {
        return res.status(403).json({
            sucesso: false,
            mensagem: 'O servidor aceita somente uma consulta de leitura.'
        });
    }

    let conexao;

    try {
        conexao = await pool.connect();
        await conexao.query('BEGIN READ ONLY');
        const resultado = await conexao.query(consulta, parametros);
        await conexao.query('COMMIT');

        return res.json({
            sucesso: true,
            linhas: resultado.rows,
            quantidade: resultado.rowCount
        });
    } catch (erro) {
        if (conexao) {
            try { await conexao.query('ROLLBACK'); } catch (_) {}
        }

        // Registra o objeto completo: alguns erros de runtime podem não
        // preencher "message", embora tragam código, stack ou outras propriedades.
        const diagnostico = {
            tipo: erro && erro.name ? erro.name : typeof erro,
            mensagem: erro && erro.message ? erro.message : String(erro),
            codigo: erro && erro.code ? erro.code : null,
            detalhe: erro && erro.detail ? erro.detail : null,
            dica: erro && erro.hint ? erro.hint : null,
            stack: erro && erro.stack ? erro.stack : null
        };

        console.error('[ERP] Falha na consulta:', diagnostico);

        return res.status(500).json({
            sucesso: false,
            mensagem: 'Não foi possível consultar o banco ERP.',
            erro: process.env.NODE_ENV === 'development' ? diagnostico : undefined
        });
    } finally {
        if (conexao) conexao.release();
    }
});

// Inicialização.
const servidor = app.listen(PORT, HOST, () => {
    console.log('============================================================');
    console.log(' CONCILIADOR UNISUPER - SERVIDOR DE COMUNICAÇÃO');
    console.log('============================================================');
    console.log(`Endereço: http://${HOST}:${PORT}`);
    console.log(`Health:   http://localhost:${PORT}/health`);
    console.log('ERP:      ponte de consultas somente leitura');
    console.log('============================================================');
});

async function encerrarServidor() {
    console.log('\nEncerrando servidor...');
    servidor.close(async () => {
        try { await pool.end(); } catch (_) {}
        process.exit(0);
    });
}

process.on('SIGINT', encerrarServidor);
process.on('SIGTERM', encerrarServidor);
