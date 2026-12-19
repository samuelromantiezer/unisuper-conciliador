const express = require('express');
const cors = require('cors');
const http = require('http');
const crypto = require('crypto');
const { spawn } = require('child_process');
const { Pool } = require('pg');
const { createClient } = require('@supabase/supabase-js');
const ws = require('ws');

// ============================================================
// CONFIGURAÇÃO CENTRAL DO SERVIDOR
// Altere SOMENTE esta constante se futuramente precisar mudar
// a porta de todo o sistema.
// ============================================================
const PORT = 5000;

const app = express();
app.use(cors());
app.use(express.json());

// ============================================================
// SUPABASE
// ============================================================
const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_KEY;
if (!supabaseUrl || !supabaseKey) {
    throw new Error('Configure as variáveis de ambiente SUPABASE_URL e SUPABASE_KEY.');
}
const supabase = createClient(supabaseUrl, supabaseKey, {
    realtime: {
        transport: ws
    }
});

// ============================================================
// POSTGRESQL / ERP VR
// ============================================================
const pool = new Pool({
    host: process.env.ERP_DB_HOST,
    port: Number(process.env.ERP_DB_PORT || 8745),
    database: process.env.ERP_DB_NAME || 'vr',
    user: process.env.ERP_DB_USER,
    password: process.env.ERP_DB_PASSWORD,
    max: 5,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 10000
});

// ============================================================
// CONCILIAÇÕES — FUNÇÕES EM RECONSTRUÇÃO
// As rotas e consultas antigas foram desativadas. A estrutura visual
// permanece no frontend. Nenhuma tabela ou histórico foi apagado.
// ============================================================

// ============================================================
// MÓDULO: POWERSHELL EMBUTIDO
// ============================================================
const POWERSHELL_EXE = 'C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe';
const POWERSHELL_DIR = '\\\\10.0.0.33\\arquivos\\Financeiro\\Conciliações Contabilidade\\Conciliador Unisuper';

function encodeWebSocketText(text) {
    const payload = Buffer.from(String(text), 'utf8');
    const length = payload.length;

    if (length < 126) {
        return Buffer.concat([Buffer.from([0x81, length]), payload]);
    }

    if (length < 65536) {
        const header = Buffer.alloc(4);
        header[0] = 0x81;
        header[1] = 126;
        header.writeUInt16BE(length, 2);
        return Buffer.concat([header, payload]);
    }

    const header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(length), 2);
    return Buffer.concat([header, payload]);
}

function decodeWebSocketFrames(buffer) {
    const mensagens = [];
    let offset = 0;

    while (buffer.length - offset >= 2) {
        const byte1 = buffer[offset];
        const byte2 = buffer[offset + 1];

        const fin = (byte1 & 0x80) !== 0;
        const opcode = byte1 & 0x0f;
        const masked = (byte2 & 0x80) !== 0;
        let length = byte2 & 0x7f;
        let headerLength = 2;

        if (!fin) break;

        if (length === 126) {
            if (buffer.length - offset < 4) break;
            length = buffer.readUInt16BE(offset + 2);
            headerLength = 4;
        } else if (length === 127) {
            if (buffer.length - offset < 10) break;
            const bigLength = buffer.readBigUInt64BE(offset + 2);
            if (bigLength > BigInt(Number.MAX_SAFE_INTEGER)) break;
            length = Number(bigLength);
            headerLength = 10;
        }

        if (!masked) break;

        const total = headerLength + 4 + length;
        if (buffer.length - offset < total) break;

        const maskStart = offset + headerLength;
        const payloadStart = maskStart + 4;
        const mask = buffer.subarray(maskStart, maskStart + 4);
        const payload = Buffer.alloc(length);

        for (let i = 0; i < length; i++) {
            payload[i] = buffer[payloadStart + i] ^ mask[i % 4];
        }

        mensagens.push({ opcode, payload });
        offset += total;
    }

    return {
        mensagens,
        restante: buffer.subarray(offset)
    };
}

function enviarWebSocketClose(socket) {
    try {
        socket.write(Buffer.from([0x88, 0x00]));
    } catch (_) {}
}

const httpServer = http.createServer(app);

httpServer.on('upgrade', (request, socket) => {
    if (request.url !== '/terminal') {
        socket.destroy();
        return;
    }

    const key = request.headers['sec-websocket-key'];

    if (!key) {
        socket.destroy();
        return;
    }

    const accept = crypto
        .createHash('sha1')
        .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
        .digest('base64');

    socket.write(
        'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n` +
        '\r\n'
    );

    console.log('[POWERSHELL] Terminal WebSocket conectado.');

    const ps = spawn(POWERSHELL_EXE, [
        '-NoLogo',
        '-NoProfile',
        '-NoExit',
        '-ExecutionPolicy', 'Bypass',
        '-Command',
        `Set-Location -LiteralPath '${POWERSHELL_DIR.replace(/'/g, "''")}'`
    ], {
        windowsHide: true,
        cwd: POWERSHELL_DIR,
        stdio: ['pipe', 'pipe', 'pipe']
    });

    let frameBuffer = Buffer.alloc(0);

    const enviarSaida = (dados) => {
        if (!socket.destroyed) {
            socket.write(encodeWebSocketText(dados.toString('utf8')));
        }
    };

    ps.stdout.on('data', enviarSaida);
    ps.stderr.on('data', enviarSaida);

    ps.on('error', (erro) => {
        enviarSaida(`\r\n[ERRO AO INICIAR POWERSHELL] ${erro.message}\r\n`);
        enviarWebSocketClose(socket);
        socket.end();
    });

    ps.on('close', (codigo) => {
        enviarSaida(`\r\n[PowerShell encerrado. Código: ${codigo}]\r\n`);
        if (!socket.destroyed) {
            enviarWebSocketClose(socket);
            socket.end();
        }
    });

    socket.on('data', (chunk) => {
        frameBuffer = Buffer.concat([frameBuffer, chunk]);

        const resultado = decodeWebSocketFrames(frameBuffer);
        frameBuffer = resultado.restante;

        for (const mensagem of resultado.mensagens) {
            if (mensagem.opcode === 0x8) {
                try { ps.kill(); } catch (_) {}
                enviarWebSocketClose(socket);
                socket.end();
                return;
            }

            if (mensagem.opcode === 0x9) {
                if (!socket.destroyed) socket.write(Buffer.concat([Buffer.from([0x8A, mensagem.payload.length]), mensagem.payload]));
                continue;
            }

            if (mensagem.opcode === 0x1) {
                if (!ps.stdin.destroyed) {
                    ps.stdin.write(mensagem.payload.toString('utf8'));
                }
            }
        }
    });

    socket.on('close', () => {
        try { ps.kill(); } catch (_) {}
        console.log('[POWERSHELL] Terminal desconectado.');
    });

    socket.on('error', () => {
        try { ps.kill(); } catch (_) {}
    });
});

// ============================================================
// SAÚDE DO SERVIDOR
// ============================================================
app.get('/health', (req, res) => {
    res.json({
        sucesso: true,
        servidor: 'conciliador_unificado',
        status: 'online',
        porta: PORT,
        modulos: {
            conciliador_fornecedores: true,
            conciliacao_fiscal_contabil: true,
            mapa_resumo: true,
            powershell_embutido: true
        }
    });
});

// ============================================================
// INICIALIZAÇÃO ÚNICA
// ============================================================
httpServer.listen(PORT, () => {
    console.log('');
    console.log('============================================================');
    console.log('        CONCILIADOR CONTÁBIL - SERVIDOR UNIFICADO');
    console.log('============================================================');
    console.log(`Servidor: http://localhost:${PORT}`);
    console.log(`Health:   http://localhost:${PORT}/health`);
    console.log('');
    console.log('Módulos disponíveis no mesmo processo:');
    console.log('  - Conciliador / Fornecedores');
    console.log('  - Conciliação Fiscal (contábil)');
    console.log('  - Mapa Resumo');
    console.log('  - PowerShell embutido');
    console.log('');
    console.log('Porta central: 5000');
    console.log('============================================================');
});

async function encerrarServidor() {
    console.log('\nEncerrando servidor...');

    httpServer.close(async () => {
        try {
            await pool.end();
        } catch (_) {}

        console.log('Servidor encerrado.');
        process.exit(0);
    });
}

process.on('SIGINT', encerrarServidor);
process.on('SIGTERM', encerrarServidor);