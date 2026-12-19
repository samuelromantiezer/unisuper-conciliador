// Consulta e processamento do Mapa Resumo.
// Este módulo recebe as conexões do servidor; não guarda credenciais.

const queryMapaResumo = [
  'WITH parametros AS (',
  '    SELECT CAST($1 AS DATE) AS data_inicio, CAST($2 AS DATE) AS data_final',
  '),',
  'resumo_mapas AS (',
  '    SELECT mr.id_loja, mr.data,',
  '           SUM(COALESCE(mr.gtfinal, 0) - COALESCE(mr.gtinicial, 0)',
  '               - COALESCE(mr.cancelamento, 0) - COALESCE(mr.desconto, 0)) AS valor_venda',
  '    FROM maparesumo mr',
  '    CROSS JOIN parametros p',
  '    WHERE mr.data >= p.data_inicio AND mr.data < p.data_final + INTERVAL ''1 day''',
  '    GROUP BY mr.id_loja, mr.data',
  '),',
  'resumo_caixa AS (',
  '    SELECT cx.id_loja, cx.data,',
  '           SUM(COALESCE(cx.vendabruta, 0) - COALESCE(cx.cancelamento, 0)',
  '               - COALESCE(cx.desconto, 0)) AS venda_liquida',
  '    FROM caixa cx',
  '    CROSS JOIN parametros p',
  '    WHERE cx.data >= p.data_inicio AND cx.data < p.data_final + INTERVAL ''1 day''',
  '    GROUP BY cx.id_loja, cx.data',
  ')',
  'SELECT COALESCE(m.id_loja, c.id_loja) AS id_loja,',
  '       COALESCE(m.data, c.data) AS data,',
  '       COALESCE(m.valor_venda, 0) AS valor_venda,',
  '       COALESCE(c.venda_liquida, 0) AS venda_liquida,',
  '       COALESCE(m.valor_venda, 0) - COALESCE(c.venda_liquida, 0) AS diferenca',
  'FROM resumo_mapas m',
  'FULL OUTER JOIN resumo_caixa c ON m.id_loja = c.id_loja AND m.data = c.data',
  'ORDER BY COALESCE(m.data, c.data), COALESCE(m.id_loja, c.id_loja);'
].join('\n');

async function executarMapaResumo({ pool, supabase, dataInicial, dataFinal }) {
  let client;
  try {
    console.log(`[MAPA RESUMO] Período: ${dataInicial} até ${dataFinal}`);
    client = await pool.connect();
    const resultado = await client.query(queryMapaResumo, [dataInicial, dataFinal]);

    // Mantém a mesma política de gravação que já existia no servidor.
    // Atenção: os registros do período são substituídos antes da nova gravação.
    const { error: deleteError } = await supabase
      .from('relatorio_mapa_resumo')
      .delete()
      .gte('data', dataInicial)
      .lte('data', dataFinal);
    if (deleteError) throw new Error(`Erro ao limpar relatorio_mapa_resumo no período: ${deleteError.message}`);

    if (resultado.rows.length > 0) {
      const { error: insertError } = await supabase
        .from('relatorio_mapa_resumo')
        .insert(resultado.rows);
      if (insertError) throw new Error(`Erro ao inserir relatorio_mapa_resumo: ${insertError.message}`);
    }

    console.log(`[MAPA RESUMO] ${resultado.rows.length} registro(s) processado(s).`);
    return { sucesso: true, total: resultado.rows.length, dados: resultado.rows, dataInicial, dataFinal, erro: null };
  } finally {
    if (client) client.release();
  }
}

module.exports = { executarMapaResumo };
