package br.edu.utfpr.quebrasenhas.common.mensagens;

/**
 * Mensagem publicada por um worker no tópico {@code resultados}, depois de
 * testar um lote inteiro (ou de ser interrompido no meio dele).
 *
 * <pre>{@code
 * {"jobId": "7f3c...", "loteId": 42, "workerId": "w2", "status": "NAO_ENCONTRADA",
 *  "senha": null, "testadas": 1000000, "tempoMs": 812}
 * }</pre>
 */
public record ResultadoMsg(
        String jobId,
        int loteId,
        String workerId,
        StatusResultado status,
        String senha,
        long testadas,
        long tempoMs) {
}
