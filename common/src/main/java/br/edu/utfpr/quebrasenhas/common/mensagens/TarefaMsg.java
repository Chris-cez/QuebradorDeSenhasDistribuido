package br.edu.utfpr.quebrasenhas.common.mensagens;

import br.edu.utfpr.quebrasenhas.common.Algoritmo;

/**
 * Mensagem publicada pelo coordenador no tópico {@code tarefas}: um lote de
 * índices que um worker deve testar.
 *
 * <pre>{@code
 * {"jobId": "7f3c...", "loteId": 42, "hash": "e10adc39...", "algoritmo": "MD5",
 *  "alfabeto": "abcdefghijklmnopqrstuvwxyz0123456789", "tamanho": 6,
 *  "inicio": 42000000, "fim": 43000000}
 * }</pre>
 */
public record TarefaMsg(
        String jobId,
        int loteId,
        String hash,
        Algoritmo algoritmo,
        String alfabeto,
        int tamanho,
        long inicio,
        long fim) {
}
