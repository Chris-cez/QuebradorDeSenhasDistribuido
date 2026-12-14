package br.edu.utfpr.quebrasenhas.common.mensagens;

/**
 * Mensagem publicada pelo coordenador no tópico {@code controle}, lida por
 * todos os workers (cada um no seu próprio grupo de consumidores).
 *
 * <pre>{@code
 * {"tipo": "CANCELAR", "jobId": "7f3c..."}
 * }</pre>
 */
public record ControleMsg(TipoControle tipo, String jobId) {
}
