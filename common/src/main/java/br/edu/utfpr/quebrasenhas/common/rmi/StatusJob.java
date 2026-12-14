package br.edu.utfpr.quebrasenhas.common.rmi;

import br.edu.utfpr.quebrasenhas.common.Estado;
import java.io.Serializable;

/**
 * Snapshot do estado de um job, devolvido por
 * {@link ServicoQuebra#consultarStatus(String)}. Precisa ser
 * {@link Serializable} porque viaja pela rede como retorno de uma chamada RMI.
 */
public record StatusJob(
        String jobId,
        Estado estado,
        long lotesConcluidos,
        long totalLotes,
        long tempoDecorridoMs,
        String senhaEncontrada) implements Serializable {
}
