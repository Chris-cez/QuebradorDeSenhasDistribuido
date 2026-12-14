package br.edu.utfpr.quebrasenhas.common.rmi;

/** Lançada quando o cliente consulta ou cancela um {@code jobId} que o coordenador não conhece. */
public class JobNaoEncontradoException extends Exception {

    public JobNaoEncontradoException(String jobId) {
        super("job não encontrado: " + jobId);
    }
}
