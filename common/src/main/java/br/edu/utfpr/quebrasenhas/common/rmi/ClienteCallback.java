package br.edu.utfpr.quebrasenhas.common.rmi;

import java.rmi.Remote;
import java.rmi.RemoteException;

/**
 * Interface remota implementada pelo cliente e exportada para o coordenador
 * chamar de volta (callback RMI), para avisar sobre progresso e conclusão
 * de um job sem o cliente precisar ficar consultando {@code consultarStatus}
 * repetidamente.
 * <p>
 * O coordenador chama estes métodos a partir de um executor próprio, nunca
 * da thread que lê {@code resultados}: um cliente lento ou que caiu não pode
 * travar o processamento dos outros jobs.
 */
public interface ClienteCallback extends Remote {

    /** Chamado sempre que um lote a mais é concluído. */
    void progresso(String jobId, long lotesConcluidos, long totalLotes) throws RemoteException;

    /** Chamado uma única vez, quando algum worker encontra a senha. */
    void senhaEncontrada(String jobId, String senha, String workerId) throws RemoteException;

    /** Chamado uma única vez, quando todos os lotes terminam sem achar a senha. */
    void espacoEsgotado(String jobId) throws RemoteException;
}
