package br.edu.utfpr.quebrasenhas.common.rmi;

import br.edu.utfpr.quebrasenhas.common.Algoritmo;
import java.rmi.Remote;
import java.rmi.RemoteException;

/**
 * Interface remota exposta pelo coordenador. O cliente usa esta interface
 * para submeter um job de quebra de senha, acompanhar seu progresso e, se
 * quiser, cancelá-lo.
 * <p>
 * Esta é a metade RMI do protocolo descrito em {@code docs/protocolo.md};
 * a outra metade (tópicos Kafka entre coordenador e workers) não aparece
 * aqui porque o cliente nunca fala diretamente com os workers.
 */
public interface ServicoQuebra extends Remote {

    /** Nome usado para registrar e procurar este serviço no RMI registry. */
    String NOME_SERVICO = "ServicoQuebra";

    /**
     * Submete um novo job de quebra de senha.
     *
     * @param hash     hash alvo, em hexadecimal
     * @param alg      algoritmo usado para gerar o hash
     * @param alfabeto caracteres possíveis da senha, na ordem usada para gerar os lotes
     * @param tamMin   tamanho mínimo de senha a tentar
     * @param tamMax   tamanho máximo de senha a tentar
     * @return o {@code jobId} (UUID) gerado para este job
     */
    String submeterJob(String hash, Algoritmo alg, String alfabeto, int tamMin, int tamMax) throws RemoteException;

    /** Consulta o estado atual de um job. */
    StatusJob consultarStatus(String jobId) throws RemoteException, JobNaoEncontradoException;

    /**
     * Registra um callback para receber atualizações de progresso deste job.
     * Pode ser chamado a qualquer momento depois de {@link #submeterJob}.
     */
    void registrarCallback(String jobId, ClienteCallback cb) throws RemoteException, JobNaoEncontradoException;

    /** Cancela um job em andamento, parando todos os workers que trabalham nele. */
    void cancelarJob(String jobId) throws RemoteException, JobNaoEncontradoException;
}
