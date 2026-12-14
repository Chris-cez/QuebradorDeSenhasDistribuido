package br.edu.utfpr.quebrasenhas.coordenador;

import br.edu.utfpr.quebrasenhas.common.Algoritmo;
import br.edu.utfpr.quebrasenhas.common.rmi.ClienteCallback;
import br.edu.utfpr.quebrasenhas.common.rmi.JobNaoEncontradoException;
import br.edu.utfpr.quebrasenhas.common.rmi.ServicoQuebra;
import br.edu.utfpr.quebrasenhas.common.rmi.StatusJob;
import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementação do serviço RMI exposto ao cliente. É só uma casca fina: toda
 * a lógica e a sincronização de verdade estão em {@link GerenciadorJobs}.
 * <p>
 * O RMI atende cada chamada remota numa thread própria do seu próprio pool
 * de threads — é por isso que {@link GerenciadorJobs} precisa ser
 * thread-safe: duas chamadas de clientes diferentes (ou a mesma chamada
 * repetida) podem chegar aqui ao mesmo tempo.
 */
public class ServicoQuebraImpl extends UnicastRemoteObject implements ServicoQuebra {

    private static final Logger log = LoggerFactory.getLogger(ServicoQuebraImpl.class);

    private final GerenciadorJobs gerenciadorJobs;

    public ServicoQuebraImpl(GerenciadorJobs gerenciadorJobs) throws RemoteException {
        super();
        this.gerenciadorJobs = gerenciadorJobs;
    }

    @Override
    public String submeterJob(String hash, Algoritmo alg, String alfabeto, int tamMin, int tamMax) {
        return gerenciadorJobs.submeterJob(hash, alg, alfabeto, tamMin, tamMax);
    }

    @Override
    public StatusJob consultarStatus(String jobId) throws JobNaoEncontradoException {
        return gerenciadorJobs.consultarStatus(jobId);
    }

    @Override
    public void registrarCallback(String jobId, ClienteCallback cb) throws JobNaoEncontradoException {
        log.info("Callback registrado para o job {}", jobId);
        gerenciadorJobs.registrarCallback(jobId, cb);
    }

    @Override
    public void cancelarJob(String jobId) throws JobNaoEncontradoException {
        gerenciadorJobs.cancelarJob(jobId);
    }
}
