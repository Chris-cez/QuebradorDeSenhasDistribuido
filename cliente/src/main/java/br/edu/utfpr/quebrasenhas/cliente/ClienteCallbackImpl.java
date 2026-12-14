package br.edu.utfpr.quebrasenhas.cliente;

import br.edu.utfpr.quebrasenhas.common.rmi.ClienteCallback;
import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.util.concurrent.CountDownLatch;

/**
 * Callback RMI exportado pelo cliente para o coordenador chamar de volta.
 * <p>
 * {@code progresso} é {@code synchronized} porque o coordenador despacha
 * cada chamada de callback no seu próprio executor (ver
 * {@code GerenciadorJobs} no módulo coordenador): várias notificações deste
 * mesmo job podem chegar quase ao mesmo tempo, em threads diferentes, e sem
 * isso a barra de progresso no terminal ficaria embaralhada.
 */
public class ClienteCallbackImpl extends UnicastRemoteObject implements ClienteCallback {

    private final CountDownLatch concluido = new CountDownLatch(1);
    private volatile String resultadoFinal;

    public ClienteCallbackImpl() throws RemoteException {
        super();
    }

    @Override
    public synchronized void progresso(String jobId, long lotesConcluidos, long totalLotes) throws RemoteException {
        double pct = totalLotes == 0 ? 0 : (100.0 * lotesConcluidos / totalLotes);
        System.out.printf("\r[%s] progresso: %d/%d lotes (%.1f%%)   ", jobId, lotesConcluidos, totalLotes, pct);
        System.out.flush();
    }

    @Override
    public void senhaEncontrada(String jobId, String senha, String workerId) throws RemoteException {
        resultadoFinal = "Senha encontrada: \"" + senha + "\" (pelo worker " + workerId + ")";
        concluido.countDown();
    }

    @Override
    public void espacoEsgotado(String jobId) throws RemoteException {
        resultadoFinal = "Espaço de busca esgotado: a senha não está no alfabeto/tamanhos informados.";
        concluido.countDown();
    }

    /** Bloqueia até a senha ser encontrada ou o espaço se esgotar. */
    public void aguardarConclusao() throws InterruptedException {
        concluido.await();
    }

    public String getResultadoFinal() {
        return resultadoFinal;
    }
}
