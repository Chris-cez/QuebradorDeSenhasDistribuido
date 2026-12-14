package br.edu.utfpr.quebrasenhas.common;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Converte entre um índice numérico e uma senha, e divide o espaço de senhas
 * possíveis em lotes.
 * <p>
 * A ideia é simples: cada senha possível, de um dado tamanho e alfabeto,
 * recebe um número de 0 a k^n - 1 (k = tamanho do alfabeto, n = tamanho da
 * senha). Um lote é só um intervalo {@code [inicio, fim)} desses números, de
 * modo que a mensagem de tarefa fica pequena e cada worker gera sozinho as
 * senhas do seu lote, sem o coordenador precisar enviar nenhuma senha.
 * <p>
 * Senhas de tamanhos diferentes nunca se misturam num mesmo lote: o
 * coordenador gera os lotes tamanho por tamanho (ver
 * {@link #gerarLotes(String, int, int, long)}).
 */
public final class EspacoBusca {

    private EspacoBusca() {
        // classe utilitária
    }

    /**
     * Converte um índice em uma senha de tamanho fixo, por uma conversão de
     * base (base = tamanho do alfabeto).
     *
     * @param indice   índice da senha, 0 &lt;= indice &lt; alfabeto.length()^tamanho
     * @param alfabeto caracteres possíveis, na ordem usada para contar
     * @param tamanho  tamanho da senha gerada
     */
    public static String indiceParaSenha(long indice, String alfabeto, int tamanho) {
        if (indice < 0) {
            throw new IllegalArgumentException("índice não pode ser negativo: " + indice);
        }
        char[] s = new char[tamanho];
        int k = alfabeto.length();
        long i = indice;
        for (int p = tamanho - 1; p >= 0; p--) {
            s[p] = alfabeto.charAt((int) (i % k));
            i /= k;
        }
        return new String(s);
    }

    /** Quantas senhas existem para um alfabeto e tamanho dados: k^n. */
    public static long totalSenhas(String alfabeto, int tamanho) {
        long k = alfabeto.length();
        long total = 1;
        for (int i = 0; i < tamanho; i++) {
            total *= k;
        }
        return total;
    }

    /**
     * Gera a lista de lotes que cobre, sem buracos nem sobreposição, todas as
     * senhas de {@code tamMin} até {@code tamMax} caracteres (inclusive),
     * tamanho por tamanho, cada lote com no máximo {@code tamanhoLote}
     * índices.
     */
    public static List<Lote> gerarLotes(String alfabeto, int tamMin, int tamMax, long tamanhoLote) {
        Objects.requireNonNull(alfabeto, "alfabeto não pode ser nulo");
        if (tamanhoLote <= 0) {
            throw new IllegalArgumentException("tamanhoLote deve ser positivo: " + tamanhoLote);
        }
        if (tamMin < 1 || tamMax < tamMin) {
            throw new IllegalArgumentException("intervalo de tamanhos inválido: [" + tamMin + ", " + tamMax + "]");
        }

        List<Lote> lotes = new ArrayList<>();
        int loteId = 0;
        for (int tamanho = tamMin; tamanho <= tamMax; tamanho++) {
            long total = totalSenhas(alfabeto, tamanho);
            long inicio = 0;
            while (inicio < total) {
                long fim = Math.min(inicio + tamanhoLote, total);
                lotes.add(new Lote(loteId++, tamanho, inicio, fim));
                inicio = fim;
            }
        }
        return lotes;
    }

    /** Um lote: um intervalo [inicio, fim) de índices de senhas de um tamanho fixo. */
    public record Lote(int id, int tamanho, long inicio, long fim) {

        public Lote {
            if (fim <= inicio) {
                throw new IllegalArgumentException("lote vazio ou invertido: [" + inicio + ", " + fim + ")");
            }
        }

        /** Quantas senhas este lote contém. */
        public long quantidade() {
            return fim - inicio;
        }
    }
}
