package br.edu.utfpr.quebrasenhas.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.edu.utfpr.quebrasenhas.common.EspacoBusca.Lote;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class EspacoBuscaTest {

    @Test
    void indiceParaSenhaCobreTodoOEspacoSemRepetir() {
        // Alfabeto pequeno (3 letras), senhas de tamanho 3: 3^3 = 27 combinações.
        String alfabeto = "abc";
        int tamanho = 3;
        long total = EspacoBusca.totalSenhas(alfabeto, tamanho);
        assertEquals(27, total);

        Set<String> senhas = new HashSet<>();
        for (long i = 0; i < total; i++) {
            senhas.add(EspacoBusca.indiceParaSenha(i, alfabeto, tamanho));
        }

        assertEquals(27, senhas.size(), "os 27 índices devem gerar 27 senhas diferentes");
    }

    @Test
    void indiceParaSenhaRespeitaOTamanho() {
        String senha = EspacoBusca.indiceParaSenha(0, "abc", 3);
        assertEquals(3, senha.length());
        assertEquals("aaa", senha);
    }

    @Test
    void indiceParaSenhaUltimoIndiceEhAUltimaCombinacao() {
        // Último índice (k^n - 1) deve gerar a senha "ccc" (todos os últimos caracteres do alfabeto).
        String senha = EspacoBusca.indiceParaSenha(26, "abc", 3);
        assertEquals("ccc", senha);
    }

    @Test
    void gerarLotesCobreExatamenteDeZeroAKElevadoN() {
        List<Lote> lotes = EspacoBusca.gerarLotes("abc", 3, 3, 10);

        long total = EspacoBusca.totalSenhas("abc", 3); // 27
        long somaDasQuantidades = lotes.stream().mapToLong(Lote::quantidade).sum();
        assertEquals(total, somaDasQuantidades, "a soma dos lotes deve cobrir o espaço inteiro");

        // sem buracos nem sobreposição: o fim de um lote é o início do próximo
        for (int i = 1; i < lotes.size(); i++) {
            assertEquals(lotes.get(i - 1).fim(), lotes.get(i).inicio(),
                    "lote " + i + " deveria começar onde o anterior terminou");
        }
        assertEquals(0, lotes.get(0).inicio());
        assertEquals(total, lotes.get(lotes.size() - 1).fim());
    }

    @Test
    void gerarLotesNaoMisturaTamanhosDiferentes() {
        List<Lote> lotes = EspacoBusca.gerarLotes("ab", 1, 2, 100);

        boolean algumDeTamanho1 = lotes.stream().anyMatch(l -> l.tamanho() == 1);
        boolean algumDeTamanho2 = lotes.stream().anyMatch(l -> l.tamanho() == 2);
        assertTrue(algumDeTamanho1 && algumDeTamanho2);

        for (Lote lote : lotes) {
            long maxIndiceDoTamanho = EspacoBusca.totalSenhas("ab", lote.tamanho());
            assertTrue(lote.fim() <= maxIndiceDoTamanho,
                    "lote de tamanho " + lote.tamanho() + " não pode passar de " + maxIndiceDoTamanho);
        }
    }

    @Test
    void gerarLotesRecusaIntervaloDeTamanhoInvalido() {
        assertThrows(IllegalArgumentException.class, () -> EspacoBusca.gerarLotes("abc", 5, 3, 10));
    }
}
