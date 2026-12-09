# Relatório · Sprint E2-04 · Manutenção da replicação, manifesto e recuperação

O sistema passa a **manter** as R cópias de cada chunk ao longo do tempo (reconciliador) e a **recuperar** os dados só a partir das réplicas: um intervalo com o líder a funcionar (`/recuperar`), ou tudo depois de o líder perder o disco (`recuperarTudo`). O desenho, as mensagens, a sincronização, as tabelas da secção 13 e as respostas de reflexão estão no [README](README.md), secção 8.

## 1. Decisões

- **Réplica `MORTA` → as suas cópias saem do catálogo** (evento `MORTA;<id> (n cópias retiradas)`), como na tabela da Figura 4 em t = 50. Se regressar, o `INVENTARIO` volta a acrescentá-las e o excesso é removido. A contagem para R usa as réplicas não `MORTA` (`VIVA` e `SUSPEITA`).
- **Período de graça no arranque:** uma réplica de `replicas.txt` sem `HB` desde o arranque do líder fica `SUSPEITA` durante `MORTA_MS + BACKOFF_MAX_MS` (40 s). Sem isto, um reinício do líder declarava todas `MORTA` e reparava tudo.
- **O reconciliador decide com o monitor do `Replicador`**, o mesmo que processa os `ACK`, e salta os chunks com colocação ou reparação em curso. O `FETCH` de reparação é feito fora do monitor e as cópias são contadas de novo antes do envio.
- **Versão do manifesto dentro e fora do texto cifrado.** O líder só confia na de dentro (autenticada); a escolha é a versão mais alta entre **todas** as respostas que autenticam (`Recovery.escolher`).
- **`MANIFESTO_MS` = 30 s:** o manifesto já sai sempre que o catálogo muda e uma réplica que se liga recebe logo o mais recente; o período só cobre entregas falhadas sem alterações (justificação completa no README).
- **`POSSE?` sem resposta** só conta como `POSSE_FALHOU` se a réplica continuou a mandar `HB` depois do desafio; senão é `POSSE-INCONCLUSIVO` e decide o detetor de falhas. Sem esta regra, uma réplica suspensa 5 s perdia cópias boas.
- **`POSSE_FALHOU` e `INTEGRIDADE` apagam a cópia na réplica** (`DELETE`), além de a retirar do catálogo: senão o inventário seguinte voltava a contá-la.
- **Anti-entropia periódica:** um `INVENTARIO?` por ronda, rodando pelas réplicas `VIVA`. Deteta ficheiros apagados numa réplica que nunca se desligou (ensaio 11(f): 1,2 s).
- **Chunks fora do manifesto na recuperação total:** um chunk que um inventário mostra mas o manifesto escolhido não conhece é pedido e aberto com a master key; se autenticar, é reintegrado com o intervalo de LSN lido de dentro (`RECUPERADO-FORA-DO-MANIFESTO`). Só o que não autentica é apagado.
- **`registos.log` aceita um intervalo em falta** (com `AVISO`) depois de uma recuperação em que um chunk se perdeu sem cópias; antes exigia LSN estritamente consecutivos e o líder não arrancaria.
- **Escrita atómica no Windows:** substituir um ficheiro que outro processo tem aberto nesse instante (leitor, antivírus) falha com `AccessDeniedException`. Os ensaios apanharam-no no `catalogo.txt`, a meio de um `ACK`. A escrita atómica (líder e réplica) tenta de novo durante ~0,5 s.
- **Falha 4 sem `kill -STOP`:** o Windows não o tem. A réplica aceita `pausa <ms>` na consola: deixa de enviar `HB` e de tratar mensagens durante esse tempo.

## 2. Testes sem rede (`java -jar target/tpf-lider.jar --teste`)

```
21 casos OK, 0 falhas                                  (comandos, E2-01)
24 testes OK, 0 falhas                                 (chunk e cifra, E2-02)
23 testes de replicação OK, 0 falhas                   (E2-03)
36 testes de manutenção/recuperação OK, 0 falhas       (E2-04)
```

Os 36 novos cobrem: as 9 mensagens (encode/decode e mal formadas); o manifesto (padding, ida e volta, cifra, outra chave, versão à vista alterada, byte alterado apanhado pelo hash antes de decifrar); a escolha da versão (v3 entre v1, v2, v3 e uma v9 forjada; Falha 5 fica com a v1); os desafios (8 por chunk, resposta certa, byte alterado, uso único, esgotam-se); o catálogo (`chunksEntre`, `adicionarReplica`, `removerReplica`, `copiasNaoMortas` com VIVA/SUSPEITA/MORTA, `DURAVEL` não regride, `/config r`); o reconciliador (excesso na réplica com menos espaço, SUSPEITA não repara, MORTA → SUBREPLICADO, regresso com `REGRESSO`, desconhecido apagado, `INVENTARIO-EM-FALTA`); e o `ArquivoCheck` (deteta texto em claro, não o encontra num chunk cifrado).

Os ensaios automáticos da E2-03 continuam a passar: **50 verificações OK, 0 falhas** (três verificações foram atualizadas para o formato novo do `INVENTARIO`, do `/estado` e para ignorar o `manifesto.bin` ao contar chunks).

## 3. Ensaios (`EnsaiosE204`, processos reais)

Corrida completa: **55 verificações OK, 0 falhas.** O líder corre em `--consola`, cada réplica é um processo `tpf-replica.jar`, as falhas são `destroyForcibly` (o `kill -9` do Windows) e `pausa <ms>`, e cada ensaio termina com o `ArquivoCheck`. Porto 8770.

### 11(a) Reprodução da Figura 4 — 15/15
- 90 registos em 15 s → 4 chunks, cada um com 3 cópias; A guardava o manifesto v4.
- A terminada → `MORTA` → cópias repostas em B, C, D; manifesto v6 em B, C, D.
- Mais 5 registos e o líder terminado antes da selagem; disco apagado (ficam `master.key` e `replicas.txt`).
- Líder novo; A regressa durante a recolha: `MANIFESTOS 15 respostas; versão por réplica {A=4, B=6, C=6, D=6}` → `MANIFESTO-ACEITE v6 de D` → `MANIFESTO-IGNORADO v4 de A (inferior a v6)` → `RECUPERADO;1;90;90`.
- `EXCESSO` → 3 `DELETE`; todos os chunks terminam com exatamente 3 cópias.
- `ArquivoCheck`: duráveis perdidos 0; nunca selados `[91..95]`; 0 ocorrências de texto em claro.

### 11(b) Colocação (quotas 800/200/400/600 KB, chunks de 8 KB, margem 8 KB)

| α | rajadas | volume `DURAVEL` até ao 1.º `SUBREPLICADO` | ocupação final A / B / C / D | desvio-padrão |
|---|---|---|---|---|
| 0 | 3 | 0,39 MB | 43 / 92 / 96 / 53 % | 23,3 pp |
| 1 | 4 | 0,50 MB | 68 / 92 / 96 / 84 % | 10,7 pp |
| 2 | 4 | 0,52 MB | 68 / 92 / 96 / 88 % | 10,8 pp |

Amostras a cada 10 s com α = 0: aos 32 s B já estava a 76 % e A a 17 %; com α = 1, no mesmo instante, 25 / 36 / 36 / 31 %. Com α = 0 a escolha ignora o espaço (cada réplica recebe ~3/4 dos chunks) e a réplica pequena enche primeiro; com α = 1 a ocupação relativa sobe a par; α = 2 favorece ainda mais as grandes, mas com 4 réplicas e R = 3 quase todas entram em cada chunk e a diferença para α = 1 é pequena.

### 11(c) Falha de uma réplica durante `/rajada 300 100` (A, C e D, regresso 60 s depois)

| Réplica | `MORTA` | 1.ª `REPARACAO` | último `ACK` | MORTA → último ACK | chunks reparados | excesso removido no regresso |
|---|---|---|---|---|---|---|
| A | +11,9 s | +11,9 s | +12,0 s | 0,1 s | 3 | 3 |
| C | +11,9 s | +11,9 s | +12,4 s | 0,5 s | 17 | 17 |
| D | +11,9 s | +11,9 s | +17,4 s | 5,6 s | 31 | 31 |

A reparação começa na ronda em que a réplica fica `MORTA` (último `HB` + 10 s, arredondado à ronda de 5 s). D tinha 31 chunks > 20 por ronda: duas rondas. No fim, `ArquivoCheck`: 42 chunks, todos com exatamente 3 cópias de facto.

### 11(d) Alteração de R
`/config r 2` convergiu em **3,8 s**, `/config r 4` em **5,6 s**, `/config r 3` em **4,8 s** (uma ronda cada). Com a réplica E de 10 MB e mais 200 registos: E recebeu **6 de 9 (67 %)** dos chunks novos (tem mais espaço livre). Todos terminam com 3 cópias.

### 11(e) Falha do líder durante `/rajada 300 100`
- Último `REGISTO` no LSN 183, último `DURAVEL` 139..161. Recuperação: `RECUPERADO;1;161;161`.
- `ArquivoCheck` contra a referência: **nunca selados 22 `[162..183]`**, selados sem `DURAVEL` 0, **duráveis perdidos 0**. O líder retoma no LSN 162.
- **Variante:** com o `manifesto.bin` de B trocado por uma cópia antiga (v1): `MANIFESTO-ACEITE v5 de D`, `MANIFESTO-IGNORADO v1 de B (inferior a v5)`, `RECUPERADO;1;254;254` (10 chunks do manifesto + 1 fora dele, selado depois da v5), 0 duráveis perdidos.

### 11(f) Adulteração (1 byte num `.bin` de B, dois `.bin` trocados em C, três apagados em D, sem os terminar; `/recuperar 1 300` e 3 min)

| Alteração | Quem detetou | Quando | Reposta |
|---|---|---|---|
| 3 `.bin` apagados em D | `INVENTARIO-EM-FALTA` (anti-entropia) | +1,2 s | +6,2 s |
| `.bin` trocado em C (1.º) | `POSSE_FALHOU` | +16,3 s | +26,4 s |
| `.bin` trocado em C (2.º) | não detetado em 3 min | — | — |
| 1 byte num `.bin` de B | não detetado em 3 min | — | — |

O `/recuperar 1 300` devolveu os 300 registos, todos lidos de A (a mais rápida), por isso não passou pelas cópias estragadas de B e C. Os desafios de posse são **por amostragem**: um por ronda, 1 KB de um chunk de ~8 KB, a uma réplica ao acaso; um único byte alterado só é apanhado se cair no intervalo desafiado. Numa corrida anterior (antes da correção da escrita no Windows) o `/recuperar` escolheu B e C e as três alterações foram `INTEGRIDADE` a +0,1–0,3 s, repostas a +2,1 s. Nenhum registo se perdeu (o `registos.log` tem os 300) e o `ArquivoCheck` não encontra chunks com menos de R cópias.

### Falhas introduzidas

| Falha | Resultado medido |
|---|---|
| 1. Reserva desativada (`/rajada 200 0`, chunks de 1 KB, quotas 256/48/96/160 KB) | **26** `STORE` recusados por `QUOTA` nas réplicas; **0** com o código correto (mesmo cenário) |
| 2. `chunkId` sobre o claro | 9 `STORE` recusados (hash ≠ id), 0 `DURAVEL`; `ArquivoCheck`: 3 chunks, todos com < R cópias |
| 3. `ACK` antes de gravar e terminar | logo a seguir: catálogo difere das pastas em 1 chunk; X `MORTA` (1 cópia retirada), reposta; depois: 0 diferenças |
| 4. Só conta `VIVA`, C suspensa 10 s (`MORTA_MS` 30 s) | correto: C `SUSPEITA`, 0 `REPARACAO`, 0 `REMOVIDO`; falha: **5 `REPARACAO`** e **2 `REMOVIDO`** |
| 5. Aceita o primeiro manifesto (v1 em A, B, C; D, com a v4, atrasada 5 s) | aceitou **v1 de C (0 chunks)**; os 11 chunks foram reconhecidos pelos inventários (`RECUPERADO-FORA-DO-MANIFESTO`), 0 duráveis perdidos |
| 6. `nonce` fixo | todos os `.hdr` com o nonce `AAAAAAAAAAAAAAAA`; `ArquivoCheck`: 0 texto em claro, não deteta |

## 4. Critérios de aceitação

| Critério | Onde se vê |
|---|---|
| SUSPEITA não repara; MORTA → `SUBREPLICADO` e `REPARACAO` até R | teste «SUSPEITA … não há reparação»; Falha 4 (correto: 0); 11(c) |
| Reparação de `selados/` ou `FETCH` verificado antes de reenviar | `Reconciler.repararSubreplicados` (`doDisco` verifica o hash; `Recovery.obter` verifica hash e tag); 11(c) (`REPARACAO;…;lider;…`) |
| Regresso → `INVENTARIO`; excesso removido das réplicas com menos espaço; desconhecidos apagados | 11(a) (`DELETE` em B); 11(c) (3/17/31); teste do excesso e do desconhecido |
| `.bin` alterado detetado (`POSSE_FALHOU` ou `INTEGRIDADE`) e reposto | 11(f) (`POSSE_FALHOU` → reposto a +26,4 s); corrida anterior (`INTEGRIDADE`); teste do `ArquivoCheck` |
| Manifesto: só a versão mais alta, atómico, anunciado no `HB` | `ReplicaService.guardarManifesto`; `/estado` mostra «manifesto vN» por réplica; 11(a) (A com v4, B/C/D com v6) |
| `/recuperar` exato, ordenado, sem `selados/` nem `registos.log`; cópia corrompida contornada com `INTEGRIDADE` | `Recovery.recuperar`; 11(f) (300 registos); corrida anterior (3 `INTEGRIDADE`) |
| Hash antes de decifrar (chunks e manifestos) | `Recovery.verificar` e `abrirManifesto`; teste «byte alterado apanhado pelo hash, antes de decifrar» |
| Recuperação total com só `master.key` e `replicas.txt`, `RECUPERADO`, LSN seguinte | 11(a), 11(e) (`RECUPERADO;1;161;161`, retoma em 162) |
| Manifesto antigo → versão mais alta; Falha 5 aceita o antigo | 11(e) variante; Falha 5 (v1 de C) |
| `/config r` converge sozinho | 11(d): 3,8 / 5,6 / 4,8 s |
| `ArquivoCheck` com 6 secções; 0 duráveis perdidos e 0 texto em claro na execução final | `arquivocheck.txt` de cada ensaio; 11(a), 11(e) |
| Experiências 1–8 executadas e tabelas da secção 13 preenchidas | este relatório; README secção 8 |

## 5. Ensaio no Discord, com réplicas nos computadores do grupo

Líder (bot) num portátil; réplicas `VROCHA` (192.168.242.172) e `nuno` (192.168.242.110) nos computadores de dois elementos do grupo, ligadas pela rede local com `ws://192.168.242.52:8766` (pacote `iniciar-replica.bat` + `tpf-replica.jar`, só com Java); `r1` no computador do líder.

- **Registo:** `/replica-token` para cada um → `REPLICA VROCHA registada`, `LIGADA VROCHA autenticada (Ed25519) de /192.168.242.172`; o mesmo para `nuno`. Os 13 chunks que já existiam (só com cópia em `selados/`) foram colocados pelo reconciliador nos PCs do grupo (`REPARACAO …;lider;nuno`, 13 ACK de cada); com `r1` ligada, todos ficaram com 3 cópias (`nuno, r1, VROCHA`).
- **`/estado`:** 3 réplicas VIVA, 15 chunks `DURAVEL`, «= R 15», manifesto v17 nas três.
- **`/recuperar 100 200`:** 101 registos por ordem de LSN, em anexo, «lidos das réplicas [r1]» (a mais rápida, no próprio PC). Com `r1` fechada: «[nuno]», lidos do PC de um colega em ~150 ms.
- **Falha de uma réplica:** `VROCHA` fechada às 19:16:28 → `SUSPEITA` (+5 s) → `MORTA` (+9 s), `MORTA VROCHA (15 cópias retiradas do catálogo)`. Com só 3 réplicas registadas vivas e R = 3 não havia destino para reparar: os chunks ficaram subreplicados (2/3), como esperado.
- **Regresso:** `VROCHA` voltou a ligar sem token (só com a chave) → `REGRESSO VROCHA com 15 chunks`; todos os chunks voltaram a 3 cópias. Uma tentativa com o nome em minúsculas (`vrocha`) foi recusada («não está registada»): os ids distinguem maiúsculas.
- **Reinício do líder:** as réplicas dos colegas voltaram a ligar sozinhas em 2 s (período de graça: nenhuma foi declarada MORTA).
- **Correção feita durante o ensaio:** o primeiro `/recuperar` depois de fechar `r1` recebeu «O aplicativo não respondeu» apesar de a recuperação ter funcionado (`RECUPERAR … replicas=[nuno]`): a resposta era adiada só depois de escrever o evento na consola. O `/recuperar` passou a adiar a resposta como primeira coisa.
