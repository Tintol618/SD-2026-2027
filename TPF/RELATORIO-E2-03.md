# Sprint E2-03 — Comunicação líder–réplicas, colocação e escrita replicada

Este relatório descreve as decisões de desenho e os ensaios das experiências 1–9 e dos critérios de aceitação. O formato das mensagens, a forma de lançar N réplicas, a sincronização entre threads e as respostas às questões de reflexão estão no [README](README.md#7-réplicas-e-escrita-replicada-sprint-e2-03).

## Decisões de desenho

- **Hub no mesmo processo do líder:** o `PubSubHub` estende o `WebSocketServer` da Java-WebSocket. As mensagens `PUB;tpf-lider;…` não voltam a passar pela rede: são entregues ao `Replicador` com o **id autenticado da ligação**.
- **O líder sem Discord (`Lider`):**
  - o `Lider` junta o `Arquivo` do E2-02, o hub, o `ReplicaRegistry`, o `Catalog` e o `Replicador`;
  - o `LeaderBot` (Discord), o `--consola` e os ensaios usam todos esta mesma classe, por isso os ensaios exercitam o mesmo código do bot.
- **Seleção sem bloquear a escrita:** o `Arquivo` chama `aoSelar` com o seu monitor, e o `Replicador` só entrega o chunk à thread `replicacao`. Um `/registar` nunca espera pela rede.
- **Token consumido só depois da PROVA:**
  - no `OLA` verifica-se apenas se o token pode ser usado;
  - o consumo e a gravação em `replicas.txt` (atómica) acontecem depois de uma assinatura válida;
  - assim, uma `PROVA` falhada (por exemplo, de um atacante com o token mas sem a chave certa) não gasta o token do dono.
- **Hub → réplica:**
  - o enunciado não define a confirmação da autenticação, por isso o hub envia `OK;<id>`;
  - antes de desligar por violação, envia `ERRO;<motivo>`, o que ajuda o diagnóstico na réplica;
  - os pedidos (`STORE`) são entregues tal como foram publicados.
- **Ligações repetidas:** quando a mesma réplica se autentica numa ligação nova, a antiga é fechada (substituída).
- **Detetor de falhas:**
  - um `HeartbeatMonitor` por réplica, com `atualizarEstados` a cada 500 ms;
  - as réplicas de `replicas.txt` sem `HB` desde o arranque do líder aparecem como `MORTA`.
- **Reservas:**
  - o tamanho reservado é o do `.bin`, que é o que a réplica soma em `usados`;
  - no `ACK` a reserva passa a `usados`, no fim da ronda é devolvida;
  - o `HB` seguinte substitui `usados` pelo valor medido pela própria réplica.
- **ACK tardio:** um `ACK` que chega depois do fim da ronda continua a ser aceite, desde que cumpra as três condições e o chunk ainda tenha menos de R cópias. Acima de R é rejeitado (`já-tem-R-copias`). Por isso, o líder guarda por chunk as réplicas a quem enviou `STORE`, mesmo depois de as rondas acabarem.
- **Chunks antigos:** os chunks do E2-02 (que já estavam em `selados/`) entram no catálogo como `SELADO` sem cópias. A reparação é do próximo sprint.
- **Réplica:**
  - os envios são serializados numa thread (o `WebSocket` do JDK não aceita um `sendText` enquanto o anterior não acabou) e o disco é escrito noutra;
  - o `chunkId` só é aceite com 64 caracteres hexadecimais, porque vira nome de ficheiro (sem `../`);
  - a chave privada fica só com o dono (ACL no Windows, `0600` em POSIX).
- **Falhas introduzidas para os ensaios 8 e 9:** `-Dtpf.falha=hash` faz a réplica enviar um hash errado e `-Dtpf.falha=id:<outro>` faz o ACK levar o id de outra. Sem a propriedade, a réplica comporta-se normalmente.

## Ensaios

**Ambiente:** Windows 11, JBR 25 (compilado com `--release 17`), Maven 3.9.9, JDA 5.2.1, Java-WebSocket 1.5.7.

**Porto:** nesta máquina, o porto **8765** já estava ocupado por outro serviço (um servidor HTTP de outro projeto, registado no `http.sys`). O líder recusou arrancar com `ERRO;hub: … Address already in use`, como previsto. Os ensaios usaram `-Dtpf.porto=8766`.

### 1. Testes sem rede (`--teste`)

- **21 casos** de comandos e **24 testes** de registo, chunk e cifra (E2-01 e E2-02): 0 falhas.
- **23 testes de replicação:** 0 falhas. Cobrem:
  - `maioria`/`acksNecessarios` com R = 1, 2, 3 e 5;
  - `u ∈ ]0,1[`, colocação determinística (independente da ordem dos candidatos), `exclude` e margem;
  - distribuição com α = 0, 1 e 2;
  - detetor de falhas;
  - **reserva atómica**: 16 threads × 20 chunks de 70 000 B numa réplica com espaço para exatamente 5 → **5 escolhas**, `reservados = 350 000`; depois de 3 ACK e 1 timeout o espaço livre continua exato;
  - catálogo: `SELADO` → `DURAVEL` ao 2.º ACK (R = 3) e ao 3.º (R = 5), ACK repetido ignorado, gravação atómica e recarga;
  - `PROVA` Ed25519 válida e recusada com outra chave, com outro id e com outro nonce.

### 2. Ensaios automáticos com réplicas reais (`tpf.Ensaios`)

O líder corre no processo do ensaio e as réplicas são processos `java -jar tpf-replica.jar`. As tentativas maliciosas usam um cliente WebSocket escrito à mão. Usou-se `chunkMaxBytes = 8192` para haver vários chunks com poucos registos. **Resultado: 50 verificações OK, 0 falhas, 130 s.**

**Experiência 1 — tokens e PROVA (critério 1):**

| Ação | Resultado |
|---|---|
| r1, r2, r3 com 3 tokens diferentes | as três `VIVA` e em `replicas.txt` (`id;chavePublicaB64`) |
| r9 com o token já usado por r1 | `ERRO;hub: registo de «r9» recusado: token já usado` |
| r8 com um token gerado há 11 min | `ERRO;hub: registo de «r8» recusado: token expirado (661 s)` |
| `OLA` com a chave A e `PROVA` assinada com a chave B | `PROVA inválida`, desligado, **não** gravado |
| o mesmo token, agora com a chave certa | `OK;rx`: o token não tinha sido consumido pela PROVA falhada |

**Critério 2 — religação:**

| Ação | Resultado |
|---|---|
| `OLA;rx` + desafio + `PROVA` | `OK;rx`, sem token |
| repetir a `PROVA` da ligação anterior | recusada (o nonce é outro) |
| `PROVA` de rx assinada com outra chave | recusada |
| `PROVA` assinada sobre o id `r1` | recusada |
| `OLA` de rx com outra chave e um token válido | recusado: `chave diferente da registada` |

**Critério 3 — fora de ordem e tópicos alheios:** cada um destes casos desligou o cliente e registou `ERRO` no líder:
- `SUB` antes da `PROVA`;
- `PUB` antes da `PROVA`;
- `PROVA` sem `DESAFIO`;
- segundo `OLA` na mesma ligação;
- `SUB;tpf-r-r1` feito por rx;
- `PUB;tpf-r-r1;…` feito por rx.

**Experiência 4 — 50 registos com 3 réplicas vivas:**
- 3 chunks, todos `DURAVEL` com 3 réplicas distintas;
- o SHA-256 dos 9 `.bin` é igual ao nome;
- o catálogo é consistente com os ficheiros das réplicas.

**Experiência 9 — ACK alheio:**
- rx autentica-se e envia `ACK;r1;<chunkId>;<chunkId>`, que é rejeitado com `ACK-REJEITADO;… rx id-da-mensagem=r1-diferente-do-da-ligacao`;
- o mesmo ACK com o seu próprio id, para um chunk que nunca recebeu, também é rejeitado (`sem-STORE-deste-chunk`).

**Experiência 2 — detetor de falhas:** o processo r3 foi morto (`destroyForcibly`).
- passou a `SUSPEITA` 5,0 s depois e a `MORTA` 9,0 s depois. Os tempos contam a partir do último `HB`, que chegou até 2 s antes do kill, por isso correspondem aos 6 s e 10 s;
- o `/estado` mostrou `` `r3` **MORTA** ``;
- relançada só com `OLA;r3`, voltou a `VIVA` com `INVENTARIO;r3 chunks=3;confirmadosNoCatalogo=3;semRegistoNoCatalogo=0;emFaltaNaReplica=0`.

**Experiência 6 — menos de R réplicas vivas:**
- com 2 vivas: `DURAVEL` e subreplicado **2/3**, contado em `/estado`;
- com 1 viva: `SELADO` e subreplicado **1/3**;
- as réplicas relançadas voltaram a `VIVA`.

**Experiência 7 — quota pequena:**
- `rq` com quota de 5000 B nunca foi escolhida, porque `livre < tamanho + MARGEM_BYTES`;
- um `STORE` de 8208 B enviado à força deu `QUOTA` em `eventos-rq.txt`, sem ACK.

**Experiência 8 — hash errado (4 réplicas, `rf` com `-Dtpf.falha=hash`):** em 5 dos 6 chunks a colocação escolheu `rf`. Em todos esses:

```
SELADO;chunkId=0947467775…;lsn=104..126;registos=23;tamanho=8192;cifrado=8208;motivo=tamanho
STORE;0947467775… -> r3
STORE;0947467775… -> r2
STORE;0947467775… -> rf
ACK;0947467775… r3 (1/3)
ACK;0947467775… r2 (2/3)
DURAVEL;0947467775… (2 ACK válidos, mínimo 2)
ACK-REJEITADO;0947467775… rf hash-diferente-do-chunkId
RONDA;0947467775… 2                       (4 s depois: ACK_TIMEOUT_MS)
STORE;0947467775… -> r1                   (rf excluída: já foi tentada)
ACK;0947467775… r1 (3/3)
```

No fim, todos os chunks tinham 3 cópias e nenhuma em `rf`.

**Experiência 3 — líder desligado:**
- o líder parou durante 17 s;
- os intervalos registados em `eventos-r1.txt` foram `RELIGAR` **1000, 2000, 4000, 8000, 16000** ms;
- r1, r2 e r3 voltaram a ligar ao líder reiniciado;
- o `catalogo.txt` sobreviveu ao reinício (12 chunks, linhas iguais);
- os `INVENTARIO` de r1, r2 e r3 foram consistentes com o catálogo (0 em falta, 0 a mais).

**Experiência 5 — distribuição** (10 000 `chunkId`, `Placement.choose` sem reservas, quotas de 8/2/4/6 MB):

| α | 8 MB | 2 MB | 4 MB | 6 MB | esperado |
|---|---|---|---|---|---|
| 0 | 25,7 % | 24,4 % | 24,8 % | 25,2 % | 25 % cada |
| 1 | **40,1 %** | **10,0 %** | 20,0 % | 29,9 % | 40 / 10 / 20 / 30 % |
| 2 | 53,8 % | 3,5 % | 12,9 % | 29,9 % | 53,3 / 3,3 / 13,3 / 30 % |

**`/replica-remover`:** rx, ligada, foi removida, saiu de `replicas.txt` e a ligação foi fechada. Um `OLA;rx` posterior foi recusado.

**Confidencialidade:**
- foram procurados nos 54 ficheiros das réplicas os 32 bytes da `master.key`, o texto `registo sintético` dos registos e uma linha do `catalogo.txt`: **0 ocorrências**;
- as réplicas só têm `chave.priv`, `chave.pub`, `.bin` e `.hdr`.

### 3. Discord

Ver a secção «Ensaio no Discord» abaixo.

## Critérios de aceitação

| Critério | Evidência |
|---|---|
| Token válido regista; reutilizado, expirado ou com PROVA inválida é recusado e não regista | Experiência 1 |
| Religação só com `OLA;<id>` + desafio; PROVA repetida, outra chave ou outro id recusados | Critério 2 |
| Antes da PROVA ou com tópicos `tpf-r-<outra>`: desligado + `ERRO` | Critério 3 |
| `/replica-token` efémero e só com `admin-arquivo` | Discord |
| `VIVA`/`SUSPEITA`/`MORTA` pelos HB e visíveis em `/estado`; religação com backoff exponencial | Experiências 2 e 3 |
| `reserveAndChoose` atómica | teste `reserva atómica` (16 threads → exatamente 5 escolhas) |
| Colocação determinística e distribuição próxima da esperada | testes de colocação e experiência 5 |
| R réplicas distintas; `DURAVEL` com ≥ W_MIN e maioria; subreplicado em `/estado` | Experiências 4, 6 e 8 |
| ACK só depois de gravar; hash errado ou id alheio rejeitados | `ReplicaService.store`; experiências 8 e 9 |
| `catalogo.txt` atómico, sobrevive ao reinício e é consistente com as réplicas | Experiências 3 e 4 |
| Réplicas sem texto em claro, master key ou catálogo | Confidencialidade |
| README: mensagens, N réplicas, sincronização, reflexão | [README, secção 7](README.md#7-réplicas-e-escrita-replicada-sprint-e2-03) |
