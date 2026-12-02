# TPF · Arquivo distribuído zero-knowledge

Trabalho prático final (Épico 2). Esta pasta tem os projetos do trabalho:

| Projeto | Estado |
|---|---|
| `tpf-lider/` | **Sprint E2-01**: `LeaderBot` com os 7 comandos, validação dos argumentos e respostas provisórias · **Sprint E2-02**: registo durável com LSN, chunks e cifra (secção 6) · **Sprint E2-03**: hub pub/sub, registo e autenticação das réplicas, heartbeats, colocação e escrita replicada (secção 7) |
| `tpf-replica/` | **Sprint E2-03**: `ReplicaService`, a réplica voluntária que guarda chunks cifrados (secção 7) |

Requisitos: **Java 17+** e **Maven 3.9+**. As dependências do líder são a **JDA** (API do Discord) e a **Java-WebSocket** (servidor do hub), descarregadas pelo Maven. A réplica não tem dependências. A cifra, o Ed25519 e o cliente WebSocket da réplica usam só o JDK.

## 1. Aplicação e bot no Discord Developer Portal

1. Em <https://discord.com/developers/applications> → **New Application** (por exemplo `Arquivo TPF`).
2. Separador **Bot**:
   - **Reset Token** → copia o token. **Não o guardes no repositório.** Vê o passo 4.
   - Em **Privileged Gateway Intents**, ativa **Message Content Intent**. É obrigatório para o bot ler as mensagens do canal `#arquivo`.
3. Separador **OAuth2 → URL Generator**:
   - em **Scopes**, marca `bot` e `applications.commands`;
   - em **Bot Permissions**, marca só `View Channels`, `Send Messages` e `Read Message History`.

   Abre o URL gerado e adiciona o bot ao servidor do grupo. O URL tem esta forma (com o *Application ID* do separador *General Information*):

   ```
   https://discord.com/oauth2/authorize?client_id=<APPLICATION_ID>&scope=bot+applications.commands&permissions=68608
   ```

   (`68608` = View Channels 1024 + Send Messages 2048 + Read Message History 65536)

## 2. Servidor de teste

1. Cria um servidor próprio do grupo.
2. Cria o canal de texto **`#arquivo`**.
3. Em **Definições do servidor → Funções**, cria a função **`admin-arquivo`** e atribui-a aos membros do grupo.
4. Copia o **ID do servidor**: ativa *Definições → Avançadas → Modo de programador* e depois clica com o botão direito no servidor → **Copiar ID do servidor**.

## 3. Token fora do repositório

O `LeaderBot` lê o token, por esta ordem:
1. da variável de ambiente **`DISCORD_TOKEN`**;
2. do ficheiro **`token.txt`** na pasta de onde o bot é arrancado.

`token.txt`, `master.key`, `.env` e `*.key` estão no `.gitignore` desta pasta. Os dados gerados pelo líder (`registos.log`, `selados/` e `eventos-*.txt`) também estão. Para confirmares que o token não vai para o git:

```
git status --ignored TPF/tpf-lider
git check-ignore -v TPF/tpf-lider/token.txt
```

## 4. Compilar e arrancar o líder

```
cd TPF/tpf-lider
mvn -q package                          # gera target/tpf-lider.jar (com a JDA lá dentro)
java -jar target/tpf-lider.jar --teste  # testes sem Discord: comandos, chunk e cifra
```

No PowerShell:
```
$env:DISCORD_TOKEN = "<token do bot>"
java -jar target/tpf-lider.jar [ID do servidor]    # sem ID: usa o único servidor onde o bot está
```

Ou com o token em `token.txt`:
```
executar.bat [ID do servidor]
```

Quando o bot fica online, regista os comandos **no servidor de teste** (*guild commands*, disponíveis logo) e escreve em `eventos-lider.txt`:

```
<instante>;ARRANQUE;bot Arquivo TPF online em «…»; 7 comandos registados; canal #arquivo; papel admin-arquivo
```

## 5. Comandos

| Comando | Quem | Validação | Estado |
|---|---|---|---|
| `/registar <texto>` | todos | texto não vazio | **E2-02**: responde com o LSN atribuído |
| `/estado` | todos | — | **E2-03**: estado e ocupação de cada réplica, chunks `SELADO`, `DURAVEL` e subreplicados |
| `/config r <n>` | `admin-arquivo` | `n` inteiro ≥ 1 (`/config r abc` é recusado) | provisório |
| `/recuperar <de> <ate>` | todos | inteiros ≥ 1 e `de ≤ ate` (`/recuperar 20 10` é recusado) | provisório |
| `/replica-token` | `admin-arquivo` | — | **E2-03**: token de uso único, válido 10 min, em resposta **efémera** |
| `/replica-remover <id>` | `admin-arquivo` | letras, dígitos, `-` e `_`, até 32 | **E2-03**: revoga a chave, desliga a réplica e tira-a da colocação |
| `/rajada <n> <intervalo-ms>` | `admin-arquivo` | `n` em 1..100000, intervalo em 0..60000 | **E2-02**: injeta n registos sintéticos |

- Os comandos provisórios recebem uma resposta que **ecoa os argumentos**, por exemplo «`/recuperar` recebido: de=10, ate=20 — ainda não implementado».
- Os argumentos inválidos recebem uma mensagem de erro, visível só para quem enviou o comando.
- Um membro **sem** `admin-arquivo` que use um comando de administração recebe «⛔ `/config` é só para membros com o papel **admin-arquivo**».
- As mensagens escritas no canal **`#arquivo`** são registadas pelo mesmo caminho de `/registar` e o bot responde com o LSN. As mensagens de bots e de outros canais são ignoradas.
- Os argumentos numéricos são do tipo texto no Discord, para que seja o **bot** a validá-los e a responder com uma mensagem clara.

Todos os eventos ficam em `eventos-lider.txt` (`instante;evento;detalhe`): `ARRANQUE`, `COMANDO`, `INVALIDO`, `RECUSADO` e `ERRO` (E2-01), `CHAVE`, `ARQUIVO`, `REGISTO`, `SELADO`, `RAJADA` e `AVISO` (E2-02), e os da replicação (E2-03, secção 7). O texto registado nunca aparece nos eventos, só o seu tamanho, e o token de `/replica-token` também não.

## 6. Caminho de escrita local (Sprint E2-02)

```
/registar, #arquivo, /rajada ─► Arquivo.registar (sincronizado)
   ├─ LSN = último + 1
   ├─ linha em registos.log + fsync (FileChannel.force(true)) ─► só agora o bot responde com o LSN
   └─ chunk aberto ─► selado a 64 KB ou 5 s depois do 1.º registo
         └─ serialização + padding (múltiplo de 4096) ─► HKDF-SHA256 + AES-256-GCM ─► selados/<chunkId>.bin + .hdr
```

| Classe | Papel |
|---|---|
| `Wire` | parâmetros: `CHUNK_MAX_BYTES`, `PAD_BYTES`, `SELAGEM_MS` (e os da cifra) |
| `MasterKey` | gera a `master.key` no primeiro arranque; recusa-a se não tiver 32 bytes |
| `Registo` | `lsn`, `instante`, `autor`, `canal`, `texto`; a linha do `registos.log` |
| `Arquivo` | o caminho de escrita: LSN, `registos.log`, chunk aberto, temporizador e selagem |
| `Chunk` | chunk aberto, serialização com padding e leitura inversa |
| `ChunkCrypto` | HKDF, AES-256-GCM, `seal` e `open` |
| `Sealed` | chunk selado e os ficheiros `.bin` e `.hdr` |
| `Verificar` | `--verificar` e `--simular` |
| `ChunkCryptoTeste` | testes do registo, do chunk e da cifra (`--teste`) |

**Um líder por pasta.** O Discord entrega cada comando a todas as sessões do bot. Por isso, o líder tranca `lider.lock` ao arrancar, e um segundo líder na mesma pasta recusa arrancar («já há um líder a correr nesta pasta»). Antes de usar o `executar.bat`, fecha qualquer outro líder.

Os resultados dos ensaios estão em [RELATORIO-E2-02.md](RELATORIO-E2-02.md).

### Parâmetros

| Parâmetro | Omissão | Alterar com |
|---|---|---|
| `CHUNK_MAX_BYTES` | 65536 | `-Dtpf.chunkMaxBytes=<bytes>` |
| `PAD_BYTES` | 4096 | `-Dtpf.padBytes=<bytes>` |
| `SELAGEM_MS` | 5000 | `-Dtpf.selagemMs=<ms>` |
| caminho da master key | `master.key` | `-Dtpf.masterKey=<ficheiro>` |

As opções `-D` vão antes de `-jar`: `java -Dtpf.selagemMs=2000 -jar target/tpf-lider.jar`.

### `master.key`

- No primeiro arranque, se não existir, é gerada com 32 bytes de `SecureRandom`. Fica com leitura só para o dono: `0400` em POSIX; no Windows, uma ACL com uma só entrada, a do dono (`icacls master.key` mostra `(R,D,WDAC)`).
- Se existir mas não tiver 32 bytes, o líder **recusa arrancar**.
- No arranque, o líder abre todos os chunks de `selados/`. Se algum não abrir (chunk alterado ou `master.key` errada), **recusa arrancar** e indica o `--verificar`.
- **Não a apagues**: uma chave nova não abre os chunks já selados.

### `registos.log`

Uma linha por registo, com o texto em Base64 (pode ter `;` e mudanças de linha):

```
lsn;instante;autor;canal;texto em Base64
1;1795618550544;ana;arquivo;b2zDoSBtdW5kbw==
```

- No arranque, a numeração continua a partir do último LSN, e o líder confirma que os LSN são 1, 2, 3… sem saltos.
- Uma última linha incompleta (falha a meio de uma escrita, antes do `fsync`, portanto nunca confirmada) é cortada (`AVISO`).
- Os registos com LSN maior do que o último já selado voltam para o chunk aberto e são selados de novo: uma falha entre o `fsync` e a selagem não perde nada.

### Formato binário do chunk em claro

Inteiros em big-endian, texto em UTF-8:

| Campo | Bytes |
|---|---|
| `"TPFC"` (magic) | 4 |
| formato = 1 | 1 |
| número de registos *n* | 4 (int32) |
| *n* × registo: | |
|   `lsn` | 8 (int64) |
|   `instante` (ms desde 1970) | 8 (int64) |
|   comprimento do autor + autor | 2 (uint16) + *a* |
|   comprimento do canal + canal | 2 (uint16) + *c* |
|   comprimento do texto + texto | 4 (int32) + *t* |
| padding `0x00` até ao múltiplo seguinte de `PAD_BYTES` | 0 a 4095 |

- Cada registo ocupa `24 + a + c + t` bytes e o cabeçalho 9.
- **Selagem por tamanho:** se o registo seguinte fizesse o chunk passar de `CHUNK_MAX_BYTES`, o chunk aberto é selado **antes** e o registo abre um chunk novo. Assim o chunk em claro nunca passa de 64 KB (65536 já é múltiplo de 4096). Um registo sozinho maior do que o limite forma um chunk só dele.
- **Selagem por tempo:** um `ScheduledExecutorService` sela o chunk `SELAGEM_MS` depois do seu primeiro registo.
- **Leitura inversa** (`Chunk.ler`): lê os *n* registos e ignora o que sobra, que é padding.
- Depois de selado, o chunk é imutável (`acrescentar` lança exceção).

### Cifra e ficheiros em `selados/`

```
salt  = 32 bytes aleatórios        nonce = 12 bytes aleatórios        (novos em cada chunk)
DEK   = HKDF-SHA256(MK, salt, info = "tpf-chunk-v1")
        extração  PRK = HMAC-SHA256(chave = salt, MK)
        expansão  DEK = HMAC-SHA256(chave = PRK, "tpf-chunk-v1" | 0x01)        (um só bloco, 32 bytes)
aad   = "tpf-v1" | keyVersion (int32 big-endian) | salt | nonce               keyVersion = 1
.bin  = AES-256-GCM(DEK, nonce, aad, chunk em claro com padding) = texto cifrado | tag (16 bytes)
chunkId = SHA-256 do .bin, em hexadecimal
```

| Ficheiro | Conteúdo |
|---|---|
| `selados/<chunkId>.bin` | só os bytes cifrados: texto cifrado seguido da tag GCM (tamanho = chunk em claro + 16) |
| `selados/<chunkId>.hdr` | uma linha `keyVersion;salt;nonce`: `keyVersion` em decimal, `salt` e `nonce` em Base64. Exemplo: `1;3ohLGgrToHIwu7l3pcgsP4Q6mxh8ZV7Jjo0YsLBGogg=;BWHwqTR7RWccgnhw` |

- Os dois ficheiros são escritos num temporário, sincronizados e movidos de forma atómica.
- `open` verifica por esta ordem: SHA-256 do `.bin` contra o `chunkId`, `keyVersion` e autenticação GCM. Qualquer falha lança exceção e nada é devolvido.
- Evento `SELADO;chunkId=…;lsn=a..b;registos=n;tamanho=<em claro>;cifrado=<.bin>;motivo=tamanho|tempo|paragem`.

### Ferramentas sem Discord

```
java -jar target/tpf-lider.jar --teste            # 21 casos de comandos + 24 testes de registo, chunk e cifra + 23 de replicação (E2-03)
java -jar target/tpf-lider.jar --verificar        # abre cada chunk de selados/ e compara-o com registos.log
java -jar target/tpf-lider.jar --simular 500 0    # 500 registos sintéticos pelo caminho de escrita, sem Discord
```

O `--verificar` confirma, para cada chunk:
- que o nome é o SHA-256 do conteúdo;
- que abre;
- que o tamanho em claro é múltiplo de `PAD_BYTES`;
- que os registos são exatamente os do `registos.log`;
- que nenhum texto registado aparece em claro no `.bin`;
- que os chunks cobrem os LSN 1..*k* sem buracos.

## 7. Réplicas e escrita replicada (Sprint E2-03)

```
 réplica r1 ─┐                         ┌───────────────── processo do líder ──────────────────┐
 réplica r2 ─┼─ WebSocket (8765) ─► PubSubHub ─► Replicador ─► ReplicaRegistry (estado, espaço) │
 réplica r3 ─┘                         │   ▲         │      └──► Placement (rendezvous)          │
                                       │   │         └──► Catalog (catalogo.txt)                 │
                                       │   └── STORE ◄── Arquivo.selar (E2-02) ─► selados/       │
                                       └──────────────────────────────────────────────────────┘
```

Cada chunk selado no E2-02 é colocado em **R = 3** réplicas e passa a **`DURAVEL`** quando os `ACK` válidos são **≥ W_MIN (2)** e **≥ maioria de R** (⌊R/2⌋+1). As réplicas só guardam bytes cifrados: nunca recebem a `master.key`, o catálogo nem registos em claro.

### Lançar o líder e N réplicas

1. Arranca o líder como antes (`executar.bat`). O hub fica à escuta no porto **8765** e o evento `HUB` confirma-o. Se o porto estiver ocupado, o líder recusa arrancar (`ERRO;arranque recusado: hub no porto 8765: Address already in use`). Usa então outro porto, de uma destas formas:
   - escreve `-Dtpf.porto=8766` num ficheiro `opcoes.txt` ao lado do `executar.bat` (fica fora do git e é lido em todos os arranques);
   - `set TPF_OPCOES=-Dtpf.porto=8766` antes do `executar.bat`;
   - `java -Dtpf.porto=8766 -jar target/tpf-lider.jar`.
2. No Discord, um `admin-arquivo` executa **`/replica-token`**. A resposta é efémera (só ele a vê) e traz um token de uso único, válido 10 min.
3. Quem vai alojar a réplica recebe o token **por fora** (mensagem privada, papel, …) e arranca-a uma vez com ele:
   ```
   cd TPF/tpf-replica
   replica.bat r1 ws://<ip-do-líder>:8765 8388608 <token>
   ```
   Isto equivale a `java -jar target/tpf-replica.jar r1 ws://<ip>:8765 8388608 <token>`, com a quota em bytes.
4. Nos arranques seguintes, a réplica já não precisa de token: `replica.bat r1 ws://<ip>:8765 8388608`.
5. Para N réplicas, repete os passos 2 e 3 com ids diferentes (`r2`, `r3`, …), um token por réplica. Podem correr na mesma pasta, porque cada uma usa `dados-<id>/` e `eventos-<id>.txt`.
6. **`/estado`** mostra cada réplica (🟢 `VIVA`, 🟡 `SUSPEITA`, 🔴 `MORTA`), a ocupação, o número de chunks e os totais `SELADO`, `DURAVEL` e subreplicados.

**Sem Discord:** `java -jar target/tpf-lider.jar --consola` arranca o líder completo (arquivo, hub e replicação) com os comandos `token`, `estado`, `registar <texto>`, `rajada <n> <ms>`, `remover <id>` e `sair`.

### Classes

| Classe | Projeto | Papel |
|---|---|---|
| `Wire` | ambos | parâmetros (tabela abaixo), tópicos, `maioria(R)` e `acksNecessarios(R)` |
| `PubSubHub` | líder | servidor WebSocket: registo com token, desafio-resposta Ed25519, estado por ligação, subscrições, `publish` |
| `ReplicaRegistry` | líder | estado, quota, `usados` e `reservados` de cada réplica; `reserveAndChoose`, `confirmarReserva`, `libertar` |
| `HeartbeatMonitor` | líder | detetor de falhas de uma réplica: `VIVA` → `SUSPEITA` → `MORTA` pelo tempo desde o último `HB` |
| `Placement` | líder | rendezvous hashing ponderado pelo espaço livre |
| `Catalog`, `EntradaCatalogo` | líder | `catalogo.txt`: onde está cada chunk e se já é `DURAVEL` |
| `Replicador` | líder | caminho de escrita replicada: `STORE`, validação dos `ACK`, rondas, `DURAVEL`; recebe `HB` e `INVENTARIO` |
| `Lider` | líder | junta o arquivo (E2-02), o hub, o registo, o catálogo e o replicador; texto do `/estado` |
| `Consola` | líder | `--consola`: o líder sem Discord |
| `ReplicacaoTeste` | líder | testes sem rede (`--teste`) |
| `Ensaios` | líder | ensaios automáticos das experiências 1–9, com réplicas reais |
| `ReplicaService` | réplica | chaves Ed25519, ligação e religação, `HB`, `INVENTARIO`, `STORE` → `ACK` |

### Parâmetros

Todos podem ser alterados com `-Dtpf.<nome>=<valor>`.

| Constante | Propriedade | Valor |
|---|---|---|
| porto do hub | `tpf.porto` | 8765 |
| `PERIODO_HB_MS` | `tpf.periodoHbMs` | 2000 |
| `SUSPEITA_MS` | `tpf.suspeitaMs` | 6000 (3 heartbeats em falta) |
| `MORTA_MS` | `tpf.mortaMs` | 10000 (5 heartbeats em falta) |
| `TOKEN_VALIDADE_MS` | `tpf.tokenValidadeMs` | 600000 (10 min) |
| `R` | `tpf.r` | 3 |
| `W_MIN` | `tpf.wMin` | 2 |
| `ACK_TIMEOUT_MS` | `tpf.ackTimeoutMs` | 4000 |
| `MAX_RONDAS` | `tpf.maxRondas` | 3 |
| `MARGEM_BYTES` | `tpf.margemBytes` | 65536 |
| `ALFA` | `tpf.alfa` | 1.0 |
| `BACKOFF_MIN_MS` / `BACKOFF_MAX_MS` | `tpf.backoffMinMs` / `tpf.backoffMaxMs` | 1000 / 30000 |

A maioria não é uma constante: `Wire.maioria(R) = ⌊R/2⌋+1`. Os `ACK` necessários para `DURAVEL` são `Wire.acksNecessarios(R) = max(W_MIN, ⌊R/2⌋+1)`: 2 com R = 3 e 3 com R = 5.

### Tópicos

| Tópico | Quem publica | Quem subscreve | Uso |
|---|---|---|---|
| `tpf-r-<id>` | líder | só a réplica `<id>` | `STORE` |
| `tpf-ctl` | líder | todas as réplicas | difusão (a partir do próximo sprint) |
| `tpf-lider` | réplicas | líder (no mesmo processo, sem rede) | `HB`, `INVENTARIO`, `ACK` |

### Formato de todas as mensagens

As mensagens são de texto, com os campos separados por `;` e os binários em Base64.

**Registo e autenticação** (réplica ↔ hub):

| Sentido | Mensagem | Notas |
|---|---|---|
| réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` | 1.º registo. A chave é Ed25519 em X.509 e o token vem de `/replica-token` |
| réplica → hub | `OLA;<id>` | ligações seguintes (o id já está em `replicas.txt`) |
| hub → réplica | `DESAFIO;<nonceB64>` | 32 bytes de `SecureRandom`, novos em cada ligação e descartados após uma tentativa |
| réplica → hub | `PROVA;<id>;<assinaturaB64>` | Ed25519 sobre `"tpf-registo|" + id + "|" + nonceB64` (UTF-8) |
| hub → réplica | `OK;<id>` | PROVA válida: a ligação passa a `AUTENTICADA` |
| hub → réplica | `ERRO;<motivo>` | violação do protocolo, logo antes de desligar |
| réplica → hub | `SUB;<topico>` | só `tpf-r-<o seu id>` e `tpf-ctl` |
| réplica → hub | `PUB;<topico>;<mensagem>` | só `tpf-lider` |

**Réplica → líder** (dentro de `PUB;tpf-lider;…`):

| Mensagem | Quando |
|---|---|
| `HB;<id>;<usados>;<quota>` | a cada `PERIODO_HB_MS`. A quota chega ao líder por aqui |
| `INVENTARIO;<id>;<chunkId1>,<chunkId2>,…` | depois de cada ligação autenticada |
| `ACK;<id>;<chunkId>;<sha256>` | depois de gravar o `.bin` e o `.hdr` |

**Líder → réplica** (publicado em `tpf-r-<id>` e entregue tal como está):

| Mensagem | Conteúdo |
|---|---|
| `STORE;<chunkId>;<hdrB64>;<binB64>` | `hdrB64` é o conteúdo do `.hdr` (`keyVersion;salt;nonce\n`) e `binB64` os bytes do `.bin` (texto cifrado + tag GCM) |

### Hub: estado por ligação

`NOVA → DESAFIADA → AUTENTICADA`. O hub desliga o cliente e regista `ERRO` quando recebe:
- `SUB` ou `PUB` antes da `PROVA`;
- um segundo `OLA`;
- uma `PROVA` sem desafio, inválida ou com outro id;
- uma subscrição ou publicação fora dos tópicos permitidos;
- uma mensagem desconhecida.

**1.º registo:**
- o token tem de existir, não pode ter sido usado e tem de ter menos de 10 min;
- só é consumido, e a réplica só é gravada em `replicas.txt`, **depois** de uma `PROVA` válida (escrita atómica);
- um `OLA` com um id já registado e outra chave é recusado.

**Encaminhamento:** `publish(topico, mensagem)` envia só às ligações que subscreveram o tópico. Um `PUB;tpf-lider;…` chega ao `Replicador` junto com o **id autenticado da ligação**.

### Réplica (`ReplicaService <id> <url> <quotaBytes> [token]`)

- **Pasta `dados-<id>/`:**
  - `chave.priv` (Ed25519 em PKCS#8) e `chave.pub` (X.509), só do dono;
  - os chunks, em `<chunkId>.bin` e `<chunkId>.hdr`.
- **`usados`:** a soma dos `.bin`, calculada no arranque.
- **Ligação:** feita com `java.net.http.WebSocket`. Depois do `OK`, subscreve `tpf-r-<id>` e `tpf-ctl`, publica o `INVENTARIO` e começa os `HB`.
- **Religação:** backoff exponencial de 1 s, 2 s, 4 s, … até 30 s, que volta a 1 s depois de um `OK`.
- **`STORE`:**
  1. se `usados + tamanho > quota`, regista `QUOTA` e não responde;
  2. se o SHA-256 do `.bin` for diferente do `chunkId`, recusa;
  3. grava o `.bin` e o `.hdr` (temporário + `ATOMIC_MOVE`) e atualiza `usados`;
  4. **só então** envia o `ACK`.

  Um chunk que já existe recebe o `ACK` sem ser reescrito. O `chunkId` vira nome de ficheiro, por isso só se aceitam 64 caracteres hexadecimais.
- **Eventos** em `eventos-<id>.txt`: `ARRANQUE`, `CHAVES`, `LIGAR`, `LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA` e `ERRO`.

### Registo de réplicas e colocação

- **`ReplicaRegistry`:**
  - espaço livre efetivo = `quota − usados − reservados`;
  - `onHeartbeat` põe a réplica `VIVA`, e `atualizarEstados(agora)` corre a cada 500 ms e aplica `SUSPEITA_MS` e `MORTA_MS` (evento `ESTADO <id> <antigo> -> <novo>`);
  - `reserveAndChoose(chunkId, tamanho, count, exclude)` escolhe entre as réplicas não `MORTA` e **soma as reservas na mesma secção sincronizada**;
  - `confirmarReserva` passa a reserva para `usados` quando chega o `ACK`, e `libertar` devolve-a no `ACK_TIMEOUT_MS`.
- **`Placement.choose`:**
  - mantém os candidatos com `livre ≥ tamanho + MARGEM_BYTES` e ordena-os por `livre^ALFA / −ln(u)`;
  - `u` vem dos primeiros 53 bits de `SHA-256(chunkId + "|" + replicaId)`, mapeados para `(v + 0.5) / 2^53`;
  - é determinística, e a probabilidade de uma réplica ser a 1.ª escolha é proporcional a `livre^ALFA`.

### Caminho de escrita replicada e catálogo

```
Arquivo.selar ─► selados/<chunkId>.bin + .hdr ─► Replicador.aoSelar (thread "replicacao")
   1. catálogo: SELADO, sem cópias
   2. reserveAndChoose(chunkId, tamanho, R, {})        menos de R ─► SUBREPLICADO, envia às que há
   3. STORE em tpf-r-<id> de cada escolhida
   4. ACK aceite se: sha256 = chunkId  ∧  <id> = id autenticado da ligação  ∧  recebeu o STORE deste chunk
   5. ACK válidos ≥ W_MIN e ≥ ⌊R/2⌋+1 ─► DURAVEL
   6. ACK_TIMEOUT_MS com menos de R cópias ─► liberta as reservas e faz uma nova ronda,
      reserveAndChoose(chunkId, tamanho, R − confirmadas, tentadas), até R cópias ou MAX_RONDAS
      (continua mesmo depois de DURAVEL)
```

`catalogo.txt` tem uma linha por chunk e é reescrito de forma atómica (temporário + fsync + `ATOMIC_MOVE`) a cada alteração. É carregado no arranque do líder.

```
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
```

- **`replicas`:** as réplicas com cópia confirmada, separadas por vírgulas.
- **`estado`:** `SELADO` ou `DURAVEL`.
- **Subreplicado:** um chunk com menos de R cópias. Não é um estado, por isso um chunk pode estar `DURAVEL` e subreplicado.
- **Chunks antigos:** os que já estavam em `selados/` mas não no catálogo (por exemplo, os do E2-02) entram como `SELADO` sem cópias (evento `CATALOGO`). A reparação fica para o próximo sprint.

**Eventos do líder:**
- registo e ligações: `HUB`, `TOKEN` (sem o token), `REPLICA` (registada), `LIGADA`, `DESLIGADA`, `REMOVIDA`;
- estado das réplicas: `ESTADO`, `INVENTARIO`;
- escrita replicada: `STORE <chunkId> -> <id>`, `ACK <chunkId> <id>`, `ACK-REJEITADO <chunkId> <id> <motivo>`, `DURAVEL <chunkId>`, `SUBREPLICADO <chunkId> <n>/<R>`, `RONDA <chunkId> <k>`, `CATALOGO`;
- violações do protocolo: `ERRO`.

### Sincronização entre threads

**Threads:**
- eventos da **JDA** (`/registar`, `#arquivo`, `/estado`, `/replica-token`, `/replica-remover`);
- **callbacks do WebSocket** (Java-WebSocket; pode haver várias);
- **`selagem`** (temporizador do E2-02);
- **`replicacao`** (novos chunks, fim de ronda `ACK_TIMEOUT_MS`, `atualizarEstados` a cada 500 ms);
- **`rajada`**.

| Estrutura partilhada | Usada por | Proteção |
|---|---|---|
| `Arquivo` (LSN, chunk aberto, `registos.log`) | JDA, rajada, selagem | métodos `synchronized` no `Arquivo` (E2-02) |
| `PubSubHub`: `replicas`, `tokens`, `subscricoes`, `autenticadas` | callbacks do WebSocket, JDA (`/replica-token`, `/replica-remover`), replicação (`publish`) | monitor do hub. Os envios e as chamadas ao `Replicador` são feitos **fora** do monitor |
| `ReplicaRegistry` (estado, quota, usados, reservados) | WebSocket (`HB`), replicação (escolha, reservas, estados), JDA (`/estado`) | todos os métodos `synchronized`. **Escolha + reserva numa só secção** |
| `Catalog` (+ `catalogo.txt`) | replicação, WebSocket (`ACK`), JDA (`/estado`) | todos os métodos `synchronized`. A gravação atómica é feita dentro do monitor |
| `Replicador` (rondas pendentes, STORE enviados) | replicação, WebSocket (`ACK`) | métodos `synchronized` |

**Ordem dos monitores:** é sempre `Replicador` → `ReplicaRegistry`/`Catalog`. O `Arquivo` só entrega o chunk de forma assíncrona, o hub não segura o seu monitor quando chama o `Replicador`, e o registo e o catálogo nunca chamam ninguém. Assim não há esperas em ciclo, logo não há *deadlock*. A selagem **não** espera pela rede: `aoSelar` só entrega o chunk à thread `replicacao`.

### Ensaios

```
java -jar target/tpf-lider.jar --teste      # inclui 23 testes de replicação (colocação, reserva atómica, catálogo, Ed25519…)
cd <pasta vazia>
java -Dtpf.chunkMaxBytes=8192 -cp <…>/tpf-lider.jar tpf.Ensaios <…>/tpf-replica.jar
```

O `Ensaios` corre as experiências 1–9 com réplicas reais, e um cliente WebSocket escrito à mão faz as tentativas maliciosas. Os resultados estão em [RELATORIO-E2-03.md](RELATORIO-E2-03.md).

### Questões de reflexão

**1. Porque é que o token é necessário, se a réplica já se autentica com Ed25519?**
- O Ed25519 prova que quem liga **tem a chave privada** de um par, mas não diz **se esse par deve ser aceite**: qualquer pessoa gera um par em milissegundos.
- O token é a **autorização** do administrador para registar uma chave nova. Sem ele, qualquer um entrava como réplica e recebia chunks (cifrados, mas ocupando lugares de R e falseando a durabilidade).
- Depois do 1.º registo, a chave pública fica em `replicas.txt` e o token deixa de ser preciso.
- **Token intercetado nos 10 min:** o atacante pode registar uma réplica sua com esse token, se o usar antes do dono. A réplica legítima seria então recusada («token já usado»), o que denuncia o roubo, e o administrador pode remover a intrusa com `/replica-remover`.
- **O atacante não consegue:** ler dados (os chunks são cifrados e a `master.key` nunca sai do líder) nem fazer-se passar por uma réplica **já registada**, porque não tem a chave privada dela.
- **Por isso:** o token é de uso único, vive pouco tempo, é entregue fora do hub e só é consumido depois de uma `PROVA` válida.

**2. Porque é que a réplica assina o id e um prefixo junto com o nonce, e não só o nonce?**
- **O id** liga a assinatura a uma identidade. Uma assinatura sobre o nonce, obtida no contexto de `r1`, não pode ser apresentada como `PROVA` de outra identidade.
- **O prefixo `tpf-registo|`** separa domínios: a mesma chave pode vir a assinar outras coisas (por exemplo, respostas a desafios de posse), e sem prefixo uma assinatura feita para outro protocolo podia servir de prova de registo, ou o contrário.
- **O nonce** novo em cada ligação impede repetir a `PROVA` de uma ligação anterior. É o ensaio «PROVA antiga → recusada».

**3. Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?**
- **Exemplo:** a réplica `r1` tem 140 KB livres e a margem é de 64 KB. Dois chunks de 70 KB são selados ao mesmo tempo (o temporizador e uma rajada).
- **Sem atomicidade:**
  1. a thread A escolhe `r1` (140 ≥ 70 + 64);
  2. antes de A reservar, a thread B também lê 140 KB e escolhe `r1`;
  3. as duas reservam, e `r1` fica com 140 KB comprometidos para 140 + 128 KB necessários.
- **Resultado:** os dois `STORE` excedem a quota e um acaba em `QUOTA`, ou ambos cabem sem margem e o próximo falha.
- **Com escolha + reserva atómicas:** B já vê `livre = 70 KB` e escolhe outra réplica. O teste `reserveAndChoose atómica` (16 threads, espaço para 5 chunks) dá exatamente 5 escolhas.

**4. Porque é que a durabilidade exige W_MIN e também a maioria de R? O que muda com R = 5?**
- **A maioria de R** garante que a maior parte das cópias pretendidas existe: com R = 3 são 2, com R = 5 são 3.
- **W_MIN** é um mínimo absoluto, para que um R pequeno nunca deixe um chunk «durável» com uma só cópia. Com R = 1 ou R = 2, a maioria seria 1, e W_MIN = 2 obriga a duas cópias.
- **Com R = 5:** `max(2, 3) = 3`, ou seja, `DURAVEL` só ao 3.º `ACK`.
- **Com W = 1:** um só disco a falhar (ou uma réplica que mentiu) perdia dados já declarados duráveis.
- **Exigir as R confirmações:** a escrita ficaria tão lenta como a réplica mais lenta, e bastava uma réplica em baixo para nenhum chunk ficar `DURAVEL` (menos disponibilidade). Por isso, R confirmações continua a ser o **objetivo**, conseguido com as rondas, mas não é a condição de durabilidade.

**5. Porque é que aqui a maioria não serve para consistência (quórum)?**
- **Com vários escritores**, a maioria de escrita e a de leitura têm de se intersetar para a leitura ver a última versão.
- **Aqui:**
  - há **um único líder** (escritor);
  - os chunks são **imutáveis**: nunca há uma «versão nova» do mesmo chunk;
  - os chunks são **identificados pelo hash do conteúdo**, que qualquer cópia prova ser a certa.
- **Consequência:** não existem versões divergentes para reconciliar, e qualquer cópia com o SHA-256 correto é a cópia. A maioria serve só para **durabilidade** (quantas falhas o chunk aguenta), não para escolher entre valores.

**6. Qual é o efeito de α na distribuição?**
- **O que α controla:** quanto pesa o espaço livre. A probabilidade de uma réplica ser a 1.ª escolha é `livre^α / Σ livre^α`.

  | α | 8 MB | 2 MB | 4 MB | 6 MB |
  |---|---|---|---|---|
  | 0 | ≈25 % | ≈25 % | ≈25 % | ≈25 % |
  | 1 | ≈40 % | ≈10 % | ≈20 % | ≈30 % |
  | 2 | ≈53 % | ≈3 % | ≈13 % | ≈30 % |

  Com α = 0 a distribuição é uniforme, com α = 1 é proporcional, e com α = 2 concentra mais nas réplicas grandes.
- **Com α = 0, o espaço livre ainda conta**, mas só como **filtro**: uma réplica com `livre < tamanho + MARGEM_BYTES` nunca é candidata. Além disso, o livre diminui à medida que as réplicas enchem, e as cheias acabam por sair dos candidatos.

**7. Porque é que a réplica só envia ACK depois de gravar com ATOMIC_MOVE?**
- **O ACK é uma promessa** de que a cópia existe no disco. O líder conta-o para `DURAVEL`, e daí em diante o chunk pode depender dessa cópia.
- **Se o ACK saísse antes:** com uma falha entre o ACK e a gravação, o líder julgava ter uma cópia que não existe.
- **Se a escrita não fosse atómica:** a réplica podia ficar com um `.bin` truncado com o nome certo.
- **Com temporário + fsync + `ATOMIC_MOVE`:** o ficheiro com o nome do chunk ou não existe ou está completo, e o ACK só sai depois disso.

**8. Porque é que o líder usa o id autenticado da ligação, e não o `<id>` do ACK?**
- **O `<id>` da mensagem é só texto**: qualquer réplica autenticada pode escrever lá outro id.
- **Se o líder confiasse nele:** uma réplica maliciosa (ou com um erro) podia confirmar cópias **em nome de outras**, por exemplo `ACK;r1;…` enviado por `rx`. O catálogo diria que `r1` tem o chunk sem `r1` o ter recebido, e o chunk passava a `DURAVEL` com cópias fictícias.
- **O id autenticado** foi provado com a chave privada na `PROVA` daquela ligação, por isso é o único em que se pode confiar.
- **O ensaio 9** mostra-o: `rx` envia `ACK;r1;…` e o ACK é rejeitado (`id-…-diferente-do-da-ligacao`).
