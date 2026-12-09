# TPF · Arquivo distribuído zero-knowledge

Trabalho prático final (Épico 2). Esta pasta tem os projetos do trabalho:

| Projeto | Estado |
|---|---|
| `tpf-lider/` | **Sprint E2-01**: `LeaderBot` com os 7 comandos, validação dos argumentos e respostas provisórias · **Sprint E2-02**: registo durável com LSN, chunks e cifra (secção 6) · **Sprint E2-03**: hub pub/sub, registo e autenticação das réplicas, heartbeats, colocação e escrita replicada (secção 7) · **Sprint E2-04**: reconciliador, manifesto cifrado, `/recuperar`, recuperação total e `ArquivoCheck` (secção 8) |
| `tpf-replica/` | **Sprint E2-03**: `ReplicaService`, a réplica voluntária que guarda chunks cifrados (secção 7) · **Sprint E2-04**: `FETCH`, `DELETE`, `MANIFESTO`, `INVENTARIO?` e `POSSE?` (secção 8) |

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
| `/estado` | todos | — | **E2-03**: estado e ocupação de cada réplica, chunks `SELADO`, `DURAVEL` e subreplicados · **E2-04**: versão do manifesto (no líder e em cada réplica), chunks com < R, = R e > R cópias, reparações em curso |
| `/config r <n>` | `admin-arquivo` | `n` inteiro ≥ 1 (`/config r abc` é recusado) | **E2-04**: altera R em execução; o reconciliador converge |
| `/recuperar <de> <ate>` | todos | inteiros ≥ 1 e `de ≤ ate` (`/recuperar 20 10` é recusado) | **E2-04**: lê os registos **a partir das réplicas**; anexo se forem muitos |
| `/replica-token` | `admin-arquivo` | — | **E2-03**: token de uso único, válido 10 min, em resposta **efémera** |
| `/replica-remover <id>` | `admin-arquivo` | letras, dígitos, `-` e `_`, até 32 | **E2-03**: revoga a chave, desliga a réplica e tira-a da colocação · **E2-04**: as suas cópias saem do catálogo e são repostas noutras |
| `/rajada <n> <intervalo-ms>` | `admin-arquivo` | `n` em 1..100000, intervalo em 0..60000 | **E2-02**: injeta n registos sintéticos |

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
| `tpf-ctl` | líder | todas as réplicas | difusão (E2-04: `MANIFESTO?` e `INVENTARIO?` na recuperação total) |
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
| `HB;<id>;<usados>;<quota>` | a cada `PERIODO_HB_MS`. A quota chega ao líder por aqui (E2-04 acrescenta `;<versaoManifesto>;<enviadoEm>`, secção 8) |
| `INVENTARIO;<id>;<chunkId1>,<chunkId2>,…` | depois de cada ligação autenticada (E2-04: `INVENTARIO;<id>;<pedido>;<n>;<lista>`, secção 8) |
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
- **Chunks antigos:** os que já estavam em `selados/` mas não no catálogo (por exemplo, os do E2-02) entram como `SELADO` sem cópias (evento `CATALOGO`). Desde a E2-04, o reconciliador coloca-os a partir de `selados/`.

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

## 8. Manutenção da replicação, manifesto e recuperação (Sprint E2-04)

```
                ┌──────────────────────────── processo do líder ────────────────────────────┐
 réplicas ◄─────┤ PubSubHub ◄─► Replicador (ACK, encaminha DATA/POSSE/MANIFESTO/INVENTARIO)   │
  (STORE, FETCH,│                  ▲   │                                                       │
   DELETE,      │   Reconciler ────┘   └─► Recovery: FETCH → hash → open → registos            │
   MANIFESTO,   │   (5 s: MORTA, reparar, excesso, POSSE?, INVENTARIO?, manifesto)            │
   POSSE?,      │        │ catálogo ─ Catalog ─ catalogo.txt      desafios.txt ─ Desafios       │
   INVENTARIO?) │        └─► manifesto = catálogo cifrado (ChunkCrypto), versão em manifesto.versao │
                └─────────────────────────────────────────────────────────────────────────────┘
```

O sistema passa a **manter** as R cópias de cada chunk ao longo do tempo e os dados podem ser **recuperados só a partir das réplicas**: um intervalo de LSN com o líder a funcionar (`/recuperar`), ou tudo depois de o líder perder o disco (`recuperarTudo`). As réplicas continuam a guardar só texto cifrado e nunca decifram nada.

### Como usar

- **Arranque normal:** igual à E2-03 (`executar.bat`, `replica.bat <id> ws://<ip>:<porto> <quota> [token]`). O evento `RECONCILIADOR` confirma o período, a versão do manifesto e os desafios carregados.
- **`/recuperar 1 500`:** responde com os registos (anexo `.txt` se forem muitos), as réplicas usadas, as falhas de integridade contornadas e os LSN em falta (por exemplo, os do chunk aberto).
- **`/config r 4`:** o reconciliador repara ou remove cópias até todos os chunks terem 4 (acompanha com `/estado`). O valor não é guardado em disco: no arranque seguinte volta a ser `tpf.r`.
- **Recuperação total:** apaga tudo na pasta do líder **exceto `master.key` e `replicas.txt`** e arranca o líder com as réplicas a correr. O líder deteta que falta o `catalogo.txt`, recolhe os manifestos durante 10 s, reconstrói tudo e escreve `RECUPERADO;<lsnDe>;<lsnAte>;<n>`. Só o faz se também não houver `registos.log` nem `selados/` (nunca apaga um log local).
- **Consola** (`java -jar target/tpf-lider.jar --consola`): `config r <n>` e `recuperar <de> <ate>` além dos comandos da E2-03.
- **Réplica:** na consola da réplica, `pausa <ms>` congela-a (sem `HB` e sem tratar mensagens), como `kill -STOP`/`kill -CONT`, que o Windows não tem.
- **Análise:** `java -cp target/tpf-lider.jar tpf.ArquivoCheck <pastaLider> <pastaReplicas>... [falhas.txt]`.

### Réplicas nos computadores do grupo

O hub escuta em todas as interfaces (`0.0.0.0:<porto>`), por isso cada elemento do grupo corre a réplica no seu computador e liga-se ao IP do líder:

1. **No PC do líder:** `ipconfig` → endereço IPv4 (ex.: `192.168.1.20`). A firewall do Windows tem de deixar entrar o porto do hub; numa consola de administrador:
   ```
   netsh advfirewall firewall add rule name="TPF hub" dir=in action=allow protocol=TCP localport=8766
   ```
2. **Em cada PC do grupo** (só precisa de Java 17+, não de Maven): copiar `target/tpf-replica.jar` e correr
   ```
   java -jar tpf-replica.jar <nome> ws://<IP do líder>:8766 <quotaBytes> <token>
   ```
   com um nome diferente por pessoa e um token de `/replica-token` para cada uma (enviado por mensagem privada). Nas vezes seguintes, sem token.
3. **Rede:** todos na mesma rede local. Redes como a eduroam costumam isolar os clientes (não deixam um portátil ligar a outro); nesse caso, usar o hotspot de um telemóvel, ou uma VPN de grupo como o Tailscale (cada um instala, entra na mesma conta/rede, e usa-se o IP `100.x.y.z` do líder no lugar do IP local).
4. **Relógios:** os tempos que decidem estados (HB, SUSPEITA/MORTA, token, ACK) são todos medidos no líder, por isso relógios desacertados entre computadores não afetam o funcionamento; só o atraso usado para ordenar os `FETCH` fica menos preciso.

Testado com o líder num portátil e a réplica a ligar pelo IP da rede local (`ws://192.168.x.y:<porto>`): `REPLICA … registada`, `LIGADA … autenticada (Ed25519) de /192.168.x.y`.

### Classes

| Classe | Projeto | Papel (E2-04) |
|---|---|---|
| `Wire` | ambos | parâmetros novos e as 9 mensagens novas, cada uma com `encode()` e `decode(String)` (`Fetch`, `Data`, `Delete`, `Manifesto`, `PedidoManifesto`, `PedidoInventario`, `Inventario`, `PedidoPosse`, `Posse`) |
| `Reconciler` | líder | `ronda()` a cada `RECONCILIACAO_MS`: MORTA, `repararSubreplicados`, `removerExcesso`, `desafiarPosse`, anti-entropia, `publicarManifesto`; `onInventario` |
| `Recovery` | líder | `obter`/`pedirChunk` (FETCH ordenado por tempo de resposta), `recuperar(de, ate)`, `recuperarTudo()`, `escolher` (versão do manifesto) |
| `Desafios` | líder | `desafios.txt`: desafios de posse pré-calculados, de uso único |
| `Catalog` | líder | R alterável, `paraManifesto`/`deManifesto`, `adicionarReplica`, `removerReplica`, `chunksEntre`, `copiasNaoMortas`, `substituir` |
| `HeartbeatMonitor` | líder | atraso médio dos últimos `HB` e período de graça no arranque |
| `ArquivoCheck` | líder | análise a posteriori: 6 secções (+ tempo até `DURAVEL`) |
| `RecuperacaoTeste`, `EnsaiosE204` | líder | 36 testes sem rede; ensaios 11(a)–(f) e falhas 1–6 com processos reais |
| `Recuperar` | líder | texto da resposta a `/recuperar` (Discord e consola) |
| `ReplicaService` | réplica | `FETCH`, `DELETE`, `MANIFESTO`, `MANIFESTO?`, `INVENTARIO?`, `POSSE?`, `HB` com versão, comando `pausa` |

### Parâmetros

| Constante | Propriedade | Valor |
|---|---|---|
| `RECONCILIACAO_MS` | `tpf.reconciliacao` | 5000 |
| `MANIFESTO_MS` | `tpf.manifesto` | **30000** (justificação abaixo) |
| `ESPERA_MANIFESTO_MS` | `tpf.esperaManifesto` | 10000 |
| `REPARACOES_POR_RONDA` | `tpf.reparacoes` | 20 |
| `DESAFIOS_POR_CHUNK` | — | 8 |
| `DESAFIO_BYTES` | — | 1024 |

Os da E2-03 mantêm-se (R 3, W_MIN 2, α 1, HB 2 s, SUSPEITA 6 s, MORTA 10 s, ACK_TIMEOUT 4 s, SELAGEM 5 s, chunk 64 KB, padding 4 KB, margem 64 KB).

**Porquê `MANIFESTO_MS` = 30 s.** O manifesto já é publicado **sempre que o catálogo muda** (verificado em cada ronda, a cada 5 s), por isso o período só serve para o caso em que nada muda: refrescar uma réplica que perdeu uma versão. Esse caso também já é coberto de outra forma: uma réplica que se (re)liga recebe logo o manifesto mais recente. Um período curto gastaria uma cifra e um envio a todas as réplicas a cada poucos segundos sem informação nova; um muito longo deixaria uma réplica com uma versão antiga durante muito tempo se uma entrega falhasse. 30 s é 6 rondas do reconciliador, a mesma ordem de grandeza da janela de reparação.

### Mensagens novas

```
FETCH;<pedido>;<chunkId>                                               líder → tpf-r-<id>
DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>  réplica → tpf-lider
DELETE;<chunkId>                                                        líder → tpf-r-<id>
MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>       líder → tpf-r-<id> | réplica → tpf-lider
MANIFESTO?;<pedido>                                                     líder → tpf-ctl
INVENTARIO?;<pedido>                                                    líder → tpf-r-<id> | tpf-ctl
INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...               réplica → tpf-lider   (espontâneo: pedido "0")
POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>                líder → tpf-r-<id>
POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>                       réplica → tpf-lider
HB;<replica>;<usados>;<quota>;<versaoManifesto>;<enviadoEm>             réplica → tpf-lider   (E2-03 + 2 campos)
```

- `<pedido>` é gerado pelo líder (`f12`, `p7`, `m3`, `i5`) e associa a resposta ao pedido; uma resposta atrasada (pedido já resolvido) é descartada.
- O hub só entrega `HB`, `INVENTARIO`, `DATA` e `POSSE` se o campo `<replica>` for o **id autenticado da ligação** (senão `ERRO` e a mensagem é descartada). O `ACK` continua a ser verificado no `Replicador`, com `ACK-REJEITADO`, como na E2-03.
- `<enviadoEm>` deixa o líder medir o atraso dos últimos heartbeats (média móvel, peso 0,3) e pedir cada chunk primeiro à réplica mais rápida.

### Réplica

- **`FETCH`** → `DATA` com o `.bin` e os campos do `.hdr` tal como estão. A réplica **não verifica nem corrige**: quem verifica é o líder. Sem o chunk, não responde.
- **`DELETE`** → apaga `.bin` e `.hdr`, desconta em `usados`, regista `REMOVIDO`.
- **`MANIFESTO`** → guarda a mensagem em `dados-<id>/manifesto.bin` **só se a versão for superior** à guardada (temporário + `ATOMIC_MOVE`). A versão passa a ir no `HB` e aparece no `/estado`.
- **`MANIFESTO?`** → responde com o `manifesto.bin` (se existir). **`INVENTARIO?`** → `INVENTARIO` com os chunks presentes (só nomes de 64 hex com `.bin` e `.hdr`; o `manifesto.bin` não conta).
- **`POSSE?`** → `SHA-256(nonce || bytes[inicio, inicio+comprimento[)` do `.bin`; sem o chunk não responde.
- Todas as operações em disco (`STORE`, `FETCH`, `DELETE`, `MANIFESTO`, inventários, `POSSE?`) correm na mesma thread (`disco`), por ordem de chegada: um inventário nunca é gerado a meio de um `STORE`.

### Catálogo e manifesto

- **Formato do manifesto em claro** (escolhido pelo grupo): `TPFM;1;<versao>;<n>\n` seguido das `n` linhas do `catalogo.txt`, com padding de `0x00` até um múltiplo de `PAD_BYTES`. É cifrado com `ChunkCrypto.seal` (mesmo HKDF, AES-256-GCM e `aad`), e o seu `chunkId` é o hash do texto cifrado.
- **A versão vai dentro e fora.** A de fora (na mensagem) só serve à réplica para decidir o que guarda. O líder só confia na de dentro, autenticada pela tag GCM: um manifesto com a versão de fora alterada é recusado (`versão exterior … diferente da autenticada`).
- **Versão persistida** em `manifesto.versao`. Depois de uma recuperação total, a seguinte é **superior à mais alta vista** nas respostas (senão as réplicas rejeitariam as novas).
- **Cópias que contam para R:** as confirmadas em réplicas **não `MORTA`** (`VIVA` e `SUSPEITA`, `Catalog.copiasNaoMortas`).
- **Réplica `MORTA`:** o reconciliador retira as suas cópias do catálogo (evento `MORTA;<id> (n cópias retiradas)`), como na tabela da Figura 4 em t = 50. Se regressar, o `INVENTARIO` volta a acrescentá-las e o excesso é removido.
- **`DURAVEL` não regride:** perder cópias não tira o estado (é um facto sobre o passado); o que falta mede-se por «< R».

### Reconciliador (`Reconciler.ronda`, a cada 5 s)

0. **MORTA:** as cópias da réplica saem do catálogo.
1. **`repararSubreplicados`:** cópias não `MORTA` < R → `SUBREPLICADO` (uma vez, ao entrar) e fila de prioridade com **menos cópias primeiro** (empate: LSN mais antigo); até `REPARACOES_POR_RONDA`. Destino com `reserveAndChoose`, excluindo quem já tem o chunk. Bytes de `selados/` (se o hash ainda conferir) ou de `FETCH` a uma réplica viva, **verificados** (hash e tag GCM) antes de serem reenviados. `STORE`, e o `ACK` segue o caminho da E2-03. Evento `REPARACAO;<chunkId>;<origem>;<destino>` (origem `lider` ou a réplica do `FETCH`).
2. **`removerExcesso`:** > R → `EXCESSO`; `DELETE` às réplicas `VIVA` com **menos espaço livre** até restarem R; `REMOVIDO`.
3. **`desafiarPosse`:** **um** `POSSE?` por ronda, chunk e réplica `VIVA` ao acaso, com um desafio ainda não usado. Resposta errada → `POSSE_FALHOU`, a cópia sai do catálogo e é apagada na réplica (senão o inventário seguinte voltava a contá-la), e a ronda seguinte repara. Sem resposta em `ACK_TIMEOUT_MS`: `POSSE_FALHOU` só se a réplica continuou a mandar `HB` depois do desafio; se também deixou de os mandar, o resultado é `POSSE-INCONCLUSIVO` e quem decide é o detetor de falhas (uma réplica suspensa uns segundos não perde as cópias).
4. **Anti-entropia:** um `INVENTARIO?` por ronda, rodando pelas réplicas `VIVA`. Assim, chunks apagados numa réplica que nunca se desligou também são detetados (`INVENTARIO-EM-FALTA`).
5. **`publicarManifesto`:** se o catálogo mudou desde o último, ou a cada `MANIFESTO_MS`: serializa, cifra, versão+1, `MANIFESTO` a todas as `VIVA`; evento `MANIFESTO;<versao>;…`. Uma réplica que se liga recebe o mais recente.

**`onInventario(replica, chunkIds)`:** acrescenta as cópias de chunks conhecidos que não estavam registadas, retira as que o catálogo lhe atribuía e ela já não tem, e envia `DELETE` dos chunks que o catálogo não conhece; `REGRESSO` se a réplica estava `MORTA`.

**Período de graça no arranque.** Uma réplica de `replicas.txt` sem nenhum `HB` desde o arranque do líder fica `SUSPEITA` (e não `MORTA`) durante `MORTA_MS + BACKOFF_MAX_MS` = 40 s: depois de um reinício do líder, as réplicas podem demorar até 30 s a voltar (backoff), e declará-las `MORTA` logo provocaria a reparação de todos os chunks.

### Desafios de posse (`desafios.txt`)

`chunkId;inicio;comprimento;nonce;esperado`. Na selagem (e quando a recuperação obtém e verifica os bytes de um chunk), o líder escolhe 8 intervalos aleatórios de 1024 bytes, um nonce de 16 bytes para cada, e guarda `esperado = SHA-256(nonce || bytes)`. Um desafio usado sai do ficheiro e nunca se repete.

### Recuperação

- **Parcial (`Recovery.recuperar`):** `chunksEntre(de, ate)` → para cada chunk, as réplicas não `MORTA` que o têm, **da mais rápida para a mais lenta**; `FETCH`, espera `DATA` até `ACK_TIMEOUT_MS`; **`SHA-256(dados) = chunkId` antes de decifrar**, depois `ChunkCrypto.open`. Falha → `INTEGRIDADE;<chunkId>;<replica>;<motivo>`, cópia retirada e apagada, réplica seguinte; sem resposta → réplica seguinte, sem `INTEGRIDADE`. Ordena por LSN e indica os LSN em falta. **Não lê `selados/` nem `registos.log`.**
- **Total (`Recovery.recuperarTudo`):** trinco → `master.key` → hub → `MANIFESTO?` em `tpf-ctl` repetido a cada 2 s durante 10 s → `escolher` (versão mais alta que autentica) → `deManifesto` → `INVENTARIO?` em `tpf-ctl` e `aplicarInventario` de todos os inventários recebidos → `pedirChunk` de todos → `selados/`, `registos.log` e `catalogo.txt` reescritos de forma atómica → `RECUPERADO` → o `Arquivo` abre e retoma no LSN seguinte. Os chunks recuperados ganham desafios de posse novos.
- **Chunks fora do manifesto.** Um chunk que um inventário mostra mas o manifesto escolhido não conhece (selado depois da última versão) não é apagado logo: o líder pede-o, e se o hash e a tag GCM autenticarem (só o líder tem a chave, por isso uma réplica não o consegue fabricar) reintegra-o no catálogo com o intervalo de LSN lido de dentro (evento `RECUPERADO-FORA-DO-MANIFESTO`). Só o que não autentica é apagado.

**Janela de durabilidade.** Um registo escrito em *t* fica `DURAVEL` no máximo em *t* + `SELAGEM_MS` + `ACK_TIMEOUT_MS` = *t* + 9 s (sem contar transmissão). Se o disco do líder se perder nesse intervalo, perde-se: os do chunk aberto («nunca selados») e os selados ainda sem 2 ACK. Medido nos ensaios: ver a secção 13.

### Sincronização entre threads

**Threads:** JDA; callbacks do WebSocket (ACK, HB, INVENTARIO, DATA, POSSE); `selagem`; `replicacao` (colocação inicial, fim de ronda, estados a cada 500 ms); `reconciliador`; `recuperar` (uma por `/recuperar`); `rajada`.

| Estrutura partilhada | Usada por | Proteção |
|---|---|---|
| `Catalog` | Replicador (ACK), Reconciler, Recovery, `/estado` | métodos `synchronized`; `copiasNaoMortas` copia sob o monitor e só depois consulta o registo |
| `ReplicaRegistry` | WebSocket (HB), Replicador, Reconciler, Recovery, `/estado` | métodos `synchronized`; escolha + reserva numa só secção |
| `Replicador` (colocações e reparações em curso, STORE enviados) | replicação, WebSocket (ACK), Reconciler | métodos `synchronized`; **o Reconciler decide com este monitor** |
| `Desafios` | Replicador (selagem), Reconciler, Recovery | métodos `synchronized` |
| `Reconciler.posses`, `Recovery.fetches` | reconciliador / recuperação e WebSocket (respostas) | `ConcurrentHashMap` (pedido → resposta) |
| `Recovery.manifestos`, `Reconciler.guardados` | WebSocket e recuperação total | `CopyOnWriteArrayList` / `ConcurrentHashMap` |

**O reconciliador nunca lê o catálogo a meio de um `ACK`.** O `ACK` é processado em `Replicador.onAck`, que é `synchronized` e faz `cat.confirmar` com esse monitor seguro. O reconciliador toma todas as decisões de reparação, excesso e inventário dentro de `synchronized (rep)`, e regista a reparação em curso (`enviarReparacao`) antes de sair. Logo, ou vê a cópia já confirmada, ou o `ACK` só é processado depois de a decisão (e o registo da reparação) estar tomada; além disso salta os chunks com colocação ou reparação em curso (`Replicador.ocupado`). O `FETCH` (que espera pela rede) é feito fora do monitor, e a seguir volta-se a contar as cópias antes de enviar. A ordem dos monitores continua `Replicador → ReplicaRegistry/Catalog/Desafios`, e estes nunca chamam ninguém: não há espera circular.

### Falhas introduzidas (só para os ensaios)

| Falha | Como se ativa |
|---|---|
| 1. Reserva desativada | líder `-Dtpf.falha=semReserva` |
| 2. `chunkId` sobre o texto em claro | líder `-Dtpf.falha=idClaro` |
| 3. `ACK` antes de gravar e terminar | réplica `-Dtpf.falha=ackAntes` |
| 4. Reconciliador só conta `VIVA` | líder `-Dtpf.falha=soVivas` + `pausa 10000` na réplica |
| 5. `recuperarTudo` aceita o primeiro manifesto | líder `-Dtpf.falha=primeiroManifesto` |
| 6. `nonce` fixo a zero | líder `-Dtpf.falha=nonceFixo` |

### Ensaios

```
java -jar target/tpf-lider.jar --teste                     # 21 + 24 + 23 + 36 testes sem rede
cd <pasta de trabalho>
java -Dtpf.porto=8770 -cp tpf-lider.jar tpf.EnsaiosE204 tpf-lider.jar tpf-replica.jar [a b c d e f f1 … f6]
```

Cada ensaio corre numa pasta própria (`e204-<nome>-…`), com o líder em `--consola` e as réplicas como processos reais; as falhas são `destroyForcibly` (o `kill -9` do Windows) e `pausa <ms>`. Antes de apagar o disco do líder, o `registos.log` e os eventos vão para `referencia/`, que o `ArquivoCheck` usa como execução de referência. Resultados em [RELATORIO-E2-04.md](RELATORIO-E2-04.md).

### Secção 13 · Valores medidos

Corrida completa de `EnsaiosE204` (55 verificações, 0 falhas), com 4 réplicas A 8 MB, B 2 MB, C 4 MB, D 6 MB, R = 3, α = 1, salvo indicação. Chunks de 8 KB em 11(b)–(f) (64 KB em 11(a)) para que os ensaios durem minutos. Em 11(b) as quotas estão à escala 1:10 (800/200/400/600 KB) e a margem é de 8 KB. Pormenores em [RELATORIO-E2-04.md](RELATORIO-E2-04.md).

| Métrica | Valor |
| --- | --- |
| Tempo de um registo até `DURAVEL` (médio / máximo, s) | 1,1 / 5,2 (médias por ensaio de 0,5 a 2,7 s; o máximo é um registo à espera da selagem por tempo, 5 s) |
| Volume guardado até ao primeiro `SUBREPLICADO`: α = 0 / 1 / 2 (MB, escala 1:10) | 0,39 / 0,50 / 0,52 |
| Desvio-padrão da ocupação relativa no fim de 11(b): α = 0 / 1 / 2 (pontos percentuais) | 23,3 / 10,7 / 10,8 |
| Início da reparação após a falha de uma réplica (mínimo / médio / máximo, s) | 11,9 / 11,9 / 11,9 (= momento em que fica `MORTA`; a 1.ª `REPARACAO` sai na mesma ronda) |
| Duração da reparação, de `MORTA` ao último `ACK` (s) | 0,1 / 2,1 / 5,6 (3, 17 e 31 chunks; 31 > 20 por ronda obriga a 2 rondas) |
| Convergência após `/config r` (2 / 4 / 3, s) | 3,8 / 5,6 / 4,8 |
| Parte dos chunks novos recebida pela réplica E em 11(d) (%) | 67 (6 de 9) |
| Chunks com número de cópias diferente de R no fim de cada ensaio | 0 em 11(a), (c), (d), (e), (f); 11(b) termina de propósito no primeiro `SUBREPLICADO` (2 / 5 / 2 chunks com < R) |
| Ocorrências de texto em claro nas pastas das réplicas | 0 em todos os ensaios e falhas |

| Cenário (ensaio) | Escritas aceites durante a falha? | Menor número de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição sem intervenção? |
| --- | --- | --- | --- | --- | --- |
| Falha de uma réplica (c) | sim (a rajada continuou; chunks novos para as outras 3) | 2 | 0 | detetor de falhas: `MORTA` a +11,9 s; reconciliador repara na mesma ronda | sim; no regresso, `INVENTARIO` + `EXCESSO`/`DELETE` (3, 17 e 31 cópias) |
| Perda do disco do líder (e) | não (sem líder não há escritas) | 3 (as réplicas não foram afetadas) | 22 (LSN 162–183, todos do chunk aberto; 0 selados sem `DURAVEL`; 0 duráveis) | o líder novo no arranque (falta `catalogo.txt`); `RECUPERADO;1;161;161` | sim (`recuperarTudo`, retoma no LSN 162) |
| Manifesto antigo numa réplica (e) | — | 3 | 0 duráveis | `recuperarTudo`: `MANIFESTO-IGNORADO v1 de B (inferior a v5)` | sim, aceite a v5 |
| Byte alterado (f) | sim | 2 (de facto) | 0 | **não detetado em 3 min** nesta corrida: `/recuperar` leu todos os chunks de A, e os desafios (1 KB de 8 KB, um por ronda) não calharam nesse byte. Numa corrida anterior foi `INTEGRIDADE` a +0,3 s, reposta a +2,1 s | só depois de detetado |
| Chunks trocados (f) | sim | 2 | 0 | um por `POSSE_FALHOU` a +16,3 s (reposto a +26,4 s); o outro não foi desafiado em 3 min (numa corrida anterior: `INTEGRIDADE` a +0,1 s) | sim, os detetados |
| Chunks apagados sem falha do processo (f) | sim | 2 | 0 | `INVENTARIO-EM-FALTA` (anti-entropia) a +1,2 s, os três | sim, a +6,2 s |

**Falhas introduzidas** (cada uma com o código correto reposto entre elas):

| Falha introduzida | Lado onde surgiu | Detetada por `ArquivoCheck`? | O que permitiu concluir |
| --- | --- | --- | --- |
| Reserva de espaço desativada, `/rajada 200 0` com chunks de 1 KB¹ | réplica: `STORE` recusados por `QUOTA` (26, contra 0 com o código correto) | sim, secção 3 (recusas por `QUOTA` por réplica) | sem reserva, várias escolhas seguidas veem o mesmo espaço livre e excedem a quota; a escolha e a reserva têm de ser atómicas |
| `chunkId` sobre o texto em claro | réplica: todos os `STORE` recusados (hash ≠ id); líder: 0 `DURAVEL` | sim, secção 2 (todos os chunks com 0 cópias) | só o hash do cifrado é verificável por quem não tem a chave; com o do claro, o id revelaria conteúdos iguais |
| Réplica que publica `ACK` antes de gravar e termina | líder: o catálogo conta uma cópia que não existe | sim, secção 2 (catálogo difere das pastas em 1 chunk; 0 depois da reparação) | o `ACK` é uma promessa: tem de sair só depois do `ATOMIC_MOVE`; aqui o erro só se corrige porque a réplica morreu e foi declarada `MORTA` |
| Reconciliador que só conta `VIVA`, réplica suspensa 10 s (`MORTA_MS` = 30 s) | líder: 5 `REPARACAO` durante a suspensão e 2 `REMOVIDO` no regresso (0 e 0 com o código correto) | não diretamente (termina com R cópias); vê-se nos eventos | contar `SUSPEITA` evita tráfego inútil em reinícios curtos |
| `recuperarTudo` aceita o primeiro manifesto (manifesto antigo em A, B, C; D atrasada 5 s) | líder: aceitou a v1 de C (0 chunks) em vez da v4 de D | não (0 perdidos) | o catálogo ficou vazio e os 11 chunks só foram salvos porque os inventários os mostraram e a recuperação os abre (`RECUPERADO-FORA-DO-MANIFESTO`); uma réplica que só voltasse depois teria os seus chunks apagados como desconhecidos |
| `nonce` fixo a zero | líder (cifra): todos os `.hdr` com o mesmo nonce | **não** (0 texto em claro, tudo com R cópias) | o `ArquivoCheck` procura texto em claro, não reutilização de nonces. Aqui a DEK é diferente por chunk (salt aleatório no HKDF), por isso o mesmo nonce não repete o par (chave, nonce); com a mesma chave, dois chunks revelariam o XOR dos claros e permitiriam forjar tags GCM |

¹ Com o `/rajada 200 10` do enunciado e chunks de 8 KB, a falha não se manifestou em localhost: o `ACK` chega em milissegundos, antes da escolha seguinte, e o `ACK` atualiza `usados` (`confirmarReserva`). A janela em que a reserva importa é entre a escolha e o `ACK`; com chunks de 1 KB a ~70 por segundo, várias escolhas caem nessa janela.

### Questões de reflexão (E2-04)

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis?**
- Cada réplica tem um **subconjunto diferente** de chunks, com nomes que são hashes e conteúdo opaco: nenhuma sabe que chunks existem no total, que LSN tem cada um, nem onde estão os outros.
- O catálogo é a única coisa que liga *chunk → intervalo de LSN → réplicas*. Com ele, recuperar é pedir a quem tem; sem ele, só restaria pedir tudo a todas e decifrar às cegas, sem nunca saber se falta algum chunk (um chunk perdido em todas as réplicas não deixaria rasto) nem a que intervalo pertence cada um sem o abrir.
- Por isso o catálogo é tão crítico como a master key e é replicado como **manifesto** em **todas** as réplicas (não só em R): basta uma sobreviver.

**2. Na Figura 4, o que acontece a c1 quando A regressa com o manifesto v1? Porque é v1 ignorado?**
- O `INVENTARIO` de A volta a pôr A nas cópias de c1, que fica com 4 (> R). O reconciliador regista `EXCESSO` e apaga a cópia da réplica **com menos espaço livre** (B). A cópia de A é aceite porque o id é o hash do conteúdo: uma cópia antiga de c1 *é* c1.
- O v1 é ignorado porque `Recovery.escolher` percorre as respostas da versão mais alta para a mais baixa e fica com a **primeira que autentica** (v2). O ensaio 11(a) mostra-o: `MANIFESTO-IGNORADO v3 de A (inferior a v5)`.
- Uma réplica **não consegue forjar** um manifesto: não tem a master key, e qualquer byte alterado falha o hash (antes de decifrar) ou a tag GCM. Também não consegue promover um manifesto antigo mudando o número à vista: a versão que conta está dentro do texto cifrado (teste «versão à vista alterada é recusada»). O que pode fazer é devolver um antigo, e escolher o máximo entre **todas** as respostas é o que protege disso (Falha 5).

**3. Que informação dá o manifesto v3 a uma réplica que o guarda?**
- Só bytes AES-256-GCM com uma DEK derivada da master key (que a réplica não tem), com padding até 4 KB. A réplica vê: a versão (à vista), o tamanho aproximado do catálogo (em blocos de 4 KB) e a frequência com que muda.
- Não vê LSN, autores, textos, nomes de chunks nem quem guarda o quê. O `ArquivoCheck` confirma 0 ocorrências de texto em claro nas pastas das réplicas, incluindo o `manifesto.bin`.

**4. Porque é o `chunkId` calculado sobre o texto cifrado e não sobre o texto em claro? (Falha 2)**
- Com o hash do cifrado, **quem não tem a chave consegue verificar**: a réplica confirma o que recebe (`STORE`), e o líder confirma o que lhe devolvem antes de decifrar.
- Com o hash do claro (Falha 2), a réplica calcula o hash dos bytes que recebe, que nunca coincide com o id: **recusa todos os `STORE`** e nenhum chunk fica `DURAVEL` (medido). E o *zero-knowledge* perdia-se: o id passaria a ser uma impressão digital do conteúdo, dois chunks iguais teriam o mesmo id, e quem suspeitasse de um conteúdo podia confirmá-lo calculando o hash.

**5. Onde estão, no código, o `aad`, a verificação do hash antes de decifrar e a escolha da versão mais alta?**
- `aad`: [ChunkCrypto.java:90](tpf-lider/src/main/java/tpf/ChunkCrypto.java#L90) (`"tpf-v1" | versão | salt | nonce`), usado na cifra (linha 35) e na decifra (linha 64).
- Hash antes de decifrar: [Recovery.java:134](tpf-lider/src/main/java/tpf/Recovery.java#L134) (chunks, antes do `ChunkCrypto.open` da linha 138) e [Recovery.java:323](tpf-lider/src/main/java/tpf/Recovery.java#L323) (manifestos, antes do `open` da linha 327); o próprio `ChunkCrypto.open` volta a verificá-lo primeiro.
- Versão mais alta: [Recovery.java:305-317](tpf-lider/src/main/java/tpf/Recovery.java#L305-L317) (`escolher`: ordena por versão decrescente e devolve a primeira que `abrirManifesto` aceita; com a Falha 5 não ordena).

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?**
- O reconciliador podia contar 2 cópias quando o `ACK` da 3.ª já estava a ser aplicado, e reparar um chunk que já tem R: um `STORE` a mais, espaço reservado à toa e, na ronda seguinte, `EXCESSO` e `DELETE`.
- Evitado porque as decisões do reconciliador são tomadas **com o monitor do `Replicador`**, o mesmo que `onAck` segura enquanto chama `cat.confirmar`; a reparação fica registada (`enviarReparacao`) antes de o monitor ser libertado, e os chunks com colocação ou reparação em curso são saltados.

**7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? (Falha 4)**
- As réplicas são máquinas de voluntários (portáteis): reinícios e cortes de rede de segundos são frequentes. Reparar a cada um copiaria todos os chunks dessa réplica e, quando ela voltasse, apagaria as cópias a mais: o dobro do tráfego, sem ganho.
- No ensaio da Falha 4, com uma suspensão de 10 s, o código correto faz **0 reparações**; contando só as `VIVA`, há reparações durante a suspensão e `REMOVIDO` (excesso) no regresso (valores na secção 13). O custo da escolha certa é aceitar R − 1 cópias durante a janela de reparação.

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`?**
- O líder foi terminado à força a meio de `/rajada 300 100`, com o último `REGISTO` no LSN 183. A recuperação total escreveu `RECUPERADO;1;161;161`.
- Perderam-se **22 registos (LSN 162–183)**, todos **nunca selados**: estavam no chunk aberto (≈ 2,2 s de registos a 10 por segundo, abaixo dos 5 s de `SELAGEM_MS`). Selados sem `DURAVEL`: 0. Duráveis perdidos: 0 (`ArquivoCheck`, secção 1, contra a execução de referência).
- Coincide com a janela de durabilidade: tudo o que se perdeu foi escrito há menos de `SELAGEM_MS + ACK_TIMEOUT_MS` ≈ 9 s, e nada do que tinha chegado a `DURAVEL`.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
- O líder só tem os bytes de um chunk em certos momentos (selagem, ou depois de um `FETCH` verificado); depois pode apagá-los de `selados/`. Pré-calcular `SHA-256(nonce || bytes)` permite desafiar mais tarde sem os bytes.
- O nonce só é revelado no próprio desafio, por isso uma réplica não pode guardar só respostas para desafios futuros (nem só o hash do chunk: o desafio é sobre um intervalo aleatório com um nonce novo).
- Depois de revelado, porém, a réplica podia guardar aquela resposta e apagar os bytes: um desafio usado **sai do ficheiro e nunca se repete**. Por isso esgotam-se (8 por chunk, um por ronda): o líder tem de os renovar quando volta a ter os bytes (fazemo-lo na recuperação).

**10. A recuperação depende de um único líder. Que problema surge ao substituí-lo por um conjunto de candidatos com a master key?**
- A eleição das fichas anteriores (RAFT, termos) resolve *quem* escreve, mas a master key passa a existir em várias máquinas: mais superfície de ataque, e uma máquina comprometida decifra tudo.
- Dois líderes em partições diferentes podiam publicar manifestos **com a mesma versão e conteúdo diferente**; a regra «versão mais alta» deixa de chegar: seria preciso o termo na versão (termo, contador) e só aceitar escritas com quórum.
- Partilhar a chave com segurança exigiria mecanismos que estão fora do âmbito (partilha de segredo, rotação de chaves).
