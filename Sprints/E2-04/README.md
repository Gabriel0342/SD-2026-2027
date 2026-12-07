# TPF — Sprint E2-04: manutenção, manifesto e recuperação

Este projeto parte do E2-03 e mantém o líder como único detentor da `master.key`
e dos registos em claro. As réplicas guardam chunks e manifestos cifrados; não
desencriptam nem recebem o catálogo em claro.

## Executar

Requisitos: JDK 17+ e Maven. Executar os comandos a partir de `Sprints/E2-04`.

1. Criar `.env` com `DISCORD_BOT_TOKEN` e iniciar o líder:

   ```powershell
   mvn -pl tpf-lider compile
   mvn -pl tpf-lider exec:java
   ```

2. Em `#arquivo`, um administrador com o papel `admin-arquivo` executa
   `/replica-token`. Usar um token por réplica no primeiro arranque:

   ```powershell
   mvn -pl tpf-replica compile
   mvn -pl tpf-replica exec:java "-Dexec.args=replica-a ws://localhost:8765 8388608 TOKEN"
   ```

   Nos arranques seguintes, omitir `TOKEN`. Cada réplica grava os seus dados
   em `dados-<id>/` (ou na pasta definida por `-Dtpf.pasta`).

3. Testes locais: `mvn -pl tpf-lider test`. Verificação do armazenamento
   cifrado local: `mvn -pl tpf-lider exec:java -Dexec.mainClass=tpf.SealedCheck`.

4. Análise offline, sem alterar os dados:

   ```powershell
   mvn -pl tpf-replica exec:java "-Dexec.mainClass=tpf.ArquivoCheck" "-Dexec.args=C:\dados\lider C:\dados\replica-a C:\dados\replica-b C:\dados\falhas.txt"
   ```

## Protocolo E2-04

As mensagens são UTF-8 separadas por `;`; bytes binários são Base64. O hub
continua a validar a identidade autenticada da réplica antes de encaminhar
qualquer resposta para `tpf-lider`.

| Mensagem | Direção | Função |
|---|---|---|
| `HB;<replica>;<hb>;<quota>;<usados>;<nChunks>;<versaoManifesto>` | réplica → líder | heartbeat a cada `PERIODO_HB_MS`; `<hb>` é o instante de envio (ms) |
| `FETCH;<pedido>;<chunkId>` | líder → `tpf-r-<id>` | pede um chunk cifrado |
| `DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | réplica → líder | responde ao FETCH |
| `DELETE;<chunkId>` | líder → réplica | remove `.bin` e `.hdr` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | líder → réplica / réplica → líder | publica ou devolve o manifesto cifrado |
| `MANIFESTO?;<pedido>` | líder → `tpf-ctl` | solicita o manifesto guardado |
| `INVENTARIO?;<pedido>` | líder → réplica / `tpf-ctl` | solicita os chunks presentes |
| `INVENTARIO;<replica>;<pedido>;<n>;<chunkId,...>` | réplica → líder | lista o inventário |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | líder → réplica | desafia uma cópia |
| `POSSE;<replica>;<pedido>;<sha256>` | réplica → líder | prova `SHA-256(nonce || bytes)` |

O `<pedido>` associa respostas a pedidos ativos; respostas atrasadas são
ignoradas. Após cada autenticação, as réplicas enviam o inventário e o
manifesto guardado, se existir.

## Manutenção e manifesto

O `Reconciler` corre num executor próprio, pela seguinte ordem:

1. Conta as cópias em réplicas `VIVA` ou `SUSPEITA` (nunca `MORTA`), prioriza
   chunks com menos cópias e repara até `REPARACOES_POR_RONDA`. Usa `selados/`
   quando disponível; caso contrário faz `FETCH` e verifica o SHA-256 antes de
   reenviar `STORE`. Cada `STORE` de reparação regista
   `REPARACAO;<chunkId>;<origem>;<destino>`, em que a origem é `selados` ou a
   réplica que respondeu ao `FETCH` e o destino é a réplica que recebe a cópia.
2. Remove cópias acima de R, primeiro das réplicas com menos espaço livre.
   Inventários incorporam cópias conhecidas e provocam `DELETE` das desconhecidas.
3. Usa um desafio de posse pré-calculado, de utilização única, por ronda.
   `desafios.txt` contém `chunkId;inicio;comprimento;nonce;esperado`; os nonces
   consumidos ficam registados em `desafios-usados.txt`.
4. Publica uma nova versão do manifesto sempre que o catálogo muda ou quando
   expira o intervalo periódico. A versão atual fica em `manifesto.version`.

Os estados das réplicas seguem a Figura 3 do enunciado: `SUSPEITA` sem heartbeat
durante 3 × `PERIODO_HB_MS` (6 s) e `MORTA` sem heartbeat durante `MORTA_MS`
(30 s). Cada transição regista o evento `SUSPEITA` ou `MORTA` com o id da
réplica; o regresso de uma réplica `MORTA` regista `REGRESSO`.

O catálogo mantém o formato de texto do E2-03:

```text
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
```

O manifesto é o formato binário versionado `TPFM`: magic `0x5450464d`,
versão de formato (inteiro), número de entradas, seguido por cada entrada:
`chunkId` (`writeUTF`), LSN inicial/final e tamanho (`long`), número de réplicas
(`int`), IDs (`writeUTF`) e estado (`writeUTF`). O catálogo é cifrado pelo
mesmo `ChunkCrypto` AES-256-GCM/HKDF dos chunks; o identificador é o SHA-256 do
cifrado. `tpf.manifesto=60000` ms limita publicações periódicas mesmo sem
alterações; uma alteração ao catálogo publica imediatamente na ronda seguinte.

## Recuperação

`/recuperar <de> <ate>` seleciona os chunks sobrepostos no catálogo e lê apenas
das réplicas. Pede cada chunk primeiro à réplica não `MORTA` com menor tempo de
resposta nos últimos heartbeats: o `HeartbeatMonitor` guarda, para os últimos 5
heartbeats, a diferença entre o instante de chegada e o `<hb>` (instante de
envio). Os ensaios correm na mesma máquina, como pede o enunciado, pelo que os
relógios são comparáveis. Verifica o hash antes da autenticação GCM, contorna
cópias corrompidas e devolve os registos ordenados por LSN. Registos
indisponíveis são indicados como LSN em falta; `selados/` e `registos.log` não
são fontes desta recuperação.

A recuperação total corre quando o líder arranca com `master.key` e
`replicas.txt` mas sem `catalogo.txt`. O líder cria um `catalogo.txt` vazio logo
no primeiro arranque: reiniciar antes da primeira selagem, ou arrancar com uma
`master.key` criada à mão, é um arranque normal e não uma recuperação. A
recuperação solicita manifestos, valida o hash e a tag GCM, escolhe a versão
autenticada mais alta, incorpora inventários, recupera todos os chunks e
reescreve atomicamente `catalogo.txt` e `registos.log`. A numeração recomeça
após o último LSN recuperado.

Registos ainda no chunk aberto ou sem ACK de durabilidade podem perder-se: com
as predefinições, a janela indicada é aproximadamente
`SELAGEM_MS + ACK_TIMEOUT_MS = 9 s`. Por isso, um chunk que nenhuma réplica
devolva não interrompe a recuperação: fica registado em `ERRO` e é retirado do
catálogo. Se os seus LSN ficarem entre registos recuperados, são declarados em
`lsn-perdidos.txt`, os únicos saltos que o `registos.log` aceita ao arrancar.
Se todas as réplicas registadas responderem e nenhuma tiver manifesto, o líder
anterior nunca chegou a publicar nenhum, e o líder arranca com o catálogo vazio.

Uma réplica volta a ligar-se com espera exponencial até 30 s
(`BACKOFF_MAX_MS`), mais do que os 10 s de `ESPERA_MANIFESTO_MS`. Nos ensaios de
recuperação total (11(a) e 11(e)) usa-se `-Dtpf.esperaManifesto=35000`, que o
`executar.ps1` passa por omissão. As réplicas registadas que não se liguem
dentro da espera ficam indicadas num evento `ERRO`.

## Concorrência

| Estado partilhado | Proteção |
|---|---|
| Próximo LSN, chunk aberto e append/fsync de `registos.log` | monitor de `LeaderBot`; `RegistoLog` sincronizado |
| Entradas, réplicas e estados do catálogo | métodos sincronizados de `Catalog`; cada entrada sincroniza as suas cópias/estado; reescrita atómica |
| Heartbeats, reservas e espaço | métodos sincronizados de `ReplicaRegistry` |
| ACKs pendentes e réplicas notificadas | conjuntos concorrentes e monitor do `PendingChunk` |
| Respostas FETCH/POSSE | `ConcurrentHashMap` de pedidos e `CompletableFuture` |
| Ligações e subscrições | sincronização interna do `PubSubHub` |
| Ficheiros da réplica e contador de espaço | `storeLock`; ficheiros temporários, fsync e `ATOMIC_MOVE` |
| Selagem, replicação e reconciliação | executores dedicados; a espera por ACK não bloqueia a selagem |

Um ACK atualiza a entrada sob o lock sincronizado do `Catalog`; a ronda lê
snapshots obtidos pelos mesmos métodos sincronizados. Assim, a ronda observa a
entrada antes ou depois da confirmação, nunca uma alteração parcial em memória
ou no ficheiro.

## Parâmetros

Todos os parâmetros configuráveis usam `-Dtpf.*`.

| Propriedade | Predefinição |
|---|---:|
| `tpf.r` | 3 (pode ser alterado por `/config r <n>`) |
| `tpf.reconciliacao` | 5000 ms |
| `tpf.manifesto` | 60000 ms |
| `tpf.esperaManifesto` | 10000 ms (35000 nos ensaios, via `executar.ps1`) |
| `tpf.reparacoes` | 20 por ronda |
| Desafios por chunk / bytes por desafio | 8 / 1024 |
| `tpf.ackTimeout` / `tpf.selagem` | 4000 / 5000 ms |
| `tpf.alfa`, `tpf.periodo`, `tpf.suspeita`, `tpf.morta` | 1.0 / 2000 / 6000 (3 × período) / 30000 |
| `tpf.chunkMax`, `tpf.pad`, `tpf.margem`, `tpf.porto` | 65536 / 4096 / 65536 / 8765 |

## Experiências e relatório

`ArquivoCheck` imprime as seis secções exigidas: durabilidade, replicação final,
ocupação/desvio-padrão, reparações, zero-knowledge e integridade. Para a primeira
secção usa as linhas `REGISTO` e `SELADO` de `eventos-lider.txt` como execução
de referência. As réplicas guardam `quota.txt` para permitir medir a ocupação.

A secção 4 (reparações) trata cada linha `<replica>;<instante>` de `falhas.txt`
assim. Os chunks que a réplica tinha são os confirmados por um `ACK` ou
`INVENTARIO` seu antes da falha. O instante de `MORTA` é o primeiro evento
`MORTA` dessa réplica depois da falha. Contam as `REPARACAO` desses chunks entre
`MORTA` e o `REGRESSO` da réplica. O último `ACK` é o `ACK` mais tardio do chunk
reparado pela réplica de destino de cada `REPARACAO`. O relatório indica o
início da reparação após a falha, a duração de `MORTA` ao último `ACK` e o
número de chunks reparados.

Os ensaios seguintes exigem um servidor Discord, quatro ou mais processos de
réplica e a execução manual das falhas indicadas. Não foram executados nesta
implementação; preencher os valores medidos ao correr o ambiente distribuído.

Cada falha é ativada isoladamente com `-Dtpf.falha1=true` até
`-Dtpf.falha6=true`, no processo indicado pelo ensaio. As opções reproduzem:
reservas desativadas; hash do texto em claro; ACK antes da escrita; contagem
apenas de réplicas VIVA; aceitação do primeiro manifesto; nonce GCM a zero.
Usá-las apenas em ensaios descartáveis:

| Ensaio | Métricas a registar | Resultado medido |
|---|---|---|
| 11(a) manifesto antigo / perda do líder | LSN recuperados, cópias removidas, LSN perdidos | por executar |
| 11(b) colocação, α = 0/1/2 | ocupação por réplica e desvio-padrão | por executar |
| 11(c) falha durante rajada | início/duração da reparação, chunks reparados/excesso removido | por executar |
| 11(d) R = 2/4/3 e réplica E | convergência e quota recebida por E | por executar |
| 11(e) falha do líder | LSN perdidos e janela de durabilidade | por executar |
| 11(e) variante | seleção da versão mais alta do manifesto | por executar |
| 11(f) adulteração | deteção por posse, hash ou inventário; perda resultante | por executar |
| Falhas injetadas 1–6 | escritas aceites, cópias mínimas, perdas e deteção | por executar |

### Tabela 13a — desempenho

| Cenário | α | R | Registos/chunks | Ocupação média | Desvio-padrão | Tempo de convergência |
|---|---:|---:|---:|---:|---:|---:|
| 11(b) | 0 | 3 | por medir | por medir | por medir | por medir |
| 11(b) | 1 | 3 | por medir | por medir | por medir | por medir |
| 11(b) | 2 | 3 | por medir | por medir | por medir | por medir |
| 11(c) | 1 | 3 | por medir | por medir | por medir | por medir |
| 11(d), R=2/4/3 | 1 | variável | por medir | por medir | por medir | por medir |

### Tabela 13b — cenários de falha

| Cenário | Escritas aceites durante falha | Mínimo de cópias | Registos perdidos | Deteção / quando | Reposição automática |
|---|---|---:|---:|---|---|
| 11(a), manifesto antigo | por medir | por medir | por medir | por medir | por verificar |
| 11(c), falha de réplica | por medir | por medir | por medir | por medir | por verificar |
| 11(e), falha do líder | por medir | por medir | por medir | por medir | por verificar |
| 11(e), manifesto antigo | por medir | por medir | por medir | por medir | por verificar |
| 11(f), adulteração | por medir | por medir | por medir | por medir | por verificar |
| Falhas injetadas 1–6 | por medir | por medir | por medir | por medir | por verificar |

## Questões de reflexão

1. O catálogo associa intervalos LSN a chunks e localizações. Só chunks sem o
   catálogo não permitem descobrir quais pertencem ao arquivo nem que intervalo
   reconstituem.
2. A réplica que regressa com v1 recebe o manifesto mais recente; v1 só é
   ignorado se o estado persistido já conhecer uma versão superior. A tag GCM
   impede forjar conteúdo sem a `master.key`.
3. O manifesto divulga metadados (intervalos, tamanho, cópias e estado), não o
   texto dos registos. Continua cifrado antes de sair do líder.
4. O hash sobre o cifrado permite validar bytes opacos sem revelar igualdade de
   texto em claro; calcular sobre o texto em claro revelaria informação.
5. O `aad` é montado em `ChunkCrypto.aad`; o hash é validado em `ChunkCrypto.open`
   e antes do parse do manifesto; `recoverEverything()` escolhe a versão válida
   mais alta.
6. Um leitor a meio de ACK poderia observar uma cópia no catálogo sem estado de
   durabilidade correspondente. Os métodos sincronizados do catálogo fazem a
   ronda observar o estado completo antes ou depois do ACK.
7. Uma réplica `SUSPEITA` pode estar apenas temporariamente sem heartbeat. Contá-la
   evita duplicar armazenamento durante pausas curtas; a falha injetada 4 testa
   esse comportamento.
8. A janela teórica predefinida é 9 s (selagem + timeout de ACK). O número
   efetivo de registos perdidos depende do momento da falha e deve ser medido.
9. Desafios únicos impedem reutilizar uma resposta pré-calculada como prova de
   que a réplica ainda possui aqueles bytes.
10. Vários líderes com a mesma chave podem divergir no catálogo e na versão do
    manifesto; seria necessário consenso/fencing, fora do âmbito deste sprint.
