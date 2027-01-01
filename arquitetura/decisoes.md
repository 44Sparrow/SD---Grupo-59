# Decisões de desenho

## 1. Formato das mensagens cliente-servidor

**Questão:** Como se separam e identificam as mensagens na ligação de cada cliente?

**Decisão:** Cabeçalho fixo seguido do conteúdo: `requestId (int) | tipo (int) | tamanho (int) | conteúdo (bytes)`. As respostas e as notificações levam o `requestId` do pedido.

**Justificação:** O tamanho diz onde acaba a mensagem e o `requestId` permite respostas fora de ordem.

## 2. Clientes lentos e threads por cliente

**Questão:** O que acontece se um cliente não ler as respostas?

**Decisão:** Cada cliente tem uma thread de leitura e uma de escrita, ligadas por uma fila de saída. No máximo de tarefas em curso, novas submissões dão erro, mas os outros pedidos são aceites. Com a fila cheia, o servidor deixa de ler desse cliente até haver espaço. Uma tarefa conta até a resposta ser escrita no socket. Os dois limites são configuráveis.

**Justificação:** Um cliente lento só se bloqueia a si próprio e não esgota a memória do servidor.

## 3. Entrega das respostas na biblioteca do cliente

**Questão:** Como recebe cada thread do cliente a sua resposta?

**Decisão:** Uma única thread lê do socket e encontra o pedido num mapa, pelo `requestId`. Cada pedido tem a sua condição. Se a ligação cair, todos acordam com erro.

**Justificação:** Só acorda a thread que espera por aquela resposta.

## 4. Representação do grafo e do seu estado

**Questão:** Quando uma etapa termina, como se sabe quais podem arrancar?

**Decisão:** Cada etapa guarda as sucessoras, os inputs recebidos e quantas predecessoras faltam. Quando uma termina, o output passa para as sucessoras e o contador delas desce 1. A 0, a etapa está pronta. O grafo só é aceite sem ciclos, com uma entrada e uma saída, identificadores únicos, ligações válidas e tipos com agentes registados.

**Justificação:** Só se mexe nas sucessoras diretas, e um grafo inválido não gasta tokens nem agentes.

## 5. Escolha do agente e gestão das ligações

**Questão:** Quem envia uma etapa pronta ao agente, e por que ligação?

**Decisão:** Cada tipo tem uma fila de etapas prontas, com a sua condição. Há N ligações por agente, cada uma com uma thread que tira uma etapa da fila, envia-a, espera pela resposta e avança o grafo. Se a ligação cair a meio, a etapa volta à fila.

**Justificação:** Cada thread escreve num só socket, e cada etapa nova acorda uma só thread.

## 6. Tokens

**Questão:** Quando se descontam os tokens, e onde espera uma etapa sem saldo?

**Decisão:**
- Uma etapa pronta reserva T tokens no cliente e na instituição, nos dois ou em nenhum, e entra na fila.
- Sem saldo, fica numa lista de bloqueadas. O cliente é avisado quando a tarefa bloqueia e quando retoma.
- A reserva passa a consumo no envio ao agente e é devolvida se a etapa for cancelada antes.
- Uma nova janela põe o consumo a zero, mantém as reservas e tenta as bloqueadas por ordem de chegada.
- Uma etapa repetida por falha do agente não paga outra vez.

**Justificação:** Só se pagam etapas enviadas a um agente, e os limites nunca são excedidos.

## 7. Locks do servidor

**Questão:** Que locks protegem o estado do servidor?

**Decisão:** Um lock por tarefa, por instituição (com os saldos dos clientes e as etapas bloqueadas), por tipo de etapa, por cliente ligado e por cada mapa geral. O administrador usa os mesmos. Nunca se usa um socket com um lock adquirido. Sempre que possível adquire-se um de cada vez, e se forem precisos dois a ordem é sempre a mesma.

**Justificação:** Clientes e tarefas sem relação não competem pelo mesmo lock, e a ordem fixa evita deadlocks.

## 8. Consultas de estado

**Questão:** O que podem consultar os clientes e o administrador?

**Decisão:**
- **Cliente:** as suas tarefas em curso (id, estado e etapas concluídas), e o seu uso e o da instituição face aos limites. O uso soma consumo e reservas.
- **Administrador:** agentes (tipo, endereço, porto, ligações ocupadas e estado), etapas à espera, prontas e bloqueadas por tipo, consumo e reservas por cliente e instituição, e tarefas em curso (id, cliente e estado).

A consulta do administrador copia uma zona de cada vez, sem parar o servidor.

**Justificação:** O cliente percebe porque está bloqueado, e o administrador distingue a falta de agentes da falta de tokens.

## 9. Remoção de agentes

**Questão:** Como se remove um agente em uso, e o que acontece às tarefas se for o último do tipo?

**Decisão:** O agente fica "em remoção" e as suas threads não tiram mais etapas da fila. As que têm um RPC em curso acabam-no primeiro, e a última a sair confirma a remoção ao administrador. Se era o último do tipo, as tarefas que precisam dele dão erro e as reservas são devolvidas.

**Justificação:** Nenhum RPC é interrompido e nenhuma tarefa espera para sempre.

## 10. Cliente que se desliga com tarefas em curso

**Questão:** O que acontece às tarefas de um cliente que se desliga?

**Decisão:** São canceladas. As etapas já enviadas acabam e contam como consumo, mas o output é ignorado. As outras não arrancam e as reservas são devolvidas.

**Justificação:** Não se gastam agentes nem tokens em resultados que ninguém vai receber.

## 11. Agente que deixa de responder

**Questão:** O que acontece quando cai a ligação a um agente?

**Decisão:** A etapa em curso volta à fila e a thread tenta religar. Se não conseguir dentro de um prazo configurável, o agente é removido como na decisão 9.

**Justificação:** Uma falha breve não estraga tarefas, e uma definitiva não as deixa à espera para sempre.

## 12. Alcance de uma nova janela de tokens

**Questão:** Uma nova janela da instituição repõe também o consumo dos clientes?

**Decisão:** Não. Cada janela só repõe o consumo da instituição ou do cliente indicado. As etapas bloqueadas são tentadas de novo, mas só avançam se os dois limites o permitirem.

**Justificação:** No enunciado, os dois limites são independentes.

## 13. Configuração do servidor

**Questão:** Os parâmetros podem mudar com o servidor a correr?

**Decisão:** Não. T, LC, LI, os limites por cliente e o prazo dos agentes são definidos no arranque.

**Justificação:** O enunciado só pede que sejam configuráveis, e valores fixos leem-se sem locks.

## 14. Sessões por utilizador

**Questão:** O que acontece se um utilizador já ligado fizer login noutra ligação?

**Decisão:** O segundo login é recusado e a primeira sessão continua. Cada ligação só faz um login. Quando a ligação cai, o utilizador pode voltar a entrar. O administrador segue as mesmas regras.

**Justificação:** Cumpre o requisito de uma única conexão por cliente.
