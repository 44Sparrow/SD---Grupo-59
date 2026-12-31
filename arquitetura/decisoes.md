# Decisões de desenho

## 1. Formato das mensagens cliente-servidor

**Questão:** Como se delimitam e identificam as mensagens trocadas na única ligação entre cada cliente e o servidor?

**Decisão:** Cada mensagem tem um cabeçalho fixo seguido do conteúdo: `requestId (int) | tipo (int) | tamanho (int) | conteúdo (bytes)`. As respostas e as notificações levam o `requestId` do pedido que lhes deu origem.

**Justificação:** O tamanho permite ler qualquer mensagem sem conhecer o conteúdo, o `requestId` permite respostas fora de ordem e o tipo distingue resultados, erros e notificações.

## 2. Clientes lentos e threads por cliente

**Questão:** O que acontece no servidor quando um cliente não lê as respostas que lhe são enviadas?

**Decisão:** Cada cliente tem uma thread de leitura e uma de escrita, ligadas por uma fila de saída, e dois limites configuráveis. Ao atingir o máximo de tarefas em curso, novas submissões recebem erro, mas os outros pedidos continuam a ser lidos. Quando a fila de saída enche, o servidor deixa de ler desse cliente até ela esvaziar. Uma tarefa só deixa de contar depois de a resposta ser escrita no socket.

**Justificação:** Um cliente lento só se bloqueia a si próprio e não esgota a memória do servidor, e um cliente sem tokens continua a poder consultar o estado.

## 3. Entrega das respostas na biblioteca do cliente

**Questão:** Como recebe cada thread do cliente a sua resposta, se todas partilham a mesma ligação?

**Decisão:** Uma única thread lê do socket e, pelo `requestId`, encontra num mapa o pedido correspondente. Cada pedido tem a sua própria condição, e só a thread que o espera é acordada. Se a ligação cair, todas são acordadas com erro.

**Justificação:** Evita acordar threads sem nada a receber, e um pedido lento não atrasa os outros.

## 4. Representação do grafo e do seu estado

**Questão:** Quando uma etapa termina, como sabe o servidor quais as que já podem arrancar?

**Decisão:** Cada etapa guarda as suas sucessoras, os inputs já recebidos e o número de predecessoras em falta. Quando uma etapa termina, o seu output é junto ao input de cada sucessora e o contador desta desce 1. Ao chegar a 0, a etapa está pronta. O grafo é validado antes de ser aceite: sem ciclos, uma só entrada e uma só saída, identificadores únicos, ligações válidas e tipos com agentes registados.

**Justificação:** Cada conclusão só mexe nas sucessoras diretas, sem percorrer o grafo todo, e os grafos inválidos são recusados antes de gastarem tokens ou agentes.

## 5. Escolha do agente e gestão das ligações

**Questão:** Quando uma etapa fica pronta, quem a envia ao agente e por que ligação?

**Decisão:** Cada tipo de etapa tem uma fila de etapas prontas, com uma condição própria. O servidor mantém N ligações a cada agente, cada uma com a sua thread, que tira uma etapa da fila do seu tipo, envia-a, espera pela resposta e avança o grafo. Se a ligação cair a meio, a etapa volta à fila.

**Justificação:** Cada thread escreve num só socket, a carga distribui-se pelas ligações livres e cada etapa nova acorda apenas uma thread, do tipo certo.

## 6. Tokens

**Questão:** Quando se descontam os tokens de uma etapa, e onde espera ela se não houver saldo?

**Decisão:** Quando fica pronta, a etapa reserva T tokens no cliente e na instituição, nos dois ou em nenhum, e só depois entra na fila do seu tipo. Sem saldo, fica numa lista de bloqueadas, fora da fila. A reserva passa a consumo quando a etapa é enviada ao agente e é devolvida se for cancelada antes. Uma nova janela repõe o consumo a zero, mantém as reservas e volta a tentar as bloqueadas por ordem de chegada. Uma etapa repetida por falha do agente não paga outra vez. O cliente é notificado quando a tarefa fica bloqueada e quando retoma.

**Justificação:** O cliente só paga etapas enviadas a um agente, os limites nunca são excedidos e as threads dos agentes não acordam para etapas sem saldo.

## 7. Locks do servidor

**Questão:** Que locks protegem o estado partilhado do servidor?

**Decisão:** Um lock por zona de estado: por tarefa, por instituição (inclui os saldos dos seus clientes e as etapas bloqueadas), por tipo de etapa, por cliente ligado e por cada mapa geral. O administrador usa os mesmos locks que os clientes. Nunca se lê nem escreve num socket com um lock adquirido, e adquire-se um lock de cada vez sempre que possível. Se forem precisos dois, segue-se sempre a mesma ordem.

**Justificação:** Clientes e tarefas sem relação não competem pelo mesmo lock, e a ordem fixa evita deadlocks.

## 8. Consultas de estado

**Questão:** Que informação podem consultar os clientes e o administrador?

**Decisão:**
- **Cliente:** as suas tarefas em curso (id, estado e etapas concluídas face ao total), o seu uso face a LC e o uso da sua instituição face a LI. Cada uso é um só número, que soma consumo e reservas.
- **Administrador:** agentes (tipo, endereço, porto, ligações ocupadas face a N e estado), etapas à espera de outras, prontas e bloqueadas por tipo, consumo e reservas em separado por cliente e instituição, e tarefas em curso (id, cliente e estado).

A consulta do administrador copia uma zona de cada vez, sem parar o servidor.

**Justificação:** O cliente percebe porque está bloqueado sem ver os dados dos colegas, e o administrador distingue a falta de agentes da falta de tokens.

## 9. Remoção de agentes

**Questão:** Como se remove um agente em uso, e o que acontece às tarefas que ainda precisam do seu tipo se for o último?

**Decisão:** O agente é marcado como "em remoção" e as suas threads deixam de tirar etapas da fila. As adormecidas são acordadas e terminam logo, e as restantes acabam primeiro o RPC em curso. A última a terminar retira o agente do registo e confirma a remoção ao administrador. Se era o último agente do tipo, as tarefas que ainda precisam dele dão erro, as reservas são devolvidas e o cliente é avisado.

**Justificação:** Nenhum RPC é interrompido, o administrador pode fazer outros pedidos entretanto e nenhuma tarefa fica à espera para sempre.

## 10. Cliente que se desliga com tarefas em curso

**Questão:** O que acontece às tarefas em curso de um cliente que se desliga?

**Decisão:** São canceladas. As etapas já enviadas a um agente acabam e contam como consumo, mas o seu output é ignorado. As restantes não arrancam e as suas reservas são devolvidas.

**Justificação:** Não se gastam agentes nem tokens em resultados que ninguém vai receber.

## 11. Agente que deixa de responder

**Questão:** O que acontece quando a ligação a um agente registado cai?

**Decisão:** O agente vai abaixo, a etapa em curso volta à fila e as threads desse agente tentam religar de tempos a tempos. Se não voltar dentro de um prazo configurável no servidor, é removido automaticamente e aplica-se a decisão 9.

**Justificação:** Uma falha breve não estraga tarefas, e uma falha definitiva não as deixa à espera para sempre.

## 12. Alcance de uma nova janela de tokens

**Questão:** Uma nova janela para uma instituição repõe também o consumo dos seus clientes?

**Decisão:** Não. Uma nova janela de uma instituição só repõe o consumo da instituição, e a de um cliente só repõe o desse cliente. Em ambos os casos, as etapas bloqueadas são tentadas de novo, e continuam bloqueadas se o outro limite não o permitir.

**Justificação:** Os dois limites são independentes no enunciado, e o administrador controla cada um em separado.

## 13. Configuração do servidor

**Questão:** Os parâmetros do servidor podem ser alterados com ele a correr?

**Decisão:** Não. T, LC, LI, os limites por cliente e o prazo dos agentes são definidos no arranque do servidor e não mudam. Para usar outros valores, reinicia-se o servidor.

**Justificação:** O enunciado só pede que sejam configuráveis. Sendo fixos, leem-se sem locks e uma reserva de tokens nunca fica desatualizada.

## 14. Sessões por utilizador

**Questão:** O que acontece se um utilizador que já está ligado fizer login noutra ligação?

**Decisão:** O segundo login é recusado com erro e a primeira sessão continua. Cada ligação só faz um login. Quando a ligação cai, o nome fica livre e o utilizador pode voltar a entrar. O administrador segue as mesmas regras.

**Justificação:** Cumpre o requisito de uma única conexão por cliente. Como cada nome corresponde a uma só sessão, basta um mapa para encontrar as tarefas em curso de todos os clientes ligados.
