# Service Desk Lakehouse

Pipeline que transforma chamados de Service Desk em relatório gerencial. O vocabulário abaixo é a linguagem canônica do domínio — as métricas e regras valem tanto para o dado real (sob NDA) quanto para o simulado.

Cada termo traz, entre parênteses, o **código canônico** usado no código, nas colunas e na configuração. O corpo da definição é em pt-BR de propósito: este é o documento de domínio do projeto (ver `docs/adr/`), enquanto código, configuração, README e contrato público são em inglês.

## Language

**Chamado** (`ticket`):
Uma solicitação registrada no Service Desk, identificada por `ticket_id`, com categoria, prioridade, técnico responsável e ciclo de vida próprio (aberto → resolvido/cancelado, podendo ser reaberto).
_Avoid_: ticket (em pt-BR), incidente, registro

**Versão de chamado** (`ticket_version`):
O estado de um chamado em um dado momento. Um mesmo `ticket_id` pode aparecer mais de uma vez na origem porque o chamado mudou de estado; a versão mais recente é a válida. Um reenvio idêntico do mesmo evento é só um caso particular disso.
_Avoid_: duplicata (sugere erro; mudança de estado é comportamento normal da origem)

**Código canônico** (`canonical code`):
O valor neutro e estável com que o pipeline nomeia um conceito de domínio (`open`, `in_progress`, `resolved`, `cancelled`), independente de como a origem o escreve. A tradução dos valores da origem para o código canônico é configurada por um mapa e acontece na silver; a bronze preserva os valores como vieram.
_Avoid_: enum, label, status interno

**Adaptador de origem** (`source adapter`):
O componente que normaliza uma origem concreta (CSV, Jira, ServiceNow, GLPI) para o contrato de entrada do pipeline. É a única fronteira de integração: quem adota o projeto escreve um adaptador e uma configuração, e não altera o núcleo.
_Avoid_: conector, extrator, ingestor

**Opção de adaptador** (`adapter option`):
Um parâmetro que um adaptador de origem precisa receber para funcionar — o diretório dos CSVs, o separador, o tamanho da página da API. Vive em `source.options`, e só ali: o núcleo repassa o mapa sem interpretar, e quem valida é o adaptador que a lê. Não se confunde com configuração do núcleo (política de SLA, âncora de competência, severidades do gate), que o núcleo conhece e valida.
_Avoid_: parâmetro de ingestão, setting do conector

**Contrato de entrada** (`input contract`):
Os 16 campos que todo export precisa trazer para que o pipeline o aceite, com tipo e significado. É o lado do núcleo na fronteira de integração: o adaptador normaliza a origem até ele, e o núcleo o confere antes de anexar à bronze. Cumpri-lo quase sempre exige **derivar** campo que a origem não exporta como coluna — a data de referência do export, a reabertura, a primeira resposta.
_Avoid_: esquema da bronze, schema de origem, layout do CSV

**Capacidade do adaptador** (`adapter capability`):
A garantia que um adaptador declara sobre o que entrega — `full_export` (toda a base a cada entrega) ou `incremental` (apenas o que mudou). Funcionalidades exigem capacidades: a reconstrução de edição só é possível sobre `full_export`.
_Avoid_: modo, tipo de carga

**Export** (`export`):
A entrega completa da origem em um ciclo: todos os chamados, no estado em que estão naquele momento, com uma data de referência explícita (a data da extração). É o contrato de entrada do pipeline, garantido pela capacidade `full_export` do adaptador — não uma propriedade de toda origem. A idade do backlog se mede contra a data de referência do export mais recente.
_Avoid_: carga incremental, delta

**Ciclo** (`cycle_id`):
O período de competência do relatório gerencial: um mês. Cada ciclo corresponde a um export da origem e a uma edição do relatório. A conversão de um instante em ciclo tem dono único no código.
_Avoid_: rodada, sprint

**Competência** (`cycle`):
O ciclo ao qual um chamado pertence para fins de relatório. A âncora é configurável (`cycle.anchor`): por padrão o mês da **abertura** do chamado (`opened`), podendo ser o mês do **encerramento** (`closed`).

Com a âncora de **abertura**, um chamado aberto em janeiro e resolvido em fevereiro pertence ao relatório de janeiro — que por isso pode mudar após o fim do mês. Com a âncora de **encerramento**, um chamado ainda aberto **não tem competência**: ele não pertence a ciclo nenhum, e como consequência o **backlog deixa de ser atribuível a um mês**. O backlog continua existindo e sendo medido no fato, mas as marts por ciclo o reúnem numa linha de competência nula, que o painel mostra separadamente em vez de esconder. Quem precisa de backlog por ciclo usa a âncora de abertura — é por isso que ela é o padrão.
_Avoid_: mês de fechamento, período de resolução

**Edição** (`edition`):
O relatório gerencial de um ciclo como foi publicado: derivado somente dos exports conhecidos até a data de referência daquele ciclo. A edição mais recente coincide com a visão atual; edições passadas são reconstruídas a partir da bronze ("como publicado") e gravadas em tabelas gold sufixadas pelo ciclo. Exige uma origem de capacidade `full_export`.
_Avoid_: snapshot, versão do relatório

**Política de SLA** (`sla_policy`):
A regra que determina o prazo de um chamado, resolvida por uma chave composta configurável (prioridade; prioridade × categoria; prioridade × site) com fallback explícito. Distingue o **SLA de resolução** do SLA de **primeira resposta**, e é medida em horas corridas.
_Avoid_: tabela de SLA, matriz de prazos

**SLA** (`sla_hours`):
O prazo máximo de resolução de um chamado, em horas, resolvido pela política de SLA.

**Primeira resposta** (`first_response`):
O tempo entre a abertura do chamado e o primeiro contato do técnico com quem o abriu. Tem prazo próprio na política de SLA, independente do prazo de resolução: um chamado pode ser atendido rápido e resolvido devagar, ou o contrário.
_Avoid_: primeiro atendimento, TMA inicial

**Dentro do SLA de primeira resposta** (`within_first_response_sla`):
Um chamado cuja primeira resposta não ultrapassou o prazo da sua política. O universo é **diferente** do de "Dentro do SLA": basta haver primeira resposta registrada. Um chamado ainda aberto que foi atendido em 30 minutos cumpriu o prazo, e um cancelado que chegou a ser atendido também — porque o primeiro contato já aconteceu e o prazo dele já valia. Chamado sem primeira resposta registrada fica fora do universo: ausência de dado não é descumprimento. Quando a política não declara prazo de primeira resposta, a métrica inteira é nula.
_Avoid_: TMA no prazo, primeiro atendimento dentro do SLA

**Dentro do SLA** (`within_sla`):
Um chamado *encerrado como resolvido* cujo tempo de resolução não ultrapassou o SLA da sua política. Chamados cancelados e chamados ainda abertos não são "dentro" nem "fora" do SLA: ficam fora do universo da métrica (o aberto ainda não tem resultado).
_Avoid_: aderente, no prazo

**Backlog** (`backlog`):
Os chamados ainda abertos de um ciclo (ainda sem resolução nem cancelamento). É um indicador do relatório tão importante quanto o volume.
_Avoid_: pendências, fila

**Backlog estourado** (`breached_backlog`):
Os chamados do backlog cuja idade já ultrapassou o SLA da sua política — ainda abertos e já fora do prazo. É o indicador mais acionável do relatório: aponta onde agir antes de o chamado se tornar "fora do SLA".
_Avoid_: atrasados, vencidos

**Chamado cancelado** (`cancelled`):
Um chamado encerrado sem resolução (desistência, abertura indevida). Conta no volume total, mas é excluído das métricas de SLA, tempo de resolução e satisfação.

**Reabertura** (`reopened`):
Um chamado que foi dado como resolvido e voltou a ficar ativo porque a solução não se sustentou. É um atributo permanente do chamado ("foi reaberto alguma vez"), não um status: um chamado reaberto e resolvido de novo continua contando como reaberto. A taxa de reabertura mede qualidade da resolução, não volume.
_Avoid_: status "Reaberto"

**Técnico** (`technician`):
A pessoa do Service Desk responsável pela resolução de um chamado. Unidade de análise das métricas de produtividade.
_Avoid_: analista, agente, atendente
