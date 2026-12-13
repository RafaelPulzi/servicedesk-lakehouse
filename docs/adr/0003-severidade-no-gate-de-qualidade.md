# Severidade configurável no gate de qualidade

Estende o [ADR 0001](0001-gate-de-qualidade-que-para.md), não o revoga. O gate continua **parando** o pipeline por padrão, mas as checagens passam a ter severidade (`fail` | `warn` | `off`), e o default de todas continua `fail`. A motivação é adoção: boa parte das checagens de coerência (`resolvido_com_encerramento`, `cancelado_sem_resolucao`, `aberto_sem_encerramento`, faixa de satisfação) expressa como a *nossa* origem modela o ciclo de vida, não uma verdade do domínio — uma ferramenta que grava duração em chamado cancelado, ou CSAT de 0..10, falharia na primeira execução por divergência de modelo, não por dado ruim.

Separamos então **invariantes estruturais** (silver não vazia, `ticket_id` único e não nulo, domínio de status/prioridade, `export_date` presente, duração não negativa), que não são negociáveis, de **regras de coerência de modelo**, que o adotante pode rebaixar. A faixa de satisfação vira configuração (`min`/`max`), não severidade.

Rebaixar uma checagem exige escrever na configuração versionada do adotante — deliberadamente **não** existe flag de linha de comando nem modo "ignora erros". A divergência de modelo passa a ser uma declaração explícita e revisável em code review, em vez de um patch no núcleo do pipeline.
