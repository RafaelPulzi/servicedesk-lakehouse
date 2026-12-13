# `fact_tickets` é o contrato público; marts extras entram por SQL

O catálogo de marts do núcleo é **fechado**: a opinião sobre quais são as métricas certas de Service Desk (backlog estourado como KPI mais acionável, SLA contado só sobre resolvidos, ranking dentro do ciclo) é o valor do projeto, e abrir tudo a substituição jogaria fora exatamente o que ele tem a oferecer. A alternativa considerada — tudo plugável, inclusive o catálogo núcleo — foi rejeitada por isso.

Em troca, o adotante estende por **SQL declarado em configuração** sobre `fact_tickets`, que passa a ser **interface pública estável**: suas colunas e os nomes das marts núcleo estão documentados como contrato e protegidos por um teste de esquema que falha quando uma coluna muda de nome, de tipo ou desaparece. Sem esse teste, "interface estável" seria intenção e não garantia — e qualquer refactor interno quebraria silenciosamente o SQL de terceiros.

Consequência aceita: renomear coluna do fato passa a ser mudança de versão maior. Por isso os renames pt-BR → inglês foram feitos **antes** desta promessa.
