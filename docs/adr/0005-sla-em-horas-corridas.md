# SLA em horas corridas, com política de chave composta

O SLA deixa de ser "determinado exclusivamente pela prioridade" e passa a ser uma **política** resolvida por chave composta configurável (prioridade; prioridade × categoria; prioridade × site) com fallback explícito, distinguindo o prazo de **resolução** do prazo de **primeira resposta**.

O que **não** fazemos, conscientemente: contar o prazo em horário comercial. Todo SLA deste pipeline é medido em **horas corridas** — um chamado crítico aberto sexta às 18h com SLA de 4h está fora do prazo no sábado às 22h, mesmo que ninguém estivesse de plantão. A alternativa correta para o domínio (calendário de expediente, feriados, fuso por site) contamina silver, gold, backlog estourado e reconstrução de edição, e é um subsistema de calendário inteiro.

Registramos aqui porque é a limitação mais surpreendente do projeto para quem for adotá-lo: quem compara os números com um relatório calculado em horas úteis vai encontrar divergência, e precisa saber que isso é escolha e não defeito.
