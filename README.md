_Este `README.md` foi gerado pela IA da Manus com base nos requisitos do projeto._

# InsureChain - Acelerador de Sinistros Inteligente

**InsureChain** é um framework de auditoria e acelerador de dados projetado para demonstrar uma solução de trilha de auditoria imutável para o processamento de sinistros, inspirado em conceitos de blockchain, mas implementado em um ecossistema de Big Data com **Apache Spark** e **Delta Lake**. 

Este projeto foi desenvolvido para ser um sistema funcional e pronto para rodar localmente, servindo como uma demonstração prática de habilidades em engenharia de dados, arquitetura de nuvem e desenvolvimento orientado a dados para o setor de seguros, especialmente em contextos como o **Guidewire ClaimCenter**.

## 🎯 Proposta de Valor

O InsureChain aborda três desafios críticos no processamento de sinistros:

1.  **Fraude e Alteração de Dados**: Garante a integridade do histórico de um sinistro através de um encadeamento de hashes criptográficos.
2.  **Auditoria e Conformidade**: Fornece uma trilha de auditoria 100% transparente e imutável, permitindo a verificação do estado de um sinistro em qualquer ponto do tempo.
3.  **Silos de Dados e Feature Engineering**: Demonstra como unificar dados de sinistros e prepará-los para modelos de Machine Learning (como o Guidewire Predict), usando o próprio hash da cadeia como uma feature de integridade.

## 🏛️ Arquitetura e Conceitos

O InsureChain simula uma blockchain sem a complexidade de uma rede distribuída. A imutabilidade é alcançada através da seguinte lógica:

- **Bloco**: Cada alteração no estado de um sinistro (ex: de "Criado" para "Em Análise") é um "bloco".
- **Hash do Bloco**: Cada bloco possui um hash (SHA-256) gerado a partir de seu conteúdo (ID do sinistro, status, valor, timestamp) e, crucialmente, o **hash do bloco anterior**.
- **Encadeamento**: Essa dependência do hash anterior cria uma cadeia criptográfica. Se um bloco antigo for alterado, seu hash muda, o que invalida o `previous_hash` do bloco seguinte e quebra toda a cadeia subsequente.

| Conceito | Implementação no InsureChain |
| :--- | :--- |
| **Ledger Distribuído** | **Delta Lake no S3 (simulado localmente)**: Um repositório centralizado que armazena o histórico de transações de forma versionada e transacional (ACID). |
| **Imutabilidade** | **Hashing Encadeado com PySpark**: Uma UDF e Window Functions no Spark calculam o `block_hash` para cada registro, garantindo a dependência do estado anterior. |
| **Auditoria (Time Travel)** | **Delta Lake Time Travel**: Permite consultar o estado exato da tabela de sinistros em qualquer versão ou timestamp anterior, complementando a validação por hash. |

## 📂 Estrutura do Projeto

```
InsureChain/
├── Dockerfile
├── README.md
├── data/
│   └── claims_history.csv
├── docker-compose.yml
├── notebooks/
│   ├── 01-InsureChain-Core-Logic.ipynb
│   └── 02-Delta-Lake-Time-Travel.ipynb
├── poetry.lock
├── pyproject.toml
└── src/
    └── chain_logic.py
```

## 🚀 Como Executar o Projeto

O ambiente é totalmente containerizado com Docker, facilitando a execução em qualquer máquina.

### Pré-requisitos

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

### 1. Iniciar o Ambiente

Na raiz do diretório `InsureChain`, execute o comando:

```bash
docker-compose up --build
```

Este comando irá construir a imagem Docker (instalando Spark, Python, Poetry e as dependências) e iniciar três serviços:

- `spark-master`: O nó principal do cluster Spark.
- `spark-worker`: O nó de trabalho que executa as tarefas.
- `jupyter-lab`: O ambiente interativo para executar os notebooks.

### 2. Acessar os Serviços

Após a inicialização, os seguintes serviços estarão disponíveis no seu navegador:

- **JupyterLab**: [http://localhost:8888](http://localhost:8888) (sem senha)
- **Spark Master UI**: [http://localhost:8080](http://localhost:8080)
- **Spark Worker UI**: [http://localhost:8081](http://localhost:8081)

### 3. Executar os Notebooks

Acesse o JupyterLab e navegue até a pasta `notebooks`. Execute os notebooks na ordem:

#### `01-InsureChain-Core-Logic.ipynb`

Este notebook demonstra a lógica principal:

1.  Carrega os dados de sinistros do arquivo `claims_history.csv`.
2.  Usa a função `calculate_block_hash` do módulo `src/chain_logic.py` para criar a cadeia de hashes.
3.  Valida a integridade da cadeia original.
4.  Simula uma fraude alterando um registro.
5.  Tenta validar a cadeia adulterada e **detecta a fraude**.
6.  Salva a trilha de auditoria válida em uma tabela Delta Lake.

#### `02-Delta-Lake-Time-Travel.ipynb`

Este notebook explora os recursos de auditoria do Delta Lake:

1.  Carrega a tabela Delta e visualiza seu histórico de versões.
2.  Simula novas operações (novos sinistros, atualizações).
3.  Usa o recurso **Time Travel** para consultar a tabela como ela era em uma versão anterior, provando a capacidade de auditoria completa.

## ⏹️ Parando o Ambiente

Para parar e remover todos os contêineres, pressione `Ctrl + C` no terminal onde o `docker-compose` está rodando, ou execute em outro terminal:

```bash
docker-compose down
```

Seus notebooks e dados não serão perdidos, pois o diretório local está montado como um volume.
