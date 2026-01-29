'''
Este módulo contém a lógica principal do InsureChain para criar e validar
a cadeia de hashes de sinistros, simulando um registro de auditoria imutável.
'''

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, lit, sha2, concat_ws, lag

def create_spark_session(app_name="InsureChain"):
    '''
    Cria e retorna uma sessão Spark configurada para o InsureChain, 
    com suporte para Delta Lake.

    Returns:
        SparkSession: A sessão Spark configurada.
    '''
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("spark://spark-master:7077")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    return spark

def calculate_block_hash(df):
    '''
    Calcula o hash encadeado para um DataFrame de sinistros.

    O processo simula a criação de um blockchain onde cada novo estado de um sinistro
    (bloco) contém um hash que depende do estado anterior.

    Args:
        df (DataFrame): DataFrame do Spark contendo os dados dos sinistros.
                         Deve conter as colunas: `claim_id`, `status`, `amount`, `timestamp`.

    Returns:
        DataFrame: O DataFrame original com as colunas `previous_hash` e `block_hash` adicionadas.
    '''
    # 1. Define a Window Specification para particionar por sinistro e ordenar por tempo
    # Isso garante que o cálculo do hash seja feito na ordem correta para cada sinistro.
    window_spec = Window.partitionBy("claim_id").orderBy("timestamp")

    # 2. Adiciona a coluna `previous_hash` usando a função lag()
    # A função lag() busca o valor da coluna `block_hash` da linha anterior dentro da janela.
    # O valor "0" é usado como o hash inicial (bloco gênese) para o primeiro registro de cada sinistro.
    df_with_previous_hash = df.withColumn(
        "previous_hash_for_calc",
        lag("block_hash", 1, "0").over(window_spec)
    )

    # 3. Calcula o `block_hash` para cada registro
    # O hash é um SHA-256 da concatenação de todos os campos relevantes do sinistro,
    # incluindo o hash do bloco anterior. Isso cria a dependência e o encadeamento.
    df_hashed = df_with_previous_hash.withColumn(
        "block_hash",
        sha2(
            concat_ws(
                "|",
                col("claim_id"),
                col("status"),
                col("amount"),
                col("timestamp"),
                col("previous_hash_for_calc")
            ),
            256
        )
    )
    
    # Como o cálculo é iterativo, precisamos de uma segunda passagem para garantir que o previous_hash correto seja usado
    # Esta é uma simplificação para demonstração. Em um pipeline real, isso seria feito de forma iterativa ou com Delta Lake.
    df_final = df_hashed.withColumn(
        "previous_hash",
        lag("block_hash", 1, "0").over(window_spec)
    )

    return df_final.select("claim_id", "timestamp", "status", "amount", "previous_hash", "block_hash")

def validate_chain(df_final):
    '''
    Valida a integridade da cadeia de hashes em um DataFrame de sinistros.

    Esta função recalcula os hashes e os compara com os hashes originais para
    detectar qualquer adulteração nos dados.

    Args:
        df_final (DataFrame): O DataFrame com a cadeia de hashes calculada.

    Returns:
        DataFrame: Um DataFrame contendo as linhas onde a validação falhou (se houver).
                     Se o DataFrame retornado estiver vazio, a cadeia está íntegra.
    '''
    # 1. Recalcula o hash da cadeia para validação
    revalidated_df = calculate_block_hash(df_final.select("claim_id", "status", "amount", "timestamp"))
    
    # 2. Compara os hashes originais com os recalculados
    validation_result = (
        df_final.alias("original")
        .join(revalidated_df.alias("revalidated"), ["claim_id", "timestamp"])
        .withColumn("is_valid", col("original.block_hash") == col("revalidated.block_hash"))
        .filter(col("is_valid") == False)
    )

    return validation_result
