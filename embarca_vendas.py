## ----- IMPORTANDO BIBLIOTECAS -----

import pandas as pd
import os
from datetime import datetime
from funcoes import ler_arquivo
from utils import conectar_banco

## ----- LOCALIZANDO INCONSISTÊNCIAS NO RELATÓRIO DE VENDAS DA EMBARCA -----

def apontamento_inconsistencias(df_embarca_vendas):

    df_diferencas = df_embarca_vendas[
        (df_embarca_vendas['Operadora'].isna()) |
        (df_embarca_vendas['ID do Bilhete'].isna()) |
        (df_embarca_vendas['Metodo de pagamento'].isna()) |
        (df_embarca_vendas['parcelas'].isna()) |
        (df_embarca_vendas['Data da Compra'].isna())
    ].copy()

    return df_diferencas

## ----- PROCESSAMENTO DAS VENDAS -----

def processamento_embarca_vendas(caminho_embarca_vendas):

    '''
    Processa arquivos de vendas da EMBARCA de um diretório, concatenando-os
    em um único DataFrame, tratando os tipos de dados e adicionando uma
    coluna de status.

    Parâmetros:
    caminho_embarca_vendas (str): O caminho do diretório contendo os arquivos
                                  de vendas da Embarca (CSV ou Excel).
    
    Retorna:
    pd.DataFrame: Um DataFrame consolidado com os dados processados.
    '''

    engine = conectar_banco()

    query = '''
        SELECT *
        FROM stg_embarca_vendas
        '''

    df_embarca_vendas = pd.read_sql(query, engine)

    ## ajustes
    df_embarca_vendas.drop(columns='id', inplace=True)

    df_embarca_vendas['Status'] = 'V'

    ## definindo datas
    df_embarca_vendas['Data da Compra'] = pd.to_datetime(df_embarca_vendas['Data da Compra'], errors='coerce').dt.floor('D')

    ## tratando colunas
    df_embarca_vendas['ID do Bilhete'] = df_embarca_vendas['ID do Bilhete'].astype(str).str.split('.').str[0].replace('nan', None)

    ## identificando informações faltantes
    diferencas = apontamento_inconsistencias(df_embarca_vendas)

    del df_embarca_vendas['Origem']

    return df_embarca_vendas, diferencas